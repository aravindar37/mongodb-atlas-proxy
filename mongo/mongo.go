// This file is derived from mongobetween (https://github.com/coinbase/mongobetween), licensed under the Apache
// License, Version 2.0. It has been modified by the mongodb-atlas-proxy authors; see NOTICE for a summary of the changes.

package mongo

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/DataDog/datadog-go/statsd"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/address"
	"go.mongodb.org/mongo-driver/mongo/description"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readpref"
	"go.mongodb.org/mongo-driver/x/mongo/driver"
	"go.mongodb.org/mongo-driver/x/mongo/driver/topology"
	"go.uber.org/zap"
)

const pingTimeout = 60 * time.Second
const disconnectTimeout = 10 * time.Second

type Mongo struct {
	log    *zap.Logger
	statsd *statsd.Client
	opts   *options.ClientOptions

	mu           sync.RWMutex
	client       *mongo.Client
	topology     *topology.Topology
	cursors      *cursorCache
	transactions *transactionCache

	roundTripCtx    context.Context
	roundTripCancel func()

	localThreshold   time.Duration
	selectionTimeout time.Duration // server selection and the wait for a pooled connection, together, for one request
	primarySelector  description.ServerSelector
	selectors        sync.Map // *readpref.ReadPref -> description.ServerSelector
	selectorsN       atomic.Int32
}

// DefaultServerSelectionTimeout is the default of every MongoDB driver (serverSelectionTimeoutMS, 30 seconds). The proxy
// sets it explicitly when the connection string has none, so that it does not depend on the driver's version, and applies
// it to the whole of one request's way to a connection: choosing a server and then waiting for a pooled connection. Before,
// only the choice of a server was bounded; a request could wait for a connection without limit.
const DefaultServerSelectionTimeout = 30 * time.Second

// defaultLocalThreshold is the driver's default: servers within this much of the fastest one are equally good.
const defaultLocalThreshold = 15 * time.Millisecond

// extractTopology reads the topology that the driver's client keeps in its unexported field "deployment". The proxy needs
// it to choose servers and to read the topology's description, and the driver offers no public way to get it. A driver
// release may rename or retype the field, so this checks every step and says what changed instead of panicking; Connect
// calls it at start-up, before a request is served. See TestExtractTopologyFromTheDriversClient for the check in CI.
func extractTopology(c *mongo.Client) (*topology.Topology, error) {
	return topologyOf(c)
}

func topologyOf(client interface{}) (*topology.Topology, error) {
	v := reflect.ValueOf(client)
	if v.Kind() != reflect.Pointer || v.IsNil() || v.Elem().Kind() != reflect.Struct {
		return nil, fmt.Errorf("the driver's client is %T, not a pointer to a struct", client)
	}
	d := v.Elem().FieldByName("deployment")
	if !d.IsValid() {
		return nil, fmt.Errorf("%T has no field \"deployment\": this version of the MongoDB Go driver is not supported by the proxy", client)
	}
	if !d.CanAddr() {
		return nil, fmt.Errorf("the field \"deployment\" of %T cannot be read", client)
	}
	d = reflect.NewAt(d.Type(), unsafe.Pointer(d.UnsafeAddr())).Elem() // #nosec G103
	if d.Kind() == reflect.Interface && d.IsNil() {
		return nil, fmt.Errorf("the field \"deployment\" of %T is empty", client)
	}
	held := d.Interface()
	t, ok := held.(*topology.Topology)
	if !ok || t == nil {
		return nil, fmt.Errorf("the field \"deployment\" of %T holds a %T, not a *topology.Topology: this version of the MongoDB Go driver is not supported by the proxy", client, held)
	}
	return t, nil
}

func Connect(log *zap.Logger, sd *statsd.Client, opts *options.ClientOptions, ping bool) (*Mongo, error) {
	// timeout shouldn't be hit if ping == false, as Connect doesn't block the current goroutine
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()

	var err error
	if opts == nil {
		opts = options.Client()
	}
	if opts.ServerSelectionTimeout == nil { // serverSelectionTimeoutMS in the connection string wins
		opts.SetServerSelectionTimeout(DefaultServerSelectionTimeout)
	}
	log.Info("Connect", zap.Duration("server_selection_timeout", *opts.ServerSelectionTimeout))
	c, err := mongo.Connect(ctx, opts)
	if err != nil {
		return nil, err
	}

	if ping {
		log.Info("Ping")
		err = c.Ping(ctx, readpref.Primary())
		if err != nil {
			return nil, err
		}
		log.Info("Pong")
	}

	t, err := extractTopology(c)
	if err != nil {
		_ = c.Disconnect(context.Background())
		return nil, err
	}
	go topologyMonitor(log, t)

	rtCtx, rtCancel := context.WithCancel(context.Background())
	m := Mongo{
		log:             log,
		statsd:          sd,
		opts:            opts,
		client:          c,
		topology:        t,
		cursors:         newCursorCache(),
		transactions:    newTransactionCache(),
		roundTripCtx:    rtCtx,
		roundTripCancel: rtCancel,
		localThreshold:  defaultLocalThreshold,

		selectionTimeout: *opts.ServerSelectionTimeout,
	}
	if opts != nil && opts.LocalThreshold != nil { // localThresholdMS in the connection string
		m.localThreshold = *opts.LocalThreshold
	}
	m.primarySelector = description.CompositeSelector([]description.ServerSelector{
		description.ReadPrefSelector(readpref.Primary()), // ignored by sharded clusters
		description.LatencySelector(m.localThreshold),
	})
	go m.cacheMonitor()

	return &m, nil
}

func (m *Mongo) Description() description.Topology {
	return m.topology.Description()
}

// serverRole names the role of the server at addr in the current topology, for telemetry.
func (m *Mongo) serverRole(addr address.Address) string {
	for _, s := range m.topology.Description().Servers {
		if s.Addr == addr {
			switch s.Kind {
			case description.RSPrimary, description.Standalone, description.Mongos:
				return "primary"
			case description.RSSecondary:
				return "secondary"
			}
			return "other"
		}
	}
	return "other"
}

// Healthy reports whether the topology can serve requests (a primary, a standalone or a mongos is known).
func (m *Mongo) Healthy() bool {
	k := m.topology.Description().Kind
	return k != description.ReplicaSetNoPrimary && k != description.Unknown
}

func (m *Mongo) cacheGauge(name string, count float64) {
	_ = m.statsd.Gauge(name, count, []string{}, 1)
}

func (m *Mongo) cacheMonitor() {
	for {
		m.cacheGauge("cursors", float64(m.cursors.count()))
		m.cacheGauge("transactions", float64(m.transactions.count()))
		time.Sleep(1 * time.Second)
	}
}

// SelectionTimeout is how long a request may take to get to a connection: server selection and the wait in the pool.
func (m *Mongo) SelectionTimeout() time.Duration { return m.selectionTimeout }

func (m *Mongo) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.client == nil {
		// already closed
		return
	}

	m.roundTripCancel()

	m.log.Info("Disconnect")
	ctx, cancel := context.WithTimeout(context.Background(), disconnectTimeout)
	defer cancel()
	err := m.client.Disconnect(ctx)
	m.client = nil
	if err != nil {
		m.log.Info("Error disconnecting", zap.Error(err))
	}
}

func (m *Mongo) RoundTrip(msg *Message, tags []string) (_ *Message, err error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	rtStart := time.Now()
	defer func() {
		if msg.Meta.Wait == 0 {
			msg.Meta.Wait = time.Since(rtStart) // failed before a connection was checked out
		}
		if err != nil {
			msg.Meta.Failed = true
			if msg.Meta.ErrCode == 0 {
				msg.Meta.ErrCode = -1 // transport or client side failure
			}
		}
	}()

	var addr address.Address
	defer func() {
		if err != nil {
			cursorID, _ := msg.Op.CursorID()
			command, collection := msg.Op.CommandAndCollection()
			m.log.Error(
				"Round trip error",
				zap.Error(err),
				zap.Int64("cursor_id", cursorID),
				zap.Int32("op_code", int32(msg.Op.OpCode())),
				zap.String("address", addr.String()),
				zap.String("command", string(command)),
				zap.String("collection", collection),
			)
		}
	}()

	if m.client == nil {
		return nil, ClosedFailure(errors.New("connection closed"))
	}

	// CursorID is pinned to a server by CursorID-collection name key
	// Transaction is pinned to a server by the issued lsid
	requestCursorID, _ := msg.Op.CursorID()
	requestCommand, collection := msg.Op.CommandAndCollection()
	transactionDetails := msg.Op.TransactionDetails()
	db := ""
	if requestCursorID != 0 {
		db = databaseOf(msg.Op)
	}

	// The read preference of the request, when the proxy is asked to honor it (a read on a secondary is never the default)
	var rp *readpref.ReadPref
	if msg.HonorReadPreference {
		var rperr error
		if rp, rperr = RouteReadPreference(msg.Op); rperr != nil {
			return m.errorReply(msg, 2, "BadValue", rperr.Error())
		}
	}
	// One deadline for the way to a connection: server selection and the wait in the pool's queue
	ctx, cancel := context.WithTimeout(m.roundTripCtx, m.selectionTimeout)
	defer cancel()

	server, err := m.selectServer(ctx, requestCursorID, db, collection, transactionDetails, rp)
	if err != nil {
		if rp != nil { // as a mongos does: the request is refused, the connection stays
			return m.errorReply(msg, 133, "FailedToSatisfyReadPreference", fmt.Sprintf("Could not find host matching read preference %s: %v", rp, err))
		}
		return nil, NoServerFailure(err)
	}

	conn, err := m.checkoutConnection(ctx, server)
	if err != nil {
		return nil, CheckoutFailure(err)
	}

	addr = conn.Address()
	msg.Meta.Wait = time.Since(rtStart)
	msg.Meta.Address = addr.String()
	msg.Meta.Role = m.serverRole(addr)
	tags = append(
		tags,
		fmt.Sprintf("address:%s", conn.Address().String()),
	)

	defer func() {
		err := conn.Close()
		if err != nil {
			m.log.Error("Error closing Mongo connection", zap.Error(err), zap.String("address", addr.String()))
		}
	}()

	// see https://github.com/mongodb/mongo-go-driver/blob/v1.7.2/x/mongo/driver/operation.go#L430-L432
	ep, ok := server.(driver.ErrorProcessor)
	if !ok {
		return nil, InternalFailure(errors.New("server ErrorProcessor type assertion failed"), false)
	}

	unacknowledged := msg.Op.Unacknowledged()
	upstreamStart := time.Now()
	wm, err := m.roundTrip(conn, msg.Wm, unacknowledged, tags)
	msg.Meta.Upstream = time.Since(upstreamStart)
	if err != nil {
		m.processError(err, ep, addr, conn)
		return nil, UpstreamFailure(err)
	}
	if unacknowledged {
		return &Message{}, nil
	}

	op, err := Decode(wm)
	if err != nil {
		return nil, InternalFailure(err, true)
	}

	// check if an error is returned in the server response
	opErr := op.Error()
	if opErr != nil {
		// process the error, but don't return it as we still want to forward the response to the client
		m.processError(opErr, ep, addr, conn)
		msg.Meta.Failed = true
		msg.Meta.ErrCode = errorCode(opErr)
	}

	if responseCursorID, ok := op.CursorID(); ok {
		if responseCursorID != 0 {
			if db == "" {
				db = databaseOf(msg.Op)
			}
			m.cursors.add(responseCursorID, db, collection, server)
		} else if requestCursorID != 0 {
			m.cursors.remove(requestCursorID, db, collection)
		}
	}

	if transactionDetails != nil {
		if transactionDetails.IsStartTransaction {
			m.transactions.add(transactionDetails.LsID, server)
		} else {
			if requestCommand == AbortTransaction || requestCommand == CommitTransaction {
				m.log.Debug("Removing transaction from the cache", zap.String("reqCommand", string(requestCommand)))
				m.transactions.remove(transactionDetails.LsID)
			}
		}
	}

	return &Message{
		Wm: wm,
		Op: op,
	}, nil
}

// errorReply answers a request with a command error and fails it for telemetry; the connection to the app stays open.
func (m *Mongo) errorReply(msg *Message, code int32, name, text string) (*Message, error) {
	reply := NewErrorReply(msg.Op, code, name, text)
	msg.Meta.Failed = true
	msg.Meta.ErrCode = code
	if reply == nil { // a legacy request that has no reply form
		return nil, errors.New(text)
	}
	return reply, nil
}

// selectorFor returns the selector for a read preference; nil is the primary.
func (m *Mongo) selectorFor(rp *readpref.ReadPref) description.ServerSelector {
	if rp == nil {
		return m.primarySelector
	}
	if v, ok := m.selectors.Load(rp); ok {
		return v.(description.ServerSelector)
	}
	sel := description.CompositeSelector([]description.ServerSelector{description.ReadPrefSelector(rp), description.LatencySelector(m.localThreshold)})
	// the preferences come from RouteReadPreference, which hands out one pointer for each distinct preference and keeps
	// at most maxCachedReadPref of them; past that, a selector is built for the request and dropped with it
	if m.selectorsN.Load() < maxCachedReadPref {
		if _, loaded := m.selectors.LoadOrStore(rp, sel); !loaded {
			m.selectorsN.Add(1)
		}
	}
	return sel
}

func (m *Mongo) selectServer(ctx context.Context, requestCursorID int64, db, collection string, transDetails *TransactionDetails, rp *readpref.ReadPref) (server driver.Server, err error) {
	defer func(start time.Time) {
		_ = m.statsd.Timing("server_selection", time.Since(start), []string{fmt.Sprintf("success:%v", err == nil)}, 1)
	}(time.Now())

	// Check for a pinned server based on current transaction lsid first
	if transDetails != nil {
		if server, ok := m.transactions.peek(transDetails.LsID); ok {
			m.log.Debug("found cached transaction", zap.String("lsid", fmt.Sprintf("%+v", transDetails)))
			return server, nil
		}
	}

	// Search for pinned cursor then
	if requestCursorID != 0 {
		server, ok := m.cursors.peek(requestCursorID, db, collection)
		if ok {
			m.log.Debug("Cached cursorID has been found", zap.Int64("cursor", requestCursorID), zap.String("collection", collection))
			return server, nil
		}
	}

	// Select a server: by the read preference of the request, the primary when there is none
	return m.topology.SelectServer(ctx, m.selectorFor(rp))
}

func (m *Mongo) checkoutConnection(ctx context.Context, server driver.Server) (conn driver.Connection, err error) {
	defer func(start time.Time) {
		addr := ""
		if conn != nil {
			addr = conn.Address().String()
		}
		_ = m.statsd.Timing("checkout_connection", time.Since(start), []string{
			fmt.Sprintf("address:%s", addr),
			fmt.Sprintf("success:%v", err == nil),
		}, 1)
	}(time.Now())

	conn, err = server.Connection(ctx)
	if err != nil {
		return nil, err
	}

	return conn, nil
}

// see https://github.com/mongodb/mongo-go-driver/blob/v1.7.2/x/mongo/driver/operation.go#L664-L681
func (m *Mongo) roundTrip(conn driver.Connection, req []byte, unacknowledged bool, tags []string) (res []byte, err error) {
	defer func(start time.Time) {
		tags = append(tags, fmt.Sprintf("success:%v", err == nil))

		_ = m.statsd.Distribution("request_size", float64(len(req)), tags, 1)
		if err == nil && !unacknowledged {
			// There is no response size for unacknowledged writes.
			_ = m.statsd.Distribution("response_size", float64(len(res)), tags, 1)
		}

		_ = m.statsd.Timing("round_trip", time.Since(start), tags, 1)
	}(time.Now())

	if err = conn.WriteWireMessage(m.roundTripCtx, req); err != nil {
		return nil, wrapNetworkError(err)
	}

	if unacknowledged {
		return nil, nil
	}

	if res, err = conn.ReadWireMessage(m.roundTripCtx); err != nil {
		return nil, wrapNetworkError(err)
	}

	return res, nil
}

func wrapNetworkError(err error) error {
	labels := []string{driver.NetworkError}
	return driver.Error{Message: err.Error(), Labels: labels, Wrapped: err}
}

// Process the error with the given ErrorProcessor, returning true if processing causes the topology to change
func (m *Mongo) processError(err error, ep driver.ErrorProcessor, addr address.Address, conn driver.Connection) {
	last := m.Description()

	// gather fields for logging
	fields := []zap.Field{
		zap.String("address", addr.String()),
		zap.Error(err),
	}
	if derr, ok := err.(driver.Error); ok {
		fields = append(fields, zap.Int32("error_code", derr.Code))
		fields = append(fields, zap.Strings("error_labels", derr.Labels))
		fields = append(fields, zap.NamedError("error_wrapped", derr.Wrapped))
	}
	if werr, ok := err.(driver.WriteConcernError); ok {
		fields = append(fields, zap.Int64("error_code", werr.Code))
	}

	// process the error
	ep.ProcessError(err, conn)

	// log if the error changed the topology
	if errorChangesTopology(err) {
		desc := m.Description()

		fields = append(fields, topologyChangedFields(&last, &desc)...)
		m.log.Error("Topology changing error", fields...)
	}
}

// see https://github.com/mongodb/mongo-go-driver/blob/v1.7.2/x/mongo/driver/topology/server.go#L432-L505
func errorChangesTopology(err error) bool {
	if cerr, ok := err.(driver.Error); ok && (cerr.NodeIsRecovering() || cerr.NotPrimary()) {
		return true
	}
	if wcerr, ok := err.(driver.WriteConcernError); ok && (wcerr.NodeIsRecovering() || wcerr.NotPrimary()) {
		return true
	}

	wrappedConnErr := unwrapConnectionError(err)
	if wrappedConnErr == nil {
		return false
	}

	// Ignore transient timeout errors.
	if netErr, ok := wrappedConnErr.(net.Error); ok && netErr.Timeout() {
		return false
	}
	if wrappedConnErr == context.Canceled || wrappedConnErr == context.DeadlineExceeded {
		return false
	}

	return true
}

// see https://github.com/mongodb/mongo-go-driver/blob/v1.7.2/x/mongo/driver/topology/server.go#L949-L969
func unwrapConnectionError(err error) error {
	connErr, ok := err.(topology.ConnectionError)
	if ok {
		return connErr.Wrapped
	}

	driverErr, ok := err.(driver.Error)
	if !ok || !driverErr.NetworkError() {
		return nil
	}

	connErr, ok = driverErr.Wrapped.(topology.ConnectionError)
	if ok {
		return connErr.Wrapped
	}

	return nil
}
