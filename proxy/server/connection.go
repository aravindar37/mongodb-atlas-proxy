// This file is derived from mongobetween (https://github.com/coinbase/mongobetween), licensed under the Apache
// License, Version 2.0. It has been modified by the mongodb-atlas-proxy authors; see NOTICE for a summary of the changes.

package server

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"runtime/debug"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"go.uber.org/zap"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/auth"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/mongo"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/telemetry"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/throttle"
)

const unknownApp = "_unknown"

// maxAppNameLen is the longest app name the proxy uses; MongoDB drivers limit appName to 128 bytes.
const maxAppNameLen = 128

// Telemetry is what a proxy needs to attribute requests to applications and record them. A nil *Telemetry turns
// everything off.
type Telemetry struct {
	Rec *telemetry.Recorder

	// DBPattern maps a database name to an application when the client did not send an appName, for example
	// ^app_(\d+)$ with template app-$1. Optional.
	DBPattern  *regexp.Regexp
	DBTemplate string

	// StatsdAppTag adds an app:<name> tag to the existing StatsD metrics.
	StatsdAppTag bool
}

// errors that end a connection without being a fault of the proxy
var (
	errIdleTimeout    = errors.New("connection idle for too long")
	errMessageTimeout = errors.New("message not received in time")
	errBadMessageSize = errors.New("message length outside the allowed range")
	errRefused        = errors.New("request refused")
	errTooManyLogins  = errors.New("too many failed logins")
)

// panics are logged with a stack, but not more than a few per minute
var panicLog = &logLimiter{max: 5, every: time.Minute}

type connection struct {
	log    *zap.Logger
	statsd *statsd.Client

	address string
	conn    net.Conn
	kill    chan interface{}
	buffer  []byte

	mongoLookup MongoLookup
	dynamic     *Dynamic

	tel     *Telemetry
	cluster string
	appName string
	app     *telemetry.App

	thr        *throttle.Manager
	lim        *throttle.Limiter // the limiter of the app this connection belongs to (nil until needed, reset when the app changes)
	sec        *Security
	readArmed  bool // a read deadline is set on conn
	writeArmed bool // a write deadline is set on conn
	authed     bool
	identity   string
	user       *auth.User
	sasl       *auth.Session
	authFailed int
	ownedDB    auth.OwnedCache // the last database the identity was allowed to use
}

func handleConnection(log *zap.Logger, sd *statsd.Client, address string, conn net.Conn, mongoLookup MongoLookup, dynamic *Dynamic, kill chan interface{}, tel *Telemetry, cluster string, sec *Security, thr *throttle.Manager) {
	defer func() {
		if r := recover(); r != nil {
			if ok, suppressed := panicLog.Allow(); ok {
				log.Error("Connection crashed", zap.String("panic", fmt.Sprintf("%v", r)), zap.String("stack", string(debug.Stack())), zap.Int("suppressed", suppressed))
			}
		}
	}()

	if sec == nil {
		sec = &Security{Limits: DefaultLimits()}
	}
	c := connection{
		log:    log,
		statsd: sd,

		address: address,
		conn:    conn,
		kill:    kill,

		mongoLookup: mongoLookup,
		dynamic:     dynamic,

		tel:     tel,
		cluster: cluster,
		sec:     sec,
		thr:     thr,
	}
	defer c.releaseApp()
	if sec.MTLSIdentity && !c.identityFromCertificate() {
		return
	}
	c.processMessages()
}

// identityFromCertificate takes the identity of the connection from the common name of the client certificate. A
// connection without a usable certificate is refused.
func (c *connection) identityFromCertificate() bool {
	if tc, ok := c.conn.(*tls.Conn); ok {
		if certs := tc.ConnectionState().PeerCertificates; len(certs) > 0 {
			if name := certs[0].Subject.CommonName; name != "" && len(name) <= maxAppNameLen {
				c.setIdentity(name)
				return true
			}
		}
	}
	c.reject(telemetry.RejectUnauthorized)
	c.log.Warn("Connection refused: no usable client certificate")
	return false
}

// setIdentity records who the connection is. From now on the app is the identity, whatever appName the client sends.
func (c *connection) setIdentity(name string) {
	c.authed = true
	c.identity = name
	c.user = nil
	if c.sec.Users != nil {
		c.user, _ = c.sec.Users.Lookup(name)
	}
	if c.tel != nil {
		c.setApp(name)
	}
}

func (c *connection) reject(reason string) {
	if c.tel != nil {
		c.tel.Rec.Reject(reason)
	}
}

func (c *connection) processMessages() {
	for {
		err := c.handleMessage()
		if err != nil {
			switch {
			case err == io.EOF:
			case errors.Is(err, errIdleTimeout):
				c.log.Info("Closing idle connection")
			default:
				select {
				case <-c.kill:
					// ignore errors from force shutdown
				default:
					c.log.Error("Error handling message", zap.Error(err))
				}
			}
			return
		}
	}
}

func (c *connection) handleMessage() (err error) {
	var tags []string

	// The clock starts when the request arrives, not when we start waiting for it, so client idle time between
	// requests is not counted.
	var wm []byte
	var t0 time.Time
	if wm, t0, err = c.readWireMessage(); err != nil {
		return
	}
	reqBytes := len(wm)

	defer func() {
		tags := append(tags, fmt.Sprintf("success:%v", err == nil))
		_ = c.statsd.Timing("handle_message", time.Since(t0), tags, 1)
	}()

	var op mongo.Operation
	if op, err = mongo.Decode(wm); err != nil {
		return
	}

	isMaster := op.IsIsMaster()
	command, collection := op.CommandAndCollection()
	unacknowledged := op.Unacknowledged()

	// Classify the request and work out which app it belongs to. A handshake is always looked at (it carries the
	// appName); other requests only while telemetry is collecting or when the identity rules need the command.
	var info mongo.RequestInfo
	tracking := false
	classified := false
	if c.tel != nil && (isMaster || c.tel.Rec.Enabled()) || c.sec.needsInfo() || c.throttling() {
		info, classified = mongo.Classify(op), true
	}
	if c.tel != nil && classified {
		c.identify(info)
		tracking = c.tel.Rec.Enabled()
	}

	tags = append(
		tags,
		fmt.Sprintf("request_op_code:%v", op.OpCode()),
		fmt.Sprintf("is_master:%v", isMaster),
		fmt.Sprintf("command:%s", string(command)),
		fmt.Sprintf("collection:%s", collection),
		fmt.Sprintf("unacknowledged:%v", unacknowledged),
	)
	if c.tel != nil && c.tel.StatsdAppTag && c.appName != "" {
		tags = append(tags, "app:"+c.appName)
	}
	c.log.Debug(
		"Request",
		zap.Int32("op_code", int32(op.OpCode())),
		zap.Bool("is_master", isMaster),
		zap.String("command", string(command)),
		zap.String("collection", collection),
		zap.Int("request_size", reqBytes),
	)

	req := &mongo.Message{
		Wm: wm,
		Op: op,
	}
	local := isMaster // answered by the proxy itself
	var res *mongo.Message
	if tracking {
		if c.app == nil {
			c.setApp(unknownApp)
		}
		began := c.tel.Rec.Begin(c.app)
		defer func() { c.finish(info, req, res, began, local, err, t0, reqBytes) }()
	}

	// Authentication and database rules. The proxy's own handshake reply needs no login.
	if !isMaster && classified && c.sec.authRequired() {
		reply, denied, code, gerr := c.gate(op, info)
		if gerr != nil {
			if reply != nil {
				_ = c.write(reply.Wm) // tell the client why before the connection ends
			}
			err = gerr
			return
		}
		if denied {
			if code != 0 { // an error reply; a step of a successful login has no error code
				req.Meta.Failed, req.Meta.ErrCode = true, code
			}
			local = true
			if reply == nil { // a request that cannot be answered
				err = errRefused
				return
			}
			res = reply
		}
	}

	// The limiter: before a pooled connection is taken, so a refused request never uses one.
	var admitted throttle.Decision
	if res == nil && !isMaster && classified && c.throttling() {
		var reply *mongo.Message
		var code int32
		if admitted, reply, code, err = c.admit(op, info, unacknowledged); err != nil {
			return
		}
		if reply != nil {
			req.Meta.Failed, req.Meta.ErrCode = true, code
			local = true
			res = reply
		}
	}

	if res == nil {
		res, err = c.roundTrip(req, isMaster, tags)
		c.release(admitted) // the operation is no longer running at Atlas, whatever the result
		if err != nil {
			// A failure of the proxy itself is answered with an error reply and the connection stays open; only a
			// request that has no reply form (an unacknowledged write) ends the connection, as it did before.
			reply, f := mongo.FailureReply(op, err)
			if reply == nil {
				if f != nil {
					c.log.Warn("Request failed and has no reply form: closing the connection", zap.Error(f))
				}
				return
			}
			c.log.Debug("Request failed in the proxy", zap.Error(f), zap.Int32("code", f.Code))
			req.Meta.Failed, req.Meta.ErrCode = true, f.Code
			local = f.Local
			res, err = reply, nil
		}
	}

	if unacknowledged {
		c.log.Debug("Unacknowledged request")
		return
	}

	tags = append(
		tags,
		fmt.Sprintf("response_op_code:%v", res.Op.OpCode()),
	)

	if err = c.write(res.Wm); err != nil {
		return
	}

	c.log.Debug(
		"Response",
		zap.Int32("op_code", int32(res.Op.OpCode())),
		zap.Int("response_size", len(res.Wm)),
	)
	return
}

// gate applies the login requirement and the database rules to a request. When it returns denied, the request is not
// forwarded: reply (if not nil) is sent to the client instead, and code is the MongoDB error code of that reply, or 0 for
// the reply to a step of a successful login. An error ends the connection.
func (c *connection) gate(op mongo.Operation, info mongo.RequestInfo) (reply *mongo.Message, denied bool, code int32, err error) {
	switch info.Command {
	case "saslStart", "saslContinue":
		return c.handleSASL(op, info)
	}
	if !c.authed {
		if info.Command == "ping" { // the health check of a driver, before it logs in
			return nil, false, 0, nil
		}
		c.reject(telemetry.RejectUnauthorized)
		return mongo.NewErrorReply(op, 13, "Unauthorized", "command "+info.Command+" requires authentication"), true, 13, nil
	}
	if c.sec.EnforceDB {
		if why := c.sec.Policy.CheckCached(c.identity, c.user, info.Command, info.DB, mongo.CommandDocument(op), &c.ownedDB); why != "" {
			c.reject(telemetry.RejectDBDenied)
			c.log.Warn("Request refused", zap.String("app", c.identity), zap.String("command", info.Command), zap.String("db", info.DB))
			return mongo.NewErrorReply(op, 13, "Unauthorized", why), true, 13, nil
		}
	}
	return nil, false, 0, nil
}

// handleSASL runs one step of the SCRAM-SHA-256 login.
func (c *connection) handleSASL(op mongo.Operation, info mongo.RequestInfo) (*mongo.Message, bool, int32, error) {
	if c.sec.Users == nil { // certificate identity only
		return mongo.NewErrorReply(op, 59, "CommandNotFound", "no such command: '"+info.Command+"'"), true, 59, nil
	}
	if c.authed {
		return mongo.NewErrorReply(op, 18, "AuthenticationFailed", "Already authenticated"), true, 18, nil
	}
	if c.sasl == nil {
		var err error
		if c.sasl, err = auth.NewSession(c.sec.Users); err != nil {
			return nil, true, 0, err
		}
	}
	reply, done, aerr := c.sasl.Handle(mongo.CommandDocument(op), info.Command)
	if aerr != nil {
		if aerr == auth.ErrAuthFailed {
			c.reject(telemetry.RejectAuthFailed)
			c.log.Warn("Login failed")
			delay := c.sec.AuthFailDelay
			if delay > 0 {
				time.Sleep(delay)
			}
			if c.authFailed++; c.sec.MaxAuthFailures > 0 && c.authFailed >= c.sec.MaxAuthFailures {
				return mongo.NewErrorReply(op, aerr.Code, aerr.CodeName, aerr.Msg), true, aerr.Code, errTooManyLogins
			}
		}
		return mongo.NewErrorReply(op, aerr.Code, aerr.CodeName, aerr.Msg), true, aerr.Code, nil
	}
	if done {
		c.setIdentity(c.sasl.User().Name)
		c.log.Info("Login", zap.String("app", c.identity))
	}
	return mongo.NewDocumentReply(op, reply), true, 0, nil
}

// identify attaches the connection to an app: the identity of a logged-in connection, else the appName of a handshake,
// else the database name pattern. When clients must log in, only the login names the app: until then the connection is
// _unknown, so that a client cannot have its requests (or its handshake) counted for another app by claiming its name.
func (c *connection) identify(info mongo.RequestInfo) {
	if c.authed || c.sec.authRequired() {
		return
	}
	if name := info.AppName; name != "" {
		if len(name) > maxAppNameLen {
			name = name[:maxAppNameLen]
		}
		c.setApp(name)
		return
	}
	if (c.appName == "" || c.appName == unknownApp) && c.tel.DBPattern != nil && info.DB != "" {
		if m := c.tel.DBPattern.FindStringSubmatchIndex(info.DB); m != nil {
			c.setApp(string(c.tel.DBPattern.ExpandString(nil, c.tel.DBTemplate, info.DB, m)))
		}
	}
}

func (c *connection) setApp(name string) {
	if c.app != nil && c.appName == name {
		return
	}
	if c.app != nil {
		c.app.ConnClose()
	}
	c.appName = name
	c.lim = nil
	c.app = c.tel.Rec.App(c.cluster, name)
	c.app.ConnOpen()
}

func (c *connection) releaseApp() {
	if c.app != nil {
		c.app.ConnClose()
		c.app = nil
	}
}

// finish hands a completed request to telemetry.
func (c *connection) finish(info mongo.RequestInfo, req, res *mongo.Message, began, local bool, err error, t0 time.Time, reqBytes int) {
	o := telemetry.Obs{
		Command: info.Command, Class: string(info.Class), DB: info.DB, Collection: info.Collection,
		OK: err == nil && !req.Meta.Failed, ErrCode: req.Meta.ErrCode,
		Total: time.Since(t0), Upstream: req.Meta.Upstream, Wait: req.Meta.Wait, Role: req.Meta.Role,
		BytesIn: reqBytes, Docs: info.Docs,
	}
	if local { // the proxy answered itself
		o.Role, o.Upstream, o.Wait = "local", 0, 0
	}
	if err != nil && o.ErrCode == 0 {
		o.ErrCode = -1
	}
	if res != nil {
		o.BytesOut = len(res.Wm)
	}
	c.tel.Rec.Finish(c.app, began, o)
}

// readWireMessage reads one message and returns when its first bytes arrived. The length that the client announces is
// checked before a buffer of that size is made, and the time to receive the rest of the message is limited.
func (c *connection) readWireMessage() ([]byte, time.Time, error) {
	lim := &c.sec.Limits
	var sizeBuf [4]byte

	// Deadlines are set only where they matter, because arming a timer costs a little on every request: the idle timeout
	// if configured, and the message timeout for messages large enough to hold a noticeable buffer (see smallMessage).
	if lim.IdleTimeout > 0 {
		_ = c.conn.SetReadDeadline(time.Now().Add(lim.IdleTimeout))
		c.readArmed = true
	} else if c.readArmed {
		_ = c.conn.SetReadDeadline(time.Time{})
		c.readArmed = false
	}
	if cap(c.buffer) > maxRetainedBuffer {
		c.buffer = nil // do not keep a very large buffer for the rest of the connection's life
	}

	_, err := io.ReadFull(c.conn, sizeBuf[:])
	if err != nil {
		if isTimeout(err) {
			c.reject(telemetry.RejectIdleTimeout)
			return nil, time.Time{}, errIdleTimeout
		}
		return nil, time.Time{}, err
	}
	arrived := time.Now()

	// read the length as an int32
	size := (int32(sizeBuf[0])) | (int32(sizeBuf[1]) << 8) | (int32(sizeBuf[2]) << 16) | (int32(sizeBuf[3]) << 24)
	maxSize := int32(lim.MaxMessageBytes) // #nosec G115 -- Security.Validate keeps it at or below 1 GiB
	if maxSize <= 0 {
		maxSize = DefaultMaxMessageBytes
	}
	if size < minMessageBytes || size > maxSize {
		c.reject(telemetry.RejectMessageSize)
		if ok, suppressed := badSizeLog.Allow(); ok {
			c.log.Warn("Message length outside the allowed range, closing the connection", zap.Int32("length", size), zap.Int32("max", maxSize), zap.Int("suppressed", suppressed))
		}
		return nil, time.Time{}, errBadMessageSize
	}
	if int(size) > cap(c.buffer) {
		c.buffer = make([]byte, 0, size)
	}

	buffer := c.buffer[:size]
	copy(buffer, sizeBuf[:])

	if lim.MessageTimeout > 0 && size > smallMessage {
		_ = c.conn.SetReadDeadline(arrived.Add(lim.MessageTimeout))
		c.readArmed = true
	}
	_, err = io.ReadFull(c.conn, buffer[4:])
	if err != nil {
		if isTimeout(err) {
			c.reject(telemetry.RejectMsgTimeout)
			return nil, time.Time{}, errMessageTimeout
		}
		return nil, time.Time{}, err
	}

	return buffer, arrived, nil
}

var badSizeLog = &logLimiter{max: 5, every: 10 * time.Second}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// write sends a reply to the client within the write timeout.
func (c *connection) write(b []byte) error {
	if d := c.sec.Limits.WriteTimeout; d > 0 && len(b) > smallMessage {
		_ = c.conn.SetWriteDeadline(time.Now().Add(d))
		c.writeArmed = true
	} else if c.writeArmed {
		_ = c.conn.SetWriteDeadline(time.Time{})
		c.writeArmed = false
	}
	_, err := c.conn.Write(b)
	return err
}

func (c *connection) roundTrip(msg *mongo.Message, isMaster bool, tags []string) (*mongo.Message, error) {
	dynamic := c.dynamic.ForAddress(c.address)
	if dynamic.DisableWrites {
		command, _ := msg.Op.CommandAndCollection()
		if mongo.IsWrite(command) {
			return nil, mongo.WritesDisabledFailure()
		}
	}

	redirectTo := dynamic.RedirectTo
	if redirectTo == "" {
		redirectTo = c.address
	}
	client := c.mongoLookup(redirectTo)
	if client == nil {
		return nil, mongo.NoClusterFailure()
	}

	if isMaster {
		c.log.Debug("Non-proxied ismaster response", zap.Int32("request_id", msg.Op.RequestID()))
		return mongo.IsMasterResponseWith(msg.Op, client.Description(), c.sec.mechanisms())
	}

	msg.HonorReadPreference = c.dynamic.honorFor(dynamic)
	return client.RoundTrip(msg, tags)
}

// throttling reports whether requests go through the limiter.
func (c *connection) throttling() bool { return c.thr != nil && c.tel != nil && c.thr.Enabled() }

// limiter returns the limiter of the app of this connection; the app is _unknown until it is known.
func (c *connection) limiter() *throttle.Limiter {
	if c.lim == nil {
		if c.app == nil {
			c.setApp(unknownApp)
		}
		c.lim = c.thr.Limiter(c.cluster, c.appName)
	}
	return c.lim
}

var throttleOutcome = map[throttle.Outcome]int{
	throttle.Delayed: telemetry.ThrottleDelayed, throttle.Rejected: telemetry.ThrottleRejected, throttle.WouldDelay: telemetry.ThrottleWouldDelay,
	throttle.WouldReject: telemetry.ThrottleWouldReject, throttle.Overrun: telemetry.ThrottleOverrun, throttle.Exempt: telemetry.ThrottleExempt,
}

// admit asks the limiter about a request that is about to be sent to Atlas. It waits when the limiter says so. A refused
// request comes back as the reply to send (the Atlas overload error) and its code; an error ends the connection.
func (c *connection) admit(op mongo.Operation, info mongo.RequestInfo, unacknowledged bool) (dec throttle.Decision, reply *mongo.Message, code int32, err error) {
	lim := c.limiter()
	dec = lim.Admit(throttle.Request{Command: info.Command, Class: string(info.Class), Docs: info.Docs, InTxn: info.InTxn,
		TxnStart: info.TxnStart, Unacknowledged: unacknowledged}, c.kill)
	if dec.Outcome != throttle.Allowed {
		if i, ok := throttleOutcome[dec.Outcome]; ok {
			c.app.Throttle(i, dec.Lost())
		}
	}
	switch dec.Outcome {
	case throttle.Rejected:
		rr := c.thr.Reject(c.appName, dec.Why)
		reply = mongo.NewErrorReplyLabels(op, rr.Code, rr.CodeName, rr.Message, rr.Labels)
		if reply == nil { // a legacy request that has no reply form
			return dec, nil, 0, errRefused
		}
		return dec, reply, rr.Code, nil
	}
	if dec.Delay > 0 && !c.sleep(dec.Delay) { // the proxy is closing
		lim.Done(dec)
		return dec, nil, 0, io.EOF
	}
	return dec, nil, 0, nil
}

// release gives back the in-flight slot of an admitted request.
func (c *connection) release(d throttle.Decision) {
	if d.Held() && c.lim != nil {
		c.lim.Done(d)
	}
}

// sleep waits for d, and returns false if the proxy is shut down meanwhile.
func (c *connection) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-c.kill:
		return false
	}
}
