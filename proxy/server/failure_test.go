// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package server

// A failure of the proxy itself (writes disabled for an address, no cluster for it, a closed or unreachable cluster) is
// answered with an error reply and the connection of the app stays open.

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.uber.org/zap"

	mdbap "github.com/aravindar37/mongodb-atlas-proxy/proxy/mongo"
)

// rawMsg is an OP_MSG with one body section.
func rawMsg(reqID int32, flags uint32, doc bson.D) []byte {
	b, _ := bson.Marshal(doc)
	buf := make([]byte, 16+4+1, 16+4+1+len(b))
	binary.LittleEndian.PutUint32(buf[0:], uint32(16+4+1+len(b)))
	binary.LittleEndian.PutUint32(buf[4:], uint32(reqID))
	binary.LittleEndian.PutUint32(buf[12:], 2013)
	binary.LittleEndian.PutUint32(buf[16:], flags)
	return append(buf, b...)
}

// readReply reads one OP_MSG reply and returns its document.
func readReply(t *testing.T, c net.Conn) (bson.M, error) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(15 * time.Second))
	var hdr [4]byte
	if _, err := io.ReadFull(c, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.LittleEndian.Uint32(hdr[:])
	rest := make([]byte, n-4)
	if _, err := io.ReadFull(c, rest); err != nil {
		return nil, err
	}
	var m bson.M
	assert.Nil(t, bson.Unmarshal(rest[12+4+1:], &m)) // requestID, responseTo, opCode, flags, section kind
	return m, nil
}

func labels(m bson.M) []string {
	var out []string
	if a, ok := m["errorLabels"].(bson.A); ok {
		for _, l := range a {
			out = append(out, l.(string))
		}
	}
	return out
}

// startFailureProxy starts a proxy for the cluster that lookup returns; dynamic is the content of the dynamic file.
func startFailureProxy(t *testing.T, dynamicFor func(port int) string, lookup func(port int) *mdbap.Mongo) int {
	t.Helper()
	sd, err := statsd.New("localhost:8125")
	assert.Nil(t, err)
	port := freePort(t)
	url := ""
	if dynamicFor != nil {
		f, err := os.CreateTemp("", "*.json")
		assert.Nil(t, err)
		_, err = f.WriteString(dynamicFor(port))
		assert.Nil(t, err)
		assert.Nil(t, f.Close())
		t.Cleanup(func() { _ = os.Remove(f.Name()) })
		url = f.Name()
	}
	d, err := NewDynamic(url, zap.NewNop())
	assert.Nil(t, err)
	address := fmt.Sprintf(":%d", port)
	p, err := NewProxy(zap.NewNop(), sd, "label", "tcp4", address, false, func(a string) *mdbap.Mongo {
		if a == address {
			return lookup(port)
		}
		return nil
	}, d)
	assert.Nil(t, err)
	go func() { _ = p.Run() }()
	t.Cleanup(p.Shutdown)
	waitListening(t, port)
	return port
}

func connectUpstream(t *testing.T, uri string) *mdbap.Mongo {
	t.Helper()
	sd, err := statsd.New("localhost:8125")
	assert.Nil(t, err)
	up, err := mdbap.Connect(zap.NewNop(), sd, options.Client().ApplyURI(uri), false)
	assert.Nil(t, err)
	t.Cleanup(up.Close)
	return up
}

func rawConn(t *testing.T, port int) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp4", fmt.Sprintf("127.0.0.1:%d", port))
	assert.Nil(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func findCmd() bson.D {
	return bson.D{{Key: "find", Value: "failure_test"}, {Key: "filter", Value: bson.D{}}, {Key: "$db", Value: "test"}}
}

func insertCmd() bson.D {
	return bson.D{{Key: "insert", Value: "failure_test"}, {Key: "documents", Value: bson.A{bson.D{{Key: "a", Value: 1}}}}, {Key: "$db", Value: "test"}}
}

// With the driver: a write for an address whose writes are disabled fails with a command error, the same connection
// carries the next request, and no connection is closed.
func TestDisabledWritesGetAnErrorReplyAndKeepTheConnection(t *testing.T) {
	up := connectUpstream(t, upstreamURI())
	port := startFailureProxy(t, func(port int) string {
		return fmt.Sprintf(`{"Clusters": {":%d": {"DisableWrites": true}}}`, port)
	}, func(int) *mdbap.Mongo { return up })

	var created, closed atomic.Int64
	mon := &event.PoolMonitor{Event: func(e *event.PoolEvent) {
		switch e.Type {
		case event.ConnectionCreated:
			created.Add(1)
		case event.ConnectionClosed:
			closed.Add(1)
		}
	}}
	client := setupClient(t, "localhost", port, options.Client().SetMaxPoolSize(1).SetPoolMonitor(mon))
	defer func() { _ = client.Disconnect(ctx) }()
	coll := client.Database("test").Collection("failure_test")

	for i := 0; i < 3; i++ {
		_, err := coll.InsertOne(ctx, bson.D{{Key: "a", Value: i}})
		var ce mongo.CommandError
		if assert.True(t, errors.As(err, &ce), "a command error, not a network error: %v", err) {
			assert.EqualValues(t, 13, ce.Code)
			assert.Equal(t, "Unauthorized", ce.Name)
			assert.False(t, ce.HasErrorLabel("RetryableWriteError"), "a disabled write is not retried")
		}
		assert.False(t, mongo.IsNetworkError(err))
		_, err = coll.CountDocuments(ctx, bson.D{}) // reads still work
		assert.Nil(t, err)
	}
	assert.EqualValues(t, 0, closed.Load(), "no connection of the app was closed")
	assert.EqualValues(t, 1, created.Load(), "one connection carried all of it")
}

func TestNoClusterForTheAddressGetsAnErrorReply(t *testing.T) {
	port := startFailureProxy(t, func(port int) string {
		return fmt.Sprintf(`{"Clusters": {":%d": {"RedirectTo": ":1"}}}`, port)
	}, func(int) *mdbap.Mongo { return nil })
	c := rawConn(t, port)
	for i := int32(1); i <= 3; i++ { // the connection stays open
		_, err := c.Write(rawMsg(i, 0, findCmd()))
		assert.Nil(t, err)
		m, err := readReply(t, c)
		if !assert.Nil(t, err, "request %d", i) {
			return
		}
		assert.EqualValues(t, 0.0, m["ok"])
		assert.EqualValues(t, 1, m["code"])
		assert.Equal(t, "InternalError", m["codeName"])
		assert.Empty(t, labels(m))
	}
}

func TestClosedClusterGetsShutdownInProgress(t *testing.T) {
	up := connectUpstream(t, upstreamURI())
	port := startFailureProxy(t, nil, func(int) *mdbap.Mongo { return up })
	c := rawConn(t, port)

	_, err := c.Write(rawMsg(1, 0, findCmd()))
	assert.Nil(t, err)
	m, err := readReply(t, c)
	assert.Nil(t, err)
	assert.EqualValues(t, 1.0, m["ok"], "the request works while the cluster is open")

	up.Close()
	for i := int32(2); i <= 3; i++ {
		_, err = c.Write(rawMsg(i, 0, findCmd()))
		assert.Nil(t, err)
		m, err = readReply(t, c)
		if !assert.Nil(t, err, "the connection stays open") {
			return
		}
		assert.EqualValues(t, 91, m["code"])
		assert.Equal(t, "ShutdownInProgress", m["codeName"])
		assert.Equal(t, []string{"RetryableWriteError"}, labels(m))
	}
}

func TestUnreachableClusterGetsHostUnreachable(t *testing.T) {
	up := connectUpstream(t, "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=300")
	port := startFailureProxy(t, nil, func(int) *mdbap.Mongo { return up })
	c := rawConn(t, port)
	for i := int32(1); i <= 2; i++ {
		t0 := time.Now()
		_, err := c.Write(rawMsg(i, 0, insertCmd()))
		assert.Nil(t, err)
		m, err := readReply(t, c)
		if !assert.Nil(t, err, "the connection stays open") {
			return
		}
		assert.EqualValues(t, 0.0, m["ok"])
		assert.EqualValues(t, 6, m["code"])
		assert.Equal(t, "HostUnreachable", m["codeName"])
		assert.Equal(t, []string{"RetryableWriteError"}, labels(m))
		assert.NotContains(t, m["errmsg"], "127.0.0.1", "the cause stays in the log")
		assert.True(t, time.Since(t0) < 5*time.Second)
	}
}

// An unacknowledged write has no reply to carry the error: the connection is closed, as before.
func TestUnacknowledgedWriteFailureClosesTheConnection(t *testing.T) {
	up := connectUpstream(t, upstreamURI())
	port := startFailureProxy(t, func(port int) string {
		return fmt.Sprintf(`{"Clusters": {":%d": {"DisableWrites": true}}}`, port)
	}, func(int) *mdbap.Mongo { return up })
	c := rawConn(t, port)
	const moreToCome = 1 << 1
	_, err := c.Write(rawMsg(1, moreToCome, insertCmd()))
	assert.Nil(t, err)
	assert.True(t, closedByPeer(c, 5*time.Second))
}

func TestServerSelectionTimeoutDefaultsToTheDriversAndComesFromTheURI(t *testing.T) {
	assert.Equal(t, 30*time.Second, mdbap.DefaultServerSelectionTimeout, "the default of every MongoDB driver")
	assert.Equal(t, 30*time.Second, connectUpstream(t, upstreamURI()).SelectionTimeout(), "set when the URI has none")
	assert.Equal(t, 750*time.Millisecond, connectUpstream(t, upstreamURI()+"?serverSelectionTimeoutMS=750").SelectionTimeout(), "the URI wins")
}

// A request that waits for a pooled connection longer than the server selection timeout is answered with a timeout
// and the connection of the app stays open; before, it waited without limit.
func TestWaitForAPooledConnectionIsBounded(t *testing.T) {
	// a one-connection pool, and a document for $where to sleep on
	up := connectUpstream(t, upstreamURI()+"?maxPoolSize=1&minPoolSize=0&serverSelectionTimeoutMS=400")
	// the same server as the proxy's upstream: localhost, or mongo1 when CI runs the tests in a container next to the services
	seed, err := mongo.Connect(ctx, options.Client().ApplyURI(upstreamURI()))
	if !assert.Nil(t, err) {
		return
	}
	defer func() { _ = seed.Disconnect(ctx) }()
	_, err = seed.Database("test").Collection("failure_test").InsertOne(ctx, bson.D{{Key: "a", Value: 1}})
	assert.Nil(t, err)
	port := startFailureProxy(t, nil, func(int) *mdbap.Mongo { return up })

	slow := bson.D{{Key: "find", Value: "failure_test"}, {Key: "filter", Value: bson.D{{Key: "$where", Value: "sleep(2500) || true"}}}, {Key: "$db", Value: "test"}}
	busy := rawConn(t, port)
	_, err = busy.Write(rawMsg(1, 0, slow)) // holds the only connection for 2.5 s
	assert.Nil(t, err)
	time.Sleep(300 * time.Millisecond)

	waiter := rawConn(t, port)
	for i := int32(1); i <= 2; i++ {
		t0 := time.Now()
		_, err = waiter.Write(rawMsg(i, 0, findCmd()))
		assert.Nil(t, err)
		m, err := readReply(t, waiter)
		if !assert.Nil(t, err, "the connection of the waiting app stays open") {
			return
		}
		took := time.Since(t0)
		assert.EqualValues(t, 50, m["code"])
		assert.Equal(t, "MaxTimeMSExpired", m["codeName"])
		assert.Empty(t, labels(m), "no retry: it would only queue again")
		assert.True(t, took > 300*time.Millisecond && took < 1500*time.Millisecond, "failed after the timeout, not at once and not after the slow request: %s", took)
		if i == 1 {
			time.Sleep(50 * time.Millisecond)
		}
	}
	// the slow request itself still gets its answer
	m, err := readReply(t, busy)
	assert.Nil(t, err)
	assert.EqualValues(t, 1.0, m["ok"])
}
