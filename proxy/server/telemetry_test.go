// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package server

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"regexp"
	"testing"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.uber.org/zap"

	mdbap "github.com/aravindar37/mongodb-atlas-proxy/proxy/mongo"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/telemetry"
)

// freePort asks the operating system for a TCP port that is free right now, so that tests do not depend on fixed ports
// or on the previous test's listener having been released.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	assert.Nil(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	assert.Nil(t, l.Close())
	return port
}

// waitListening returns once something accepts connections on the port.
func waitListening(t *testing.T, port int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp4", fmt.Sprintf("127.0.0.1:%d", port), 200*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("nothing is listening on port %d", port)
}

// upstreamURI is the MongoDB server these tests run against: a local one, or mongo1 when CI sets up the service containers.
func upstreamURI() string {
	if os.Getenv("CI") == "true" {
		return "mongodb://mongo1:27017/test"
	}
	return "mongodb://localhost:27017/test"
}

type statusApp struct {
	App      string           `json:"app"`
	Requests int64            `json:"requests"`
	Errors   int64            `json:"errors"`
	Ops      map[string]int64 `json:"ops"`
	Target   map[string]int64 `json:"target"`
	Conns    int64            `json:"conns"`
}

// settle waits until the apps' request counts stop changing. A request is recorded just after its reply is written, so a
// test that reads the status the moment the client has its reply can be a few microseconds early.
func settle(rec *telemetry.Recorder, apps ...string) {
	total := func() (n int64) {
		for _, a := range apps {
			st, _ := appStatus(rec, a)
			n += st.Requests
		}
		return n
	}
	last, stable := total(), 0
	for i := 0; i < 200 && stable < 3; i++ {
		time.Sleep(10 * time.Millisecond)
		if n := total(); n == last {
			stable++
		} else {
			last, stable = n, 0
		}
	}
}

func appStatus(rec *telemetry.Recorder, name string) (statusApp, bool) {
	for _, a := range rec.Status()["apps"].([]map[string]any) {
		if a["app"] == name {
			ops, _ := a["ops"].(map[string]int64)
			target, _ := a["target"].(map[string]int64)
			return statusApp{App: name, Requests: a["requests"].(int64), Errors: a["errors"].(int64), Ops: ops, Target: target, Conns: a["conns"].(int64)}, true
		}
	}
	return statusApp{}, false
}

// startTelemetryProxy starts a proxy in front of the test MongoDB and returns the port it listens on.
func startTelemetryProxy(t *testing.T, rec *telemetry.Recorder) int {
	t.Helper()
	sd, err := statsd.New("localhost:8125")
	assert.Nil(t, err)
	upstream, err := mdbap.Connect(zap.L(), sd, options.Client().ApplyURI(upstreamURI()), false)
	assert.Nil(t, err)
	lookup := func(address string) *mdbap.Mongo { return upstream }
	d, err := NewDynamic("", zap.L())
	assert.Nil(t, err)

	port := freePort(t)
	address := fmt.Sprintf(":%d", port)
	p, err := NewProxy(zap.L(), sd, "test-cluster", "tcp4", address, false, lookup, d)
	assert.Nil(t, err)
	p.SetTelemetry(&Telemetry{Rec: rec, DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"})
	go func() { _ = p.Run() }()
	t.Cleanup(func() { p.Shutdown() })
	waitListening(t, port)
	return port
}

func TestTelemetryThroughProxy(t *testing.T) {
	rec := telemetry.New(zap.NewNop(), telemetry.Options{Enabled: true, Level: telemetry.LevelLatency, Window: time.Hour})
	port := startTelemetryProxy(t, rec)

	uri := fmt.Sprintf("mongodb://localhost:%d/test", port)

	// app one identifies itself with appName
	one, err := mongoConnect(uri, options.Client().SetAppName("app-alpha"))
	assert.Nil(t, err)
	defer func() { _ = one.Disconnect(ctx) }()
	col := one.Database("tel_a").Collection("things")
	_, _ = col.DeleteMany(ctx, bson.D{{}})
	for i := 0; i < 5; i++ {
		_, err = col.InsertOne(ctx, bson.D{{Key: "n", Value: i}})
		assert.Nil(t, err)
	}
	for i := 0; i < 3; i++ {
		_, err = col.UpdateOne(ctx, bson.D{{Key: "n", Value: i}}, bson.D{{Key: "$set", Value: bson.D{{Key: "x", Value: 1}}}})
		assert.Nil(t, err)
	}
	cur, err := col.Find(ctx, bson.D{}, options.Find().SetBatchSize(2))
	assert.Nil(t, err)
	var docs []bson.M
	assert.Nil(t, cur.All(ctx, &docs)) // find plus getMore calls
	assert.Len(t, docs, 5)
	_, err = col.DeleteMany(ctx, bson.D{{}})
	assert.Nil(t, err)
	// a failing request is counted as an error: duplicate _id
	_, err = col.InsertOne(ctx, bson.D{{Key: "_id", Value: 1}})
	assert.Nil(t, err)
	_, err = col.InsertOne(ctx, bson.D{{Key: "_id", Value: 1}})
	assert.NotNil(t, err)

	// app two sends no appName: it is recognised by its database name
	two, err := mongoConnect(uri)
	assert.Nil(t, err)
	defer func() { _ = two.Disconnect(ctx) }()
	_, err = two.Database("app_0042").Collection("c").InsertOne(ctx, bson.D{{Key: "a", Value: 1}})
	assert.Nil(t, err)
	_, err = two.Database("app_0042").Collection("c").DeleteMany(ctx, bson.D{{}})
	assert.Nil(t, err)

	settle(rec, "app-alpha", "app-0042")
	alpha, ok := appStatus(rec, "app-alpha")
	assert.True(t, ok, "app-alpha is recorded")
	assert.GreaterOrEqual(t, alpha.Ops["insert"], int64(7))
	assert.Equal(t, int64(3), alpha.Ops["update"])
	assert.GreaterOrEqual(t, alpha.Ops["find"], int64(1))
	assert.GreaterOrEqual(t, alpha.Ops["getMore"], int64(1), "a batch size of 2 over 5 documents needs getMore")
	assert.GreaterOrEqual(t, alpha.Ops["delete"], int64(1))
	assert.GreaterOrEqual(t, alpha.Ops["isMaster"], int64(1), "handshakes are counted, and answered locally")
	assert.Equal(t, int64(1), alpha.Errors, "the duplicate key insert")
	assert.Greater(t, alpha.Target["primary"], int64(0))
	assert.Greater(t, alpha.Target["local"], int64(0))
	assert.Greater(t, alpha.Conns, int64(0))

	by42, ok := appStatus(rec, "app-0042")
	assert.True(t, ok, "the database name pattern identified the second app")
	assert.Equal(t, int64(1), by42.Ops["insert"])
	assert.Equal(t, int64(1), by42.Ops["delete"])

	// Prometheus output carries the app label, class histograms and the error code
	var buf bytes.Buffer
	rec.WritePrometheus(&buf)
	out := buf.String()
	assert.Contains(t, out, `app="app-alpha",cmd="insert",target="primary",result="error"} 1`)
	assert.Contains(t, out, `atlasproxy_app_request_seconds_count{cluster="test-cluster",app="app-alpha",class="write"}`)
	assert.Contains(t, out, `atlasproxy_app_errors_total{cluster="test-cluster",app="app-alpha",code="11000"} 1`)

	// switching telemetry off stops the counting
	settle(rec, "app-alpha")
	before, _ := appStatus(rec, "app-alpha")
	rec.SetEnabled(false)
	_, err = col.InsertOne(ctx, bson.D{{Key: "n", Value: 99}})
	assert.Nil(t, err)
	settle(rec, "app-alpha")
	after, _ := appStatus(rec, "app-alpha")
	assert.Equal(t, before.Requests, after.Requests)
	rec.SetEnabled(true)
	_, err = col.DeleteMany(ctx, bson.D{{}})
	assert.Nil(t, err)
	settle(rec, "app-alpha")
	final, _ := appStatus(rec, "app-alpha")
	assert.Greater(t, final.Requests, after.Requests)
}

func TestWriteBatchesAndCursorsThroughProxy(t *testing.T) {
	rec := telemetry.New(zap.NewNop(), telemetry.Options{Enabled: true, Level: telemetry.LevelLatency, Window: time.Hour})
	port := startTelemetryProxy(t, rec)
	uri := fmt.Sprintf("mongodb://localhost:%d/test", port)

	c, err := mongoConnect(uri, options.Client().SetAppName("app-batch"))
	assert.Nil(t, err)
	defer func() { _ = c.Disconnect(ctx) }()
	col := c.Database("tel_batch").Collection("big")
	_, err = col.DeleteMany(ctx, bson.D{{}})
	assert.Nil(t, err)

	const n = 250
	var many []interface{}
	for i := 0; i < n; i++ {
		many = append(many, bson.D{{Key: "n", Value: i}, {Key: "pad", Value: "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}})
	}
	_, err = col.InsertMany(ctx, many)
	assert.Nil(t, err)
	_, err = col.UpdateMany(ctx, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "u", Value: 1}}}})
	assert.Nil(t, err)
	// a bulk write of mixed statements is one command per type, each with its own statement count
	_, err = col.BulkWrite(ctx, []mongo.WriteModel{
		mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "n", Value: 1}}).SetUpdate(bson.D{{Key: "$set", Value: bson.D{{Key: "b", Value: 1}}}}),
		mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "n", Value: 2}}).SetUpdate(bson.D{{Key: "$set", Value: bson.D{{Key: "b", Value: 1}}}}),
		mongo.NewDeleteOneModel().SetFilter(bson.D{{Key: "n", Value: 3}}),
	})
	assert.Nil(t, err)

	// 250 documents with a batch size of 100: one find and two getMore
	cur, err := col.Find(ctx, bson.D{}, options.Find().SetBatchSize(100))
	assert.Nil(t, err)
	var all []bson.M
	assert.Nil(t, cur.All(ctx, &all))
	assert.Len(t, all, n-1)

	settle(rec, "app-batch")
	st := rec.Status()["apps"].([]map[string]any)
	var docs, ops map[string]int64
	for _, a := range st {
		if a["app"] == "app-batch" {
			docs, _ = a["docs"].(map[string]int64)
			ops, _ = a["ops"].(map[string]int64)
		}
	}
	assert.Equal(t, int64(n), docs["insert"])
	assert.Equal(t, int64(1+2), docs["update"], "updateMany is one statement, the bulk write sent two")
	assert.Equal(t, int64(1+1), docs["delete"], "the initial DeleteMany and the bulk deleteOne")
	assert.Equal(t, int64(1), ops["find"])
	assert.Equal(t, int64(2), ops["getMore"])
}

func TestProxyWorksWithoutTelemetry(t *testing.T) {
	// A nil Telemetry must leave behaviour untouched (this is the default).
	sd, err := statsd.New("localhost:8125")
	assert.Nil(t, err)
	upstream, err := mdbap.Connect(zap.L(), sd, options.Client().ApplyURI(upstreamURI()), false)
	assert.Nil(t, err)
	lookup := func(string) *mdbap.Mongo { return upstream }
	d, _ := NewDynamic("", zap.L())
	port := freePort(t)
	p, err := NewProxy(zap.L(), sd, "", "tcp4", fmt.Sprintf(":%d", port), false, lookup, d)
	assert.Nil(t, err)
	go func() { _ = p.Run() }()
	defer p.Shutdown()
	waitListening(t, port)

	c, err := mongoConnect(fmt.Sprintf("mongodb://localhost:%d/test", port), options.Client().SetAppName("whatever"))
	assert.Nil(t, err)
	defer func() { _ = c.Disconnect(ctx) }()
	col := c.Database("tel_b").Collection("t")
	_, err = col.InsertOne(ctx, bson.D{{Key: "a", Value: 1}})
	assert.Nil(t, err)
	n, err := col.CountDocuments(ctx, bson.D{})
	assert.Nil(t, err)
	assert.Equal(t, int64(1), n)
	_, _ = col.DeleteMany(ctx, bson.D{{}})
}

func mongoConnect(uri string, opts ...*options.ClientOptions) (*mongo.Client, error) {
	// retryWrites=false: see setupClient in proxy_test.go
	all := append([]*options.ClientOptions{options.Client().ApplyURI(uri).SetRetryWrites(false)}, opts...)
	return mongo.Connect(ctx, all...)
}

// The accuracy check of the plan (6.5): the count of an app's operations equals what the app sent, exactly. A driver also
// sends traffic of its own (monitoring heartbeats, logins, ping, the clean-up of sessions); that is counted in the class
// handshake, apart, and is not part of "operations". Before this was separated, the proxy counted 1.6% to 5% more requests
// than a client had sent, depending on how long the connections lived.
func TestOperationsEqualWhatTheAppSent(t *testing.T) {
	rec := telemetry.New(zap.NewNop(), telemetry.Options{Enabled: true, Level: telemetry.LevelLatency, Window: time.Hour})
	port := startTelemetryProxy(t, rec)
	uri := fmt.Sprintf("mongodb://localhost:%d/test?retryWrites=false", port)

	// a short heartbeat, so that the driver's own traffic is certain to be in the count
	c, err := mongoConnect(uri, options.Client().SetAppName("app-acc").SetHeartbeatInterval(500*time.Millisecond).SetMaxPoolSize(4))
	assert.Nil(t, err)
	col := c.Database("tel_acc").Collection("things")
	_, _ = col.DeleteMany(ctx, bson.D{{}}) // 1 delete
	const n = 200
	sent := int64(1)
	for i := 0; i < n; i++ {
		_, err = col.InsertOne(ctx, bson.D{{Key: "n", Value: i}})
		assert.Nil(t, err)
		_, err = col.CountDocuments(ctx, bson.D{{Key: "n", Value: i}}) // an aggregate
		assert.Nil(t, err)
		_, err = col.UpdateOne(ctx, bson.D{{Key: "n", Value: i}}, bson.D{{Key: "$set", Value: bson.D{{Key: "x", Value: 1}}}})
		assert.Nil(t, err)
		sent += 3
	}
	time.Sleep(1500 * time.Millisecond) // a few heartbeats
	assert.Nil(t, c.Disconnect(ctx))    // sends endSessions

	settle(rec, "app-acc")
	var st map[string]any
	for _, a := range rec.Status()["apps"].([]map[string]any) {
		if a["app"] == "app-acc" {
			st = a
		}
	}
	if !assert.NotNil(t, st) {
		return
	}
	classes := st["classes"].(map[string]int64)
	assert.Equal(t, sent, st["operations"], "every operation of the app is counted once, and nothing else")
	assert.EqualValues(t, 2*n+1, classes["write"], "n inserts, n updates, one delete")
	assert.EqualValues(t, n, classes["read"], "n counts")
	assert.Greater(t, classes["handshake"], int64(0), "the driver's own traffic is counted, apart")
	assert.Greater(t, st["requests"].(int64), st["operations"].(int64), "requests also holds the driver's own traffic")
	assert.Equal(t, st["requests"].(int64), st["operations"].(int64)+classes["handshake"])

	var buf bytes.Buffer
	rec.WritePrometheus(&buf)
	assert.Contains(t, buf.String(), fmt.Sprintf(`atlasproxy_app_operations_total{cluster="test-cluster",app="app-acc"} %d`, sent))
}
