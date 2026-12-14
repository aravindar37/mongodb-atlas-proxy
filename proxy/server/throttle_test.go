// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package server

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
	"go.uber.org/zap"

	mdbap "github.com/aravindar37/mongodb-atlas-proxy/proxy/mongo"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/telemetry"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/throttle"
)

func fp(v float64) *float64 { return &v }
func ip(v int) *int         { return &v }
func dp(v time.Duration) *throttle.Duration {
	d := throttle.Duration(v)
	return &d
}

// startThrottled starts a proxy with the limiter in front of the test MongoDB (or of another upstream) and returns the port
// and the manager, so that a test can change the limits while it runs.
func startThrottled(t *testing.T, rec *telemetry.Recorder, cfg throttle.Config, upstream ...string) (int, *throttle.Manager) {
	t.Helper()
	sd, err := statsd.New("localhost:8125")
	assert.Nil(t, err)
	uri := upstreamURI()
	if len(upstream) > 0 {
		uri = upstream[0]
	}
	// wait until the upstream is discovered: before that the proxy answers a handshake as a shard router, and after it as
	// what the upstream is, which makes a client drop the server (see NOTICE)
	up, err := mdbap.Connect(zap.NewNop(), sd, options.Client().ApplyURI(uri), true)
	assert.Nil(t, err)
	lookup := func(address string) *mdbap.Mongo { return up }
	d, err := NewDynamic("", zap.NewNop())
	assert.Nil(t, err)
	mgr := throttle.NewManager()
	assert.Nil(t, mgr.SetConfig(cfg))
	rec.SetStatusExtra("throttle", func() interface{} { return mgr.Status() })

	port := freePort(t)
	p, err := NewProxy(zap.NewNop(), sd, "test-cluster", "tcp4", fmt.Sprintf("127.0.0.1:%d", port), false, lookup, d)
	assert.Nil(t, err)
	p.SetTelemetry(&Telemetry{Rec: rec, DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"})
	p.SetThrottle(mgr)
	go func() { _ = p.Run() }()
	t.Cleanup(func() { p.Shutdown() })
	waitListening(t, port)
	return port, mgr
}

func appClient(t *testing.T, port int, app string, opts ...*options.ClientOptions) *mongo.Client {
	t.Helper()
	o := []*options.ClientOptions{options.Client().SetAppName(app).SetServerSelectionTimeout(10 * time.Second)}
	c, err := mongoConnect(fmt.Sprintf("mongodb://127.0.0.1:%d/test", port), append(o, opts...)...)
	assert.Nil(t, err)
	t.Cleanup(func() { _ = c.Disconnect(ctx) })
	return c
}

// throttleCounts returns what the limiter decided for an app, by outcome.
func throttleCounts(rec *telemetry.Recorder, app string) map[string]int64 {
	for _, a := range rec.Status()["apps"].([]map[string]any) {
		if a["app"] == app {
			m, _ := a["throttle"].(map[string]int64)
			return m
		}
	}
	return map[string]int64{}
}

func isOverload(err error) bool {
	ce, ok := err.(mongo.CommandError)
	return ok && ce.Code == 463
}

// hammer sends commands from several goroutines as fast as it can for d and returns the results.
func hammer(t *testing.T, c *mongo.Client, db string, workers int, d time.Duration) (ok, overload, other int64) {
	t.Helper()
	col := c.Database(db).Collection("hammer")
	var wg sync.WaitGroup
	end := time.Now().Add(d)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(end) {
				err := col.FindOne(ctx, bson.D{{Key: "x", Value: 1}}).Err()
				switch {
				case err == nil || err == mongo.ErrNoDocuments:
					atomic.AddInt64(&ok, 1)
				case isOverload(err):
					atomic.AddInt64(&overload, 1)
				default:
					atomic.AddInt64(&other, 1)
				}
			}
		}()
	}
	wg.Wait()
	return
}

func TestRefusalIsTheAtlasOverloadErrorAndTheConnectionStaysOpen(t *testing.T) {
	rec := newRec()
	port, _ := startThrottled(t, rec, throttle.Config{Enabled: true, Enforce: true, Default: throttle.Rule{OpsPerSec: fp(2), Burst: ip(2), Mode: throttle.ModeReject}})
	c := appClient(t, port, "app-t1")
	col := c.Database("app_0901").Collection("c")

	var got mongo.CommandError
	refused := 0
	for n := 0; n < 20; n++ {
		if err := col.FindOne(ctx, bson.D{}).Err(); err != nil && err != mongo.ErrNoDocuments {
			ce, ok := err.(mongo.CommandError)
			if assert.True(t, ok, "a command error, not a network error: %v", err) {
				got = ce
				refused++
			}
		}
	}
	assert.Greater(t, refused, 0)
	assert.EqualValues(t, 463, got.Code)
	assert.Equal(t, "IngressOperationRateLimitExceeded", got.Name)
	assert.True(t, got.HasErrorLabel("SystemOverloadedError"), "labels %v", got.Labels)
	assert.False(t, got.HasErrorLabel("RetryableError"), "a driver would retry a refusal: see DefaultRejectLabels")
	assert.False(t, got.HasErrorLabel("NoWritesPerformed"), "see DefaultRejectLabels")
	assert.True(t, strings.HasPrefix(got.Message, "Request rejected: ingress operation rate limit exceeded"), got.Message)
	assert.Contains(t, got.Message, "app app-t1 over 2 ops/s")

	// this driver does not know the overload labels, so nothing retried behind the app's back: what it saw is what was counted
	settle(rec, "app-t1")
	assert.EqualValues(t, refused, throttleCounts(rec, "app-t1")["rejected"])

	// the connection was not closed: after a pause the next request goes through on the same client
	time.Sleep(1200 * time.Millisecond)
	err := col.FindOne(ctx, bson.D{}).Err()
	assert.True(t, err == nil || err == mongo.ErrNoDocuments, "%v", err)
	// and the proxy kept one connection for it all (a closed connection would have been counted by a reconnect)
	st, _ := appStatus(rec, "app-t1")
	assert.LessOrEqual(t, st.Conns, int64(3))
}

func TestAdmittedRateThroughTheProxy(t *testing.T) {
	for _, mode := range []string{throttle.ModeReject, throttle.ModeDelay} {
		rec := newRec()
		port, _ := startThrottled(t, rec, throttle.Config{Enabled: true, Enforce: true,
			Default: throttle.Rule{OpsPerSec: fp(100), Burst: ip(50), Mode: mode, MaxDelay: dp(500 * time.Millisecond)}})
		c := appClient(t, port, "app-t2", options.Client().SetMaxPoolSize(32))
		start := time.Now()
		ok, overload, other := hammer(t, c, "app_0902", 16, 4*time.Second)
		elapsed := time.Since(start).Seconds()
		want := 50 + 100*elapsed // the burst, then the rate
		assert.EqualValues(t, 0, other, "mode %s", mode)
		assert.InDelta(t, want, float64(ok), want*0.10, "mode %s: %d admitted in %.1f s, %d refused", mode, ok, elapsed, overload)
		if mode == throttle.ModeDelay {
			assert.EqualValues(t, 0, overload, "16 waiting clients wait at most 160 ms, inside max_delay")
			settle(rec, "app-t2")
			assert.Greater(t, throttleCounts(rec, "app-t2")["delayed"], int64(100))
		} else {
			assert.Greater(t, overload, int64(1000), "an unthrottled client would have sent far more")
		}
	}
}

func TestObserveModeChangesNoOutcome(t *testing.T) {
	rec := newRec()
	port, _ := startThrottled(t, rec, throttle.Config{Enabled: true, Enforce: false, Default: throttle.Rule{OpsPerSec: fp(5), Burst: ip(5), Mode: throttle.ModeReject}})
	c := appClient(t, port, "app-t3", options.Client().SetMaxPoolSize(16))
	ok, overload, other := hammer(t, c, "app_0903", 8, 2*time.Second)
	assert.EqualValues(t, 0, overload, "nothing is refused")
	assert.EqualValues(t, 0, other)
	assert.Greater(t, ok, int64(500))
	settle(rec, "app-t3")
	n := throttleCounts(rec, "app-t3")
	assert.Greater(t, n["would_reject"], int64(400), "but it reports what would have been refused: %v", n)
	assert.EqualValues(t, 0, n["rejected"])
	assert.EqualValues(t, 0, n["delayed"])
}

func TestLimitsAreForEachApp(t *testing.T) {
	rec := newRec()
	port, _ := startThrottled(t, rec, throttle.Config{Enabled: true, Enforce: true,
		Default: throttle.Rule{OpsPerSec: fp(1000), Burst: ip(1000), Mode: throttle.ModeReject},
		Apps:    map[string]throttle.Rule{"app-noisy": {OpsPerSec: fp(20), Burst: ip(20)}}})
	noisy := appClient(t, port, "app-noisy", options.Client().SetMaxPoolSize(16))
	quiet := appClient(t, port, "app-quiet")
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _, _, _ = hammer(t, noisy, "app_0904", 12, 3*time.Second) }()
	time.Sleep(300 * time.Millisecond)
	var lat []time.Duration
	col := quiet.Database("app_0905").Collection("c")
	for n := 0; n < 300; n++ {
		t0 := time.Now()
		err := col.FindOne(ctx, bson.D{}).Err()
		assert.True(t, err == nil || err == mongo.ErrNoDocuments, "the quiet app is not affected: %v", err)
		lat = append(lat, time.Since(t0))
	}
	wg.Wait()
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	t.Logf("quiet app while its neighbour was refused: p50 %v p99 %v", lat[len(lat)/2], lat[len(lat)*99/100])
	assert.Less(t, int64(lat[len(lat)*99/100]), int64(250*time.Millisecond))
	settle(rec, "app-noisy", "app-quiet")
	assert.Greater(t, throttleCounts(rec, "app-noisy")["rejected"], int64(100))
	assert.EqualValues(t, 0, throttleCounts(rec, "app-quiet")["rejected"])
}

func TestAppsThatNameNobodyShareTheUnknownLimit(t *testing.T) {
	rec := newRec()
	port, _ := startThrottled(t, rec, throttle.Config{Enabled: true, Enforce: true,
		Default: throttle.Rule{Mode: throttle.ModeReject}, // named apps: no limit
		Unknown: &throttle.Rule{OpsPerSec: fp(2), Burst: ip(2)}})
	anon, err := mongoConnect(fmt.Sprintf("mongodb://127.0.0.1:%d/test", port)) // no appName, and a database that matches no pattern
	assert.Nil(t, err)
	defer func() { _ = anon.Disconnect(ctx) }()
	_, overload, _ := hammer(t, anon, "plain", 2, time.Second)
	assert.Greater(t, overload, int64(50), "the anonymous client is limited by the _unknown rule")
	named := appClient(t, port, "app-named")
	_, overload, other := hammer(t, named, "app_0906", 2, time.Second)
	assert.EqualValues(t, 0, overload+other, "a named app is not")
}

func TestTheHandshakeIsNeverLimited(t *testing.T) {
	rec := newRec()
	port, _ := startThrottled(t, rec, throttle.Config{Enabled: true, Enforce: true, Default: throttle.Rule{OpsPerSec: fp(1), Burst: ip(1), Mode: throttle.ModeReject}})
	for n := 0; n < 15; n++ { // every client does a handshake and pings
		c, err := mongoConnect(fmt.Sprintf("mongodb://127.0.0.1:%d/test?appName=app-hs", port))
		assert.Nil(t, err)
		assert.Nil(t, c.Ping(ctx, nil), "connection %d", n)
		_ = c.Disconnect(ctx)
	}
	settle(rec, "app-hs")
	assert.EqualValues(t, 0, throttleCounts(rec, "app-hs")["rejected"])
}

func TestInflightLimitProtectsThePool(t *testing.T) {
	slow := func(c *mongo.Client, db string) error {
		return c.Database(db).Collection("slow").FindOne(ctx, bson.D{{Key: "$where", Value: "sleep(300) || true"}}).Err()
	}
	setup := func(t *testing.T, cfg throttle.Config) (*telemetry.Recorder, *mongo.Client) {
		rec := newRec()
		port, _ := startThrottled(t, rec, cfg)
		c := appClient(t, port, "app-t6", options.Client().SetMaxPoolSize(16))
		_, err := c.Database("app_0907").Collection("slow").UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}, options.Update().SetUpsert(true))
		assert.Nil(t, err)
		return rec, c
	}
	run := func(c *mongo.Client, n int) (ok, refused int) {
		var wg sync.WaitGroup
		var mu sync.Mutex
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				err := slow(c, "app_0907")
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err == nil || err == mongo.ErrNoDocuments:
					ok++
				case isOverload(err):
					refused++
				default:
					t.Errorf("unexpected error: %v", err)
				}
			}()
		}
		wg.Wait()
		return
	}

	// mode reject: at most 2 run at once, the others are refused at once
	_, c := setup(t, throttle.Config{Enabled: true, Enforce: true, Default: throttle.Rule{MaxInflight: ip(2), Mode: throttle.ModeReject}})
	ok, refused := run(c, 6)
	assert.Equal(t, 6, ok+refused)
	assert.GreaterOrEqual(t, refused, 2, "ok %d refused %d", ok, refused)
	assert.GreaterOrEqual(t, ok, 2)
	ok, refused = run(c, 2) // the slots were given back
	assert.Equal(t, 2, ok, "refused %d", refused)

	// mode delay: they wait for a slot and all get through
	rec, c := setup(t, throttle.Config{Enabled: true, Enforce: true, Default: throttle.Rule{MaxInflight: ip(2), Mode: throttle.ModeDelay, MaxDelay: dp(5 * time.Second)}})
	start := time.Now()
	ok, refused = run(c, 6)
	assert.Equal(t, 6, ok, "refused %d", refused)
	assert.GreaterOrEqual(t, time.Since(start).Milliseconds(), int64(800), "6 operations of 300 ms, 2 at a time")
	settle(rec, "app-t6")
	assert.Greater(t, throttleCounts(rec, "app-t6")["delayed"], int64(0))
}

func TestUnacknowledgedWritesAreDelayedNeverRefused(t *testing.T) {
	rec := newRec()
	port, _ := startThrottled(t, rec, throttle.Config{Enabled: true, Enforce: true,
		Default: throttle.Rule{OpsPerSec: fp(50), Burst: ip(2), Mode: throttle.ModeReject, MaxDelay: dp(40 * time.Millisecond)},
		Apps:    map[string]throttle.Rule{"app-checker": {Enabled: new(bool)}}})
	w0 := appClient(t, port, "app-t7", options.Client().SetWriteConcern(writeconcern.Unacknowledged()))
	checker := appClient(t, port, "app-checker")
	col := w0.Database("app_0908").Collection("w0")
	_, _ = checker.Database("app_0908").Collection("w0").DeleteMany(ctx, bson.D{})
	const n = 60
	for i := 0; i < n; i++ {
		_, err := col.InsertOne(ctx, bson.D{{Key: "i", Value: i}})
		// the driver's own sentinel for "sent, no answer expected"; a refusal could not be reported, so there must be none
		assert.True(t, err == nil || err == mongo.ErrUnacknowledgedWrite, "an unacknowledged write has no reply that could carry an error: %v", err)
	}
	assert.Eventually(t, func() bool {
		c, _ := checker.Database("app_0908").Collection("w0").CountDocuments(ctx, bson.D{})
		return c == n
	}, 10*time.Second, 50*time.Millisecond, "every one of them was written")
	settle(rec, "app-t7")
	cnt := throttleCounts(rec, "app-t7")
	assert.EqualValues(t, 0, cnt["rejected"])
	assert.Greater(t, cnt["delayed"]+cnt["overrun"], int64(20), "they were slowed down: %v", cnt)
	_, _ = checker.Database("app_0908").Collection("w0").DeleteMany(ctx, bson.D{})
}

func TestLimitsCanChangeWhileItRuns(t *testing.T) {
	rec := newRec()
	port, mgr := startThrottled(t, rec, throttle.Config{Enabled: true, Enforce: true, Default: throttle.Rule{OpsPerSec: fp(100000), Mode: throttle.ModeReject}})
	c := appClient(t, port, "app-t8", options.Client().SetMaxPoolSize(8))
	_, overload, _ := hammer(t, c, "app_0909", 4, 500*time.Millisecond)
	assert.EqualValues(t, 0, overload)
	assert.Nil(t, mgr.SetConfig(throttle.Config{Enabled: true, Enforce: true, Default: throttle.Rule{OpsPerSec: fp(5), Burst: ip(5), Mode: throttle.ModeReject}}))
	_, overload, _ = hammer(t, c, "app_0909", 4, 500*time.Millisecond)
	assert.Greater(t, overload, int64(100), "the tighter limit applies at once")
	assert.Nil(t, mgr.SetConfig(throttle.Config{Enabled: true, Enforce: false, Default: throttle.Rule{OpsPerSec: fp(5), Burst: ip(5), Mode: throttle.ModeReject}}))
	_, overload, _ = hammer(t, c, "app_0909", 4, 500*time.Millisecond)
	assert.EqualValues(t, 0, overload, "observe mode lets everything through again")
	assert.Nil(t, mgr.SetConfig(throttle.Config{Enabled: false}))
	_, overload, _ = hammer(t, c, "app_0909", 4, 300*time.Millisecond)
	assert.EqualValues(t, 0, overload)
	st := rec.Status()["throttle"].(map[string]interface{})
	assert.Equal(t, false, st["enabled"])
}

func TestThrottlingWorksWithTelemetryOff(t *testing.T) {
	// the limiter names the apps itself: it does not need the request statistics to be on
	rec := telemetry.New(zap.NewNop(), telemetry.Options{Enabled: false, Level: telemetry.LevelCounts, Window: time.Hour})
	port, _ := startThrottled(t, rec, throttle.Config{Enabled: true, Enforce: true,
		Default: throttle.Rule{OpsPerSec: fp(100000), Mode: throttle.ModeReject}, Apps: map[string]throttle.Rule{"app-t9": {OpsPerSec: fp(5), Burst: ip(5)}}})
	c := appClient(t, port, "app-t9")
	_, overload, _ := hammer(t, c, "app_0910", 4, 500*time.Millisecond)
	assert.Greater(t, overload, int64(100))
	assert.Greater(t, throttleCounts(rec, "app-t9")["rejected"], int64(100))
	other := appClient(t, port, "app-other")
	_, overload, _ = hammer(t, other, "app_0911", 4, 300*time.Millisecond)
	assert.EqualValues(t, 0, overload)
}

func TestATransactionThatStartedIsNotStranded(t *testing.T) {
	rsURI := "mongodb://localhost:27117/?replicaSet=rs0"
	if v := os.Getenv("MDBAP_TEST_RS_URI"); v != "" {
		rsURI = v
	}
	probe, err := mongo.Connect(ctx, options.Client().ApplyURI(rsURI).SetServerSelectionTimeout(1500*time.Millisecond))
	if err == nil {
		err = probe.Ping(ctx, nil)
		_ = probe.Disconnect(ctx)
	}
	if err != nil {
		t.Skipf("no replica set at %s (set MDBAP_TEST_RS_URI): %v", rsURI, err)
	}
	rec := newRec()
	port, _ := startThrottled(t, rec, throttle.Config{Enabled: true, Enforce: true, Default: throttle.Rule{OpsPerSec: fp(3), Burst: ip(3), Mode: throttle.ModeReject}}, rsURI)
	c := appClient(t, port, "app-txn")
	col := c.Database("app_0912").Collection("txn")
	_, err = col.InsertOne(ctx, bson.D{{Key: "warm", Value: 1}}) // the collection must exist before a transaction uses it
	if err != nil && !isOverload(err) {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second) // let the bucket fill
	sess, err := c.StartSession()
	assert.Nil(t, err)
	defer sess.EndSession(ctx)
	_, err = sess.WithTransaction(ctx, func(sc mongo.SessionContext) (interface{}, error) {
		for i := 0; i < 25; i++ { // far more statements than the limit allows in a second
			if _, err := col.InsertOne(sc, bson.D{{Key: "i", Value: i}}); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}, options.Transaction())
	assert.Nil(t, err, "a transaction that started is never cut off by the limiter")
	settle(rec, "app-txn")
	cnt := throttleCounts(rec, "app-txn")
	assert.GreaterOrEqual(t, cnt["exempt"], int64(24), "its statements were counted as exempt: %v", cnt)
	_, _ = col.DeleteMany(ctx, bson.D{})
}

// A refused write must never look like a success to a driver. The MongoDB Go driver 1.14 turns an error with the label
// NoWritesPerformed into "no error" (see throttle.DefaultRejectLabels), which silently loses the write.
func TestARefusedWriteIsNeverReportedAsSuccess(t *testing.T) {
	rec := newRec()
	port, _ := startThrottled(t, rec, throttle.Config{Enabled: true, Enforce: true, Default: throttle.Rule{OpsPerSec: fp(2), Burst: ip(2), Mode: throttle.ModeReject},
		Apps: map[string]throttle.Rule{"app-count": {Enabled: new(bool)}}})
	c := appClient(t, port, "app-lossy")
	counter := appClient(t, port, "app-count")
	col := c.Database("app_0914").Collection("lossy")
	_, _ = counter.Database("app_0914").Collection("lossy").DeleteMany(ctx, bson.D{})
	acknowledged, refused := 0, 0
	for n := 0; n < 20; n++ {
		_, err := col.InsertOne(ctx, bson.D{{Key: "n", Value: n}})
		switch {
		case err == nil:
			acknowledged++
		case isOverload(err):
			refused++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	stored, err := counter.Database("app_0914").Collection("lossy").CountDocuments(ctx, bson.D{})
	assert.Nil(t, err)
	assert.EqualValues(t, acknowledged, stored, "every insert that the driver reported as done is in the database")
	assert.Greater(t, refused, 10)
	_, _ = counter.Database("app_0914").Collection("lossy").DeleteMany(ctx, bson.D{})
}
