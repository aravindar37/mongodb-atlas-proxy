// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package server

// Tests of the proxy in front of a real three-node replica set (secondary reads, failover). They run only when
// MONGO_RS_URI is set: tests/replicaset/up.sh starts the set in Docker and tests/replicaset/test.sh runs them in a
// container on its network. The set has rs1 (priority 2), rs2 (priority 1) and rs3 (priority 0, tagged
// nodeType: ANALYTICS), see tests/replicaset/up.sh.

import (
	"fmt"
	"os"
	"regexp"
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
	"go.mongodb.org/mongo-driver/mongo/readpref"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
	"go.uber.org/zap"

	mdbap "github.com/aravindar37/mongodb-atlas-proxy/proxy/mongo"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/telemetry"
)

func rsURI(t *testing.T) string {
	t.Helper()
	uri := os.Getenv("MONGO_RS_URI")
	if uri == "" {
		t.Skip("MONGO_RS_URI is not set: see tests/replicaset")
	}
	return uri
}

// startReplicaProxy starts a proxy in front of the replica set. honor is the -honor-read-preference flag.
func startReplicaProxy(t *testing.T, honor bool, extraURI string) (int, *telemetry.Recorder) {
	t.Helper()
	uri := rsURI(t) + extraURI
	sd, err := statsd.New("localhost:8125")
	assert.Nil(t, err)
	up, err := mdbap.Connect(zap.NewNop(), sd, options.Client().ApplyURI(uri), true)
	assert.Nil(t, err)
	t.Cleanup(up.Close)
	d, err := NewDynamic("", zap.NewNop())
	assert.Nil(t, err)
	d.SetHonorReadPreference(honor)

	rec := newRec()
	port := freePort(t)
	p, err := NewProxy(zap.NewNop(), sd, "rs", "tcp4", fmt.Sprintf("127.0.0.1:%d", port), false, func(string) *mdbap.Mongo { return up }, d)
	assert.Nil(t, err)
	p.SetTelemetry(&Telemetry{Rec: rec, DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"})
	go func() { _ = p.Run() }()
	t.Cleanup(func() { p.Shutdown() })
	waitListening(t, port)
	return port, rec
}

// node is a direct connection to one member of the set.
type node struct {
	name string
	c    *mongo.Client
}

func rsNodes(t *testing.T) []node {
	t.Helper()
	var nodes []node
	for _, addr := range strings.Split(os.Getenv("MONGO_RS_ADMIN"), ",") {
		c, err := mongoConnect("mongodb://"+addr+"/?directConnection=true", options.Client().SetServerSelectionTimeout(10*time.Second))
		assert.Nil(t, err)
		t.Cleanup(func() { _ = c.Disconnect(ctx) })
		nodes = append(nodes, node{name: strings.Split(addr, ":")[0], c: c})
	}
	return nodes
}

func (n node) isPrimary(t *testing.T) bool {
	var h struct {
		Primary bool `bson:"isWritablePrimary"`
	}
	assert.Nil(t, n.c.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&h))
	return h.Primary
}

// counter reads how often a collection was used on the node (from the "top" command, which counts by collection; the
// opcounters would also count the members' own replication traffic). kind is queries, insert, update, ...
func (n node) counter(t *testing.T, ns, kind string) int64 {
	t.Helper()
	var res struct {
		Totals bson.M `bson:"totals"`
	}
	assert.Nil(t, n.c.Database("admin").RunCommand(ctx, bson.D{{Key: "top", Value: 1}}).Decode(&res))
	e, ok := res.Totals[ns].(bson.M)
	if !ok {
		return 0
	}
	k, ok := e[kind].(bson.M)
	if !ok {
		return 0
	}
	switch c := k["count"].(type) {
	case int32:
		return int64(c)
	case int64:
		return c
	}
	return 0
}

func counters(t *testing.T, nodes []node, ns, kind string) map[string]int64 {
	m := map[string]int64{}
	for _, n := range nodes {
		m[n.name] = n.counter(t, ns, kind)
	}
	return m
}

func delta(before, after map[string]int64) map[string]int64 {
	d := map[string]int64{}
	for k, v := range after {
		d[k] = v - before[k]
	}
	return d
}

// seed writes documents through the proxy and waits until every member has them.
func seed(t *testing.T, port int, dbName string, n int) {
	t.Helper()
	w := appClient2(t, port, "seeder", options.Client().SetWriteConcern(writeconcern.Majority()))
	col := w.Database(dbName).Collection("c")
	docs := make([]interface{}, n)
	for i := range docs {
		docs[i] = bson.D{{Key: "i", Value: i}}
	}
	_, err := col.InsertMany(ctx, docs)
	assert.Nil(t, err)
	for _, nd := range rsNodes(t) {
		deadline := time.Now().Add(20 * time.Second)
		for {
			cnt, _ := nd.c.Database(dbName).Collection("c").CountDocuments(ctx, bson.D{})
			if int(cnt) >= n {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s did not get the %d documents", nd.name, n)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	time.Sleep(500 * time.Millisecond) // let the last of the counts of the polls above land before anyone takes a reading
}

func appClient2(t *testing.T, port int, app string, opts ...*options.ClientOptions) *mongo.Client {
	t.Helper()
	o := []*options.ClientOptions{options.Client().SetAppName(app).SetServerSelectionTimeout(15 * time.Second)}
	c, err := mongoConnect(fmt.Sprintf("mongodb://127.0.0.1:%d/", port), append(o, opts...)...)
	assert.Nil(t, err)
	t.Cleanup(func() { _ = c.Disconnect(ctx) })
	return c
}

func uniqueDB(prefix string) string { return fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano()%1e9) }

func findN(t *testing.T, c *mongo.Client, dbName string, times int) {
	t.Helper()
	for i := 0; i < times; i++ {
		cur, err := c.Database(dbName).Collection("c").Find(ctx, bson.D{{Key: "i", Value: i % 10}})
		if assert.Nil(t, err) {
			var out []bson.M
			assert.Nil(t, cur.All(ctx, &out))
			assert.Len(t, out, 1)
		}
	}
}

func TestReplicaSecondaryReadsGoToSecondaries(t *testing.T) {
	port, rec := startReplicaProxy(t, true, "")
	db := uniqueDB("app_s")
	seed(t, port, db, 30)
	nodes := rsNodes(t)

	reader := appClient2(t, port, "reader", options.Client().SetReadPreference(readpref.Secondary()))
	before := counters(t, nodes, db+".c", "queries")
	findN(t, reader, db, 40)
	d := delta(before, counters(t, nodes, db+".c", "queries"))
	t.Logf("finds with readPreference secondary, queries per node: %v", d)
	assert.EqualValues(t, 0, d["rs1"], "the primary served none of them")
	assert.EqualValues(t, 40, d["rs2"]+d["rs3"], "the secondaries served all of them")

	// and the app's telemetry says where its requests went
	settle(rec, "reader")
	st, _ := appStatus(rec, "reader")
	assert.EqualValues(t, 40, st.Target["secondary"], "target of the app's requests: %v", st.Target)
	assert.EqualValues(t, 0, st.Target["primary"])

	// a write goes to the primary, whatever the app's read preference
	insBefore := counters(t, nodes, db+".w", "insert")
	_, err := reader.Database(db).Collection("w").InsertOne(ctx, bson.D{{Key: "x", Value: 1}})
	assert.Nil(t, err)
	di := delta(insBefore, counters(t, nodes, db+".w", "insert"))
	assert.EqualValues(t, 1, di["rs1"], "the insert ran on the primary: %v", di)
}

func TestReplicaWithoutHonoringTheReadGoesToThePrimary(t *testing.T) {
	port, _ := startReplicaProxy(t, false, "")
	db := uniqueDB("app_p")
	seed(t, port, db, 30)
	nodes := rsNodes(t)
	reader := appClient2(t, port, "reader", options.Client().SetReadPreference(readpref.Secondary()))
	before := counters(t, nodes, db+".c", "queries")
	findN(t, reader, db, 20)
	d := delta(before, counters(t, nodes, db+".c", "queries"))
	t.Logf("queries per node: %v", d)
	assert.EqualValues(t, 20, d["rs1"], "the default is unchanged: every request goes to the primary: %v", d)
	assert.EqualValues(t, 0, d["rs2"]+d["rs3"])
}

func TestReplicaTagsPickTheTaggedNode(t *testing.T) {
	port, _ := startReplicaProxy(t, true, "")
	db := uniqueDB("app_t")
	seed(t, port, db, 30)
	nodes := rsNodes(t)
	rp, err := readpref.New(readpref.SecondaryMode, readpref.WithTags("nodeType", "ANALYTICS"))
	assert.Nil(t, err)
	reader := appClient2(t, port, "analytics", options.Client().SetReadPreference(rp))
	before := counters(t, nodes, db+".c", "queries")
	findN(t, reader, db, 20)
	d := delta(before, counters(t, nodes, db+".c", "queries"))
	assert.EqualValues(t, 20, d["rs3"], "only the tagged node: %v", d)
	assert.EqualValues(t, 0, d["rs1"]+d["rs2"])
}

func TestReplicaPrimaryPreferredStaysOnThePrimary(t *testing.T) {
	port, _ := startReplicaProxy(t, true, "")
	db := uniqueDB("app_pp")
	seed(t, port, db, 30)
	nodes := rsNodes(t)
	reader := appClient2(t, port, "reader", options.Client().SetReadPreference(readpref.PrimaryPreferred()))
	before := counters(t, nodes, db+".c", "queries")
	findN(t, reader, db, 20)
	d := delta(before, counters(t, nodes, db+".c", "queries"))
	assert.EqualValues(t, 20, d["rs1"], "%v", d)
}

func TestReplicaACursorOnASecondaryEndsThere(t *testing.T) {
	port, _ := startReplicaProxy(t, true, "")
	db := uniqueDB("app_c")
	seed(t, port, db, 20)
	reader := appClient2(t, port, "reader", options.Client().SetReadPreference(readpref.Secondary()))
	var wg sync.WaitGroup
	var failed atomic.Int32
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cur, err := reader.Database(db).Collection("c").Find(ctx, bson.D{}, options.Find().SetBatchSize(1)) // a getMore for every document
			if err != nil {
				failed.Add(1)
				return
			}
			var out []bson.M
			if err := cur.All(ctx, &out); err != nil || len(out) != 20 {
				t.Logf("cursor: %d documents, error %v", len(out), err)
				failed.Add(1)
			}
		}()
	}
	wg.Wait()
	assert.EqualValues(t, 0, failed.Load(), "every cursor ran to its end: its getMores followed it to the node that opened it")
}

func TestReplicaAnInvalidReadPreferenceIsACommandError(t *testing.T) {
	port, _ := startReplicaProxy(t, true, "")
	c := appClient2(t, port, "bad")
	err := c.Database("app_x").RunCommand(ctx, bson.D{{Key: "find", Value: "c"}, {Key: "filter", Value: bson.D{}},
		{Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "sometimes"}}}}).Err()
	ce, ok := err.(mongo.CommandError)
	if assert.True(t, ok, "a command error, not a closed connection: %v", err) {
		assert.EqualValues(t, 2, ce.Code)
		assert.Equal(t, "BadValue", ce.Name)
	}
	assert.Nil(t, c.Database("admin").RunCommand(ctx, bson.D{{Key: "ping", Value: 1}}).Err(), "the client can go on")
}

func TestReplicaNoNodeMatchesTheReadPreference(t *testing.T) {
	port, _ := startReplicaProxy(t, true, "&serverSelectionTimeoutMS=2000")
	rp, err := readpref.New(readpref.SecondaryMode, readpref.WithTags("nodeType", "NOWHERE"))
	assert.Nil(t, err)
	c := appClient2(t, port, "lost", options.Client().SetReadPreference(rp))
	start := time.Now()
	err = c.Database("app_x").Collection("c").FindOne(ctx, bson.D{}).Err()
	ce, ok := err.(mongo.CommandError)
	if assert.True(t, ok, "a command error: %v", err) {
		assert.EqualValues(t, 133, ce.Code)
		assert.Equal(t, "FailedToSatisfyReadPreference", ce.Name)
	}
	assert.True(t, time.Since(start) < 10*time.Second, "answered in %v", time.Since(start))
	assert.Nil(t, c.Database("admin").RunCommand(ctx, bson.D{{Key: "ping", Value: 1}}, options.RunCmd().SetReadPreference(readpref.Primary())).Err())
}

// reconfigure sets the priority of members and waits for the set to take it.
func setPriorities(t *testing.T, nodes []node, prio map[int]int) {
	t.Helper()
	var primary node
	deadline := time.Now().Add(60 * time.Second)
	for primary.c == nil {
		for _, n := range nodes {
			if n.isPrimary(t) {
				primary = n
			}
		}
		if primary.c == nil {
			if time.Now().After(deadline) {
				t.Fatal("no primary to reconfigure")
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	var cfg struct {
		Config bson.M `bson:"config"`
	}
	assert.Nil(t, primary.c.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetGetConfig", Value: 1}}).Decode(&cfg))
	members := cfg.Config["members"].(bson.A)
	for i, p := range prio {
		members[i].(bson.M)["priority"] = p
	}
	cfg.Config["version"] = cfg.Config["version"].(int32) + 1
	assert.Nil(t, primary.c.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetReconfig", Value: cfg.Config}}).Err())
}

func waitForPrimary(t *testing.T, nodes []node, want string) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n.isPrimary(t) && (want == "" || n.name == want) {
				return
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("no primary %q", want)
}

func TestReplicaWithoutAPrimaryPrimaryPreferredReadsFromASecondary(t *testing.T) {
	port, _ := startReplicaProxy(t, true, "&serverSelectionTimeoutMS=5000")
	db := uniqueDB("app_f")
	seed(t, port, db, 30)
	nodes := rsNodes(t)

	// no member can become primary: the others get priority 0, and the primary steps down for 40 seconds
	setPriorities(t, nodes, map[int]int{1: 0})
	defer func() {
		waitForPrimary(t, nodes, "")
		setPriorities(t, nodes, map[int]int{1: 1})
		waitForPrimary(t, nodes, "")
	}()
	var primary node
	for _, n := range nodes {
		if n.isPrimary(t) {
			primary = n
		}
	}
	_ = primary.c.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetStepDown", Value: 40}, {Key: "force", Value: true}}).Err() // closes connections

	reader := appClient2(t, port, "reader", options.Client().SetReadPreference(readpref.PrimaryPreferred()))
	var last error
	deadline := time.Now().Add(30 * time.Second)
	ok := false
	for time.Now().Before(deadline) {
		var out []bson.M
		cur, err := reader.Database(db).Collection("c").Find(ctx, bson.D{{Key: "i", Value: 3}})
		if err == nil {
			err = cur.All(ctx, &out)
		}
		if err == nil && len(out) == 1 {
			ok = true
			break
		}
		last = err
		time.Sleep(500 * time.Millisecond)
	}
	assert.True(t, ok, "primaryPreferred is served by a secondary while there is no primary: %v", last)
}

func TestReplicaWritesSurviveAStepDown(t *testing.T) {
	port, _ := startReplicaProxy(t, true, "&serverSelectionTimeoutMS=20000")
	db := uniqueDB("app_d")
	nodes := rsNodes(t)
	waitForPrimary(t, nodes, "")
	w := appClient2(t, port, "writer", options.Client().SetWriteConcern(writeconcern.Majority()).SetRetryWrites(true))
	col := w.Database(db).Collection("c")

	var okN, failN atomic.Int32
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := col.InsertOne(ctx, bson.D{{Key: "g", Value: g}, {Key: "i", Value: i}}); err != nil {
					t.Logf("write failed: %v", err)
					failN.Add(1)
				} else {
					okN.Add(1)
				}
				time.Sleep(20 * time.Millisecond)
			}
		}(g)
	}
	time.Sleep(2 * time.Second)
	var primary node
	for _, n := range nodes {
		if n.isPrimary(t) {
			primary = n
		}
	}
	_ = primary.c.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetStepDown", Value: 20}, {Key: "secondaryCatchUpPeriodSecs", Value: 10}}).Err()
	time.Sleep(10 * time.Second)
	close(stop)
	wg.Wait()
	t.Logf("writes during a step-down: %d succeeded, %d failed", okN.Load(), failN.Load())
	assert.Greater(t, int(okN.Load()), 100)
	assert.EqualValues(t, 0, failN.Load(), "retryable writes absorb the step-down, as they do without the proxy")
	waitForPrimary(t, nodes, "")
}
