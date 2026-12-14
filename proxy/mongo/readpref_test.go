// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package mongo

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/readpref"
	"go.mongodb.org/mongo-driver/x/mongo/driver/wiremessage"
)

func decodeMsg_(t *testing.T, doc bson.D) Operation {
	t.Helper()
	b, err := bson.Marshal(doc)
	assert.Nil(t, err)
	op, err := Decode(NewOpMsg(b, nil).Wm)
	assert.Nil(t, err)
	return op
}

func rpDoc(mode string, extra ...bson.E) bson.D {
	return append(bson.D{{Key: "mode", Value: mode}}, extra...)
}

func find(extra ...bson.E) bson.D {
	return append(bson.D{{Key: "find", Value: "c"}, {Key: "filter", Value: bson.D{}}, {Key: "$db", Value: "app_1"}}, extra...)
}

func route(t *testing.T, doc bson.D) *readpref.ReadPref {
	t.Helper()
	rp, err := RouteReadPreference(decodeMsg_(t, doc))
	assert.Nil(t, err)
	return rp
}

func TestRouteSendsAReadToTheModeTheClientAsked(t *testing.T) {
	assert.Nil(t, route(t, find()), "no read preference: the primary")
	assert.Nil(t, route(t, find(bson.E{Key: "$readPreference", Value: rpDoc("primary")})))
	for mode, want := range map[string]readpref.Mode{"secondary": readpref.SecondaryMode, "secondaryPreferred": readpref.SecondaryPreferredMode,
		"primaryPreferred": readpref.PrimaryPreferredMode, "nearest": readpref.NearestMode} {
		rp := route(t, find(bson.E{Key: "$readPreference", Value: rpDoc(mode)}))
		if assert.NotNil(t, rp, mode) {
			assert.Equal(t, want, rp.Mode(), mode)
		}
	}
	// a plain mode costs no allocation of a new preference: the same object each time
	a := route(t, find(bson.E{Key: "$readPreference", Value: rpDoc("secondary")}))
	b := route(t, find(bson.E{Key: "$readPreference", Value: rpDoc("secondary")}))
	assert.True(t, a == b)
}

func TestRouteTagsAndStaleness(t *testing.T) {
	tags := bson.A{bson.D{{Key: "nodeType", Value: "ANALYTICS"}}, bson.D{}}
	doc := find(bson.E{Key: "$readPreference", Value: rpDoc("secondary", bson.E{Key: "tags", Value: tags}, bson.E{Key: "maxStalenessSeconds", Value: int32(120)})})
	rp := route(t, doc)
	if assert.NotNil(t, rp) {
		assert.Equal(t, readpref.SecondaryMode, rp.Mode())
		sets := rp.TagSets()
		if assert.Len(t, sets, 2) {
			assert.Equal(t, "nodeType", sets[0][0].Name)
			assert.Equal(t, "ANALYTICS", sets[0][0].Value)
			assert.Len(t, sets[1], 0)
		}
		d, ok := rp.MaxStaleness()
		assert.True(t, ok)
		assert.Equal(t, 120*time.Second, d)
	}
	assert.True(t, rp == route(t, doc), "the same preference is the same object, so the selector is cached once")

	// other numeric types of the staleness, and -1 as "no maximum"
	for _, v := range []interface{}{int64(90), 91.5} {
		rp := route(t, find(bson.E{Key: "$readPreference", Value: rpDoc("nearest", bson.E{Key: "maxStalenessSeconds", Value: v})}))
		_, ok := rp.MaxStaleness()
		assert.True(t, ok, "%v", v)
	}
	rp = route(t, find(bson.E{Key: "$readPreference", Value: rpDoc("secondary", bson.E{Key: "maxStalenessSeconds", Value: int32(-1)})}))
	_, ok := rp.MaxStaleness()
	assert.False(t, ok)
}

func TestRouteNeverMovesWhatMustStayOnThePrimary(t *testing.T) {
	sec := bson.E{Key: "$readPreference", Value: rpDoc("secondary")}
	cases := map[string]bson.D{
		"insert":                           {{Key: "insert", Value: "c"}, {Key: "$db", Value: "d"}, sec},
		"update":                           {{Key: "update", Value: "c"}, {Key: "$db", Value: "d"}, sec},
		"delete":                           {{Key: "delete", Value: "c"}, {Key: "$db", Value: "d"}, sec},
		"findAndModify":                    {{Key: "findAndModify", Value: "c"}, {Key: "$db", Value: "d"}, sec},
		"createIndexes":                    {{Key: "createIndexes", Value: "c"}, {Key: "$db", Value: "d"}, sec},
		"getMore":                          {{Key: "getMore", Value: int64(3)}, {Key: "collection", Value: "c"}, {Key: "$db", Value: "d"}, sec},
		"commit":                           {{Key: "commitTransaction", Value: 1}, {Key: "$db", Value: "admin"}, sec},
		"mapReduce":                        {{Key: "mapReduce", Value: "c"}, {Key: "$db", Value: "d"}, sec},
		"a read in a transaction":          find(bson.E{Key: "txnNumber", Value: int64(1)}, bson.E{Key: "autocommit", Value: false}, sec),
		"a read that starts a transaction": find(bson.E{Key: "autocommit", Value: false}, bson.E{Key: "startTransaction", Value: true}, sec),
		"linearizable":                     find(bson.E{Key: "readConcern", Value: bson.D{{Key: "level", Value: "linearizable"}}}, sec),
		"aggregate with $out": {{Key: "aggregate", Value: "c"}, {Key: "$db", Value: "d"}, sec,
			{Key: "pipeline", Value: bson.A{bson.D{{Key: "$match", Value: bson.D{}}}, bson.D{{Key: "$out", Value: "x"}}}}},
		"aggregate with $merge": {{Key: "aggregate", Value: "c"}, {Key: "$db", Value: "d"}, sec,
			{Key: "pipeline", Value: bson.A{bson.D{{Key: "$merge", Value: bson.D{{Key: "into", Value: "x"}}}}}}},
		"explain of an update":         {{Key: "explain", Value: bson.D{{Key: "update", Value: "c"}}}, {Key: "$db", Value: "d"}, sec},
		"a command that is not a read": {{Key: "somethingNew", Value: 1}, {Key: "$db", Value: "d"}, sec},
		"hello":                        {{Key: "hello", Value: 1}, {Key: "$db", Value: "admin"}, sec},
	}
	for name, doc := range cases {
		assert.Nil(t, route(t, doc), name)
	}
	// and the reads that may go
	reads := map[string]bson.D{
		"aggregate":             {{Key: "aggregate", Value: "c"}, {Key: "$db", Value: "d"}, sec, {Key: "pipeline", Value: bson.A{bson.D{{Key: "$match", Value: bson.D{}}}}}},
		"count":                 {{Key: "count", Value: "c"}, {Key: "$db", Value: "d"}, sec},
		"distinct":              {{Key: "distinct", Value: "c"}, {Key: "key", Value: "k"}, {Key: "$db", Value: "d"}, sec},
		"listCollections":       {{Key: "listCollections", Value: 1}, {Key: "$db", Value: "d"}, sec},
		"listIndexes":           {{Key: "listIndexes", Value: "c"}, {Key: "$db", Value: "d"}, sec},
		"explain of a find":     {{Key: "explain", Value: bson.D{{Key: "find", Value: "c"}}}, {Key: "$db", Value: "d"}, sec},
		"majority read concern": find(bson.E{Key: "readConcern", Value: bson.D{{Key: "level", Value: "majority"}}}, sec),
		"causal consistency":    find(bson.E{Key: "readConcern", Value: bson.D{{Key: "afterClusterTime", Value: bson.D{}}}}, sec),
	}
	for name, doc := range reads {
		assert.NotNil(t, route(t, doc), name)
	}
}

func TestRouteRefusesAnInvalidReadPreference(t *testing.T) {
	bad := map[string]bson.D{
		"unknown mode":   rpDoc("sometimes"),
		"no mode":        {{Key: "tags", Value: bson.A{}}},
		"staleness < 90": rpDoc("secondary", bson.E{Key: "maxStalenessSeconds", Value: int32(10)}),
		"staleness text": rpDoc("secondary", bson.E{Key: "maxStalenessSeconds", Value: "soon"}),
		"tags not array": rpDoc("secondary", bson.E{Key: "tags", Value: "x"}),
		"tag not string": rpDoc("secondary", bson.E{Key: "tags", Value: bson.A{bson.D{{Key: "a", Value: 1}}}}),
		"tag long":       rpDoc("secondary", bson.E{Key: "tags", Value: bson.A{bson.D{{Key: "a", Value: strings.Repeat("x", 1000)}}}}),
	}
	many := bson.A{}
	for i := 0; i < 40; i++ {
		many = append(many, bson.D{{Key: "a", Value: "b"}})
	}
	bad["too many tag sets"] = rpDoc("secondary", bson.E{Key: "tags", Value: many})
	for name, rpd := range bad {
		_, err := RouteReadPreference(decodeMsg_(t, find(bson.E{Key: "$readPreference", Value: rpd})))
		if assert.NotNil(t, err, name) {
			_, isRP := err.(*ReadPreferenceError)
			assert.True(t, isRP, name)
		}
	}
	// a mode in another case is read, as a mongos does
	assert.NotNil(t, route(t, find(bson.E{Key: "$readPreference", Value: rpDoc("Secondary")})))
}

func TestRouteTheNumberOfPreferencesThatIsKept(t *testing.T) {
	for i := 0; i < maxCachedReadPref+50; i++ {
		tags := bson.A{bson.D{{Key: "n", Value: fmt.Sprint(i)}}}
		rp := route(t, find(bson.E{Key: "$readPreference", Value: rpDoc("secondary", bson.E{Key: "tags", Value: tags})}))
		assert.NotNil(t, rp)
	}
	assert.LessOrEqual(t, int(readPrefCached.Load()), maxCachedReadPref+0, "a client cannot make the proxy keep an unbounded number of preferences")
}

func TestRouteOpQuery(t *testing.T) {
	mk := func(flags wiremessage.QueryFlag, ns string, q bson.D) Operation {
		b, err := bson.Marshal(q)
		assert.Nil(t, err)
		op := &opQuery{flags: flags, fullCollectionName: ns, numberToReturn: -1, query: b}
		dec, err := Decode(op.Encode(0))
		assert.Nil(t, err)
		return dec
	}
	// {$query: {find...}, $readPreference: ...} on d.$cmd
	op := mk(0, "d.$cmd", bson.D{{Key: "$query", Value: bson.D{{Key: "find", Value: "c"}}}, {Key: "$readPreference", Value: rpDoc("secondary")}})
	rp, err := RouteReadPreference(op)
	assert.Nil(t, err)
	if assert.NotNil(t, rp) {
		assert.Equal(t, readpref.SecondaryMode, rp.Mode())
	}
	// the slaveOk flag alone is secondaryPreferred
	rp, _ = RouteReadPreference(mk(wiremessage.SecondaryOK, "d.$cmd", bson.D{{Key: "count", Value: "c"}}))
	if assert.NotNil(t, rp) {
		assert.Equal(t, readpref.SecondaryPreferredMode, rp.Mode())
	}
	// a legacy find on a collection
	rp, _ = RouteReadPreference(mk(wiremessage.SecondaryOK, "d.c", bson.D{{Key: "x", Value: 1}}))
	assert.NotNil(t, rp)
	// no flag, no preference: the primary; and a write is never moved
	rp, _ = RouteReadPreference(mk(0, "d.$cmd", bson.D{{Key: "count", Value: "c"}}))
	assert.Nil(t, rp)
	rp, _ = RouteReadPreference(mk(wiremessage.SecondaryOK, "d.$cmd", bson.D{{Key: "insert", Value: "c"}}))
	assert.Nil(t, rp)
}

func TestTheDatabaseIsPartOfTheCursorKey(t *testing.T) {
	cc := newCursorCache()
	a, b := &mockServer{1}, &mockServer{2}
	cc.add(7, "app_1", "orders", a)
	cc.add(7, "app_2", "orders", b) // the same cursor id and collection name in another database (or on another server)
	s, ok := cc.peek(7, "app_1", "orders")
	assert.True(t, ok)
	assert.Equal(t, a, s)
	s, ok = cc.peek(7, "app_2", "orders")
	assert.True(t, ok)
	assert.Equal(t, b, s)
	_, ok = cc.peek(7, "app_3", "orders")
	assert.False(t, ok)
	cc.remove(7, "app_1", "orders")
	_, ok = cc.peek(7, "app_1", "orders")
	assert.False(t, ok)
	_, ok = cc.peek(7, "app_2", "orders")
	assert.True(t, ok)
}

func TestDatabaseOf(t *testing.T) {
	assert.Equal(t, "app_1", databaseOf(decodeMsg_(t, find())))
	assert.Equal(t, "", databaseOf(decodeMsg_(t, bson.D{{Key: "find", Value: "c"}})))
}

func benchRoute(b *testing.B, doc bson.D) {
	raw, err := bson.Marshal(doc)
	if err != nil {
		b.Fatal(err)
	}
	op, err := Decode(NewOpMsg(raw, nil).Wm)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := RouteReadPreference(op); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRouteNoReadPreference(b *testing.B) { benchRoute(b, find()) }
func BenchmarkRouteSecondary(b *testing.B) {
	benchRoute(b, find(bson.E{Key: "$readPreference", Value: rpDoc("secondary")}))
}
func BenchmarkRouteSecondaryWithTags(b *testing.B) {
	benchRoute(b, find(bson.E{Key: "$readPreference", Value: rpDoc("secondary", bson.E{Key: "tags", Value: bson.A{bson.D{{Key: "nodeType", Value: "ANALYTICS"}}}})}))
}
func BenchmarkRouteInsert(b *testing.B) {
	benchRoute(b, bson.D{{Key: "insert", Value: "c"}, {Key: "$db", Value: "d"}})
}
