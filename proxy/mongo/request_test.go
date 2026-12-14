// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package mongo

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
)

func msgInfo(t *testing.T, doc bson.D) RequestInfo {
	t.Helper()
	b, err := bson.Marshal(doc)
	assert.Nil(t, err)
	m := NewOpMsg(b, nil)
	// go through the real decoder, as the proxy does
	op, err := Decode(m.Wm)
	assert.Nil(t, err)
	return Classify(op)
}

func TestClassifyOpMsg(t *testing.T) {
	tests := []struct {
		name    string
		doc     bson.D
		command string
		class   Class
		db      string
		coll    string
	}{
		{"find", bson.D{{Key: "find", Value: "users"}, {Key: "filter", Value: bson.D{}}, {Key: "$db", Value: "app_0007"}}, "find", ClassRead, "app_0007", "users"},
		{"insert", bson.D{{Key: "insert", Value: "orders"}, {Key: "$db", Value: "app_0007"}}, "insert", ClassWrite, "app_0007", "orders"},
		{"update", bson.D{{Key: "update", Value: "orders"}, {Key: "$db", Value: "x"}}, "update", ClassWrite, "x", "orders"},
		{"delete", bson.D{{Key: "delete", Value: "orders"}, {Key: "$db", Value: "x"}}, "delete", ClassWrite, "x", "orders"},
		{"findAndModify", bson.D{{Key: "findAndModify", Value: "c"}, {Key: "$db", Value: "x"}}, "findAndModify", ClassWrite, "x", "c"},
		{"getMore", bson.D{{Key: "getMore", Value: int64(5)}, {Key: "collection", Value: "users"}, {Key: "$db", Value: "x"}}, "getMore", ClassRead, "x", ""},
		{"commit", bson.D{{Key: "commitTransaction", Value: 1}, {Key: "$db", Value: "admin"}}, "commitTransaction", ClassTxn, "admin", ""},
		{"ping", bson.D{{Key: "ping", Value: 1}, {Key: "$db", Value: "admin"}}, "ping", ClassHandshake, "admin", ""},
		{"endSessions", bson.D{{Key: "endSessions", Value: bson.A{}}, {Key: "$db", Value: "admin"}}, "endSessions", ClassHandshake, "admin", ""},
		{"unknown command", bson.D{{Key: "somethingNew", Value: 1}, {Key: "$db", Value: "x"}}, "somethingNew", ClassOther, "x", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			info := msgInfo(t, tc.doc)
			assert.Equal(t, tc.command, info.Command)
			assert.Equal(t, tc.class, info.Class)
			assert.Equal(t, tc.db, info.DB)
			assert.Equal(t, tc.coll, info.Collection)
		})
	}
}

func TestClassifyAggregate(t *testing.T) {
	read := msgInfo(t, bson.D{{Key: "aggregate", Value: "c"}, {Key: "$db", Value: "x"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$match", Value: bson.D{}}}, bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: 1}}}}}}})
	assert.Equal(t, ClassRead, read.Class)

	out := msgInfo(t, bson.D{{Key: "aggregate", Value: "c"}, {Key: "$db", Value: "x"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$match", Value: bson.D{}}}, bson.D{{Key: "$out", Value: "other"}}}}})
	assert.Equal(t, ClassWrite, out.Class)

	merge := msgInfo(t, bson.D{{Key: "aggregate", Value: "c"}, {Key: "$db", Value: "x"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$merge", Value: bson.D{{Key: "into", Value: "o"}}}}}}})
	assert.Equal(t, ClassWrite, merge.Class)

	empty := msgInfo(t, bson.D{{Key: "aggregate", Value: "c"}, {Key: "$db", Value: "x"}, {Key: "pipeline", Value: bson.A{}}})
	assert.Equal(t, ClassRead, empty.Class)
}

func TestClassifyHandshakeAppName(t *testing.T) {
	// OP_MSG hello and isMaster carry client.application.name
	info := msgInfo(t, bson.D{{Key: "hello", Value: 1}, {Key: "$db", Value: "admin"},
		{Key: "client", Value: bson.D{{Key: "application", Value: bson.D{{Key: "name", Value: "app-0042"}}}}}})
	assert.Equal(t, "hello", info.Command)
	assert.Equal(t, ClassHandshake, info.Class)
	assert.Equal(t, "app-0042", info.AppName)

	// the legacy OP_QUERY handshake that most drivers still send first
	q, err := bson.Marshal(bson.D{{Key: "isMaster", Value: 1},
		{Key: "client", Value: bson.D{{Key: "application", Value: bson.D{{Key: "name", Value: "app-0043"}}}}}})
	assert.Nil(t, err)
	op := &opQuery{fullCollectionName: "admin.$cmd", query: bsoncore.Document(q)}
	info = Classify(op)
	assert.Equal(t, "isMaster", info.Command)
	assert.Equal(t, ClassHandshake, info.Class)
	assert.Equal(t, "admin", info.DB)
	assert.Equal(t, "app-0043", info.AppName)

	// no appName: empty
	info = msgInfo(t, bson.D{{Key: "isMaster", Value: 1}, {Key: "$db", Value: "admin"}})
	assert.Equal(t, "", info.AppName)
}

func TestClassifyLegacyOps(t *testing.T) {
	q, _ := bson.Marshal(bson.D{{Key: "a", Value: 1}})
	find := Classify(&opQuery{fullCollectionName: "app_1.users", query: bsoncore.Document(q)})
	assert.Equal(t, RequestInfo{Command: "find", Class: ClassRead, DB: "app_1", Collection: "users"}, find)

	// legacy {$query: ...} wrapper around a command
	inner, _ := bson.Marshal(bson.D{{Key: "$query", Value: bson.D{{Key: "count", Value: "users"}}}})
	wrapped := Classify(&opQuery{fullCollectionName: "app_1.$cmd", query: bsoncore.Document(inner)})
	assert.Equal(t, "count", wrapped.Command)
	assert.Equal(t, "app_1", wrapped.DB)

	assert.Equal(t, "insert", Classify(&opInsert{fullCollectionName: "d.c"}).Command)
	assert.Equal(t, ClassWrite, Classify(&opUpdate{fullCollectionName: "d.c"}).Class)
	assert.Equal(t, ClassWrite, Classify(&opDelete{fullCollectionName: "d.c"}).Class)
	assert.Equal(t, "getMore", Classify(&opGetMore{fullCollectionName: "d.c"}).Command)
	assert.Equal(t, "killCursors", Classify(&opKillCursors{}).Command)
	assert.Equal(t, "unknown", Classify(&opUnknown{}).Command)
}

func TestClassifyEmptyDocument(t *testing.T) {
	m := NewOpMsg(bsoncore.Document{5, 0, 0, 0, 0}, nil)
	op, err := Decode(m.Wm)
	assert.Nil(t, err)
	assert.Equal(t, "unknown", Classify(op).Command)
}

func marshalDoc(t *testing.T, d bson.D) bsoncore.Document {
	t.Helper()
	b, err := bson.Marshal(d)
	assert.Nil(t, err)
	return bsoncore.Document(b)
}

// Batches arrive as an OP_MSG document sequence (what current drivers send) or inline in the command document.
func TestClassifyWriteBatchSize(t *testing.T) {
	doc := func(i int) bsoncore.Document { return marshalDoc(t, bson.D{{Key: "n", Value: i}}) }
	seqMsg := func(cmd, field string, n int) *opMsg {
		var msgs []bsoncore.Document
		for i := 0; i < n; i++ {
			msgs = append(msgs, doc(i))
		}
		return &opMsg{sections: []opMsgSection{
			&opMsgSectionSingle{msg: marshalDoc(t, bson.D{{Key: cmd, Value: "c"}, {Key: "$db", Value: "x"}})},
			&opMsgSectionSequence{identifier: field, msgs: msgs},
		}}
	}
	assert.Equal(t, 7, Classify(seqMsg("insert", "documents", 7)).Docs)
	assert.Equal(t, 3, Classify(seqMsg("update", "updates", 3)).Docs)
	assert.Equal(t, 2, Classify(seqMsg("delete", "deletes", 2)).Docs)
	// a sequence that is not a write batch is not counted
	assert.Equal(t, 0, Classify(seqMsg("insert", "other", 4)).Docs)

	inline := &opMsg{sections: []opMsgSection{&opMsgSectionSingle{msg: marshalDoc(t, bson.D{
		{Key: "insert", Value: "c"}, {Key: "documents", Value: bson.A{bson.D{{Key: "a", Value: 1}}, bson.D{{Key: "a", Value: 2}}}}, {Key: "$db", Value: "x"}})}}}
	assert.Equal(t, 2, Classify(inline).Docs)

	// commands that are not writes carry no batch
	find := &opMsg{sections: []opMsgSection{&opMsgSectionSingle{msg: marshalDoc(t, bson.D{{Key: "find", Value: "c"}, {Key: "$db", Value: "x"}})}}}
	assert.Equal(t, 0, Classify(find).Docs)

	assert.Equal(t, 3, Classify(&opInsert{fullCollectionName: "d.c", documents: []bsoncore.Document{doc(1), doc(2), doc(3)}}).Docs)
	assert.Equal(t, 1, Classify(&opUpdate{fullCollectionName: "d.c"}).Docs)
}

func TestClassifyTransactionStatements(t *testing.T) {
	plain := msgInfo(t, bson.D{{Key: "find", Value: "c"}, {Key: "$db", Value: "d"}, {Key: "txnNumber", Value: int64(1)}})
	assert.False(t, plain.InTxn, "a retryable write has a txnNumber but is not a transaction")
	autocommitTrue := msgInfo(t, bson.D{{Key: "find", Value: "c"}, {Key: "$db", Value: "d"}, {Key: "autocommit", Value: true}})
	assert.False(t, autocommitTrue.InTxn)
	first := msgInfo(t, bson.D{{Key: "insert", Value: "c"}, {Key: "$db", Value: "d"}, {Key: "txnNumber", Value: int64(1)}, {Key: "autocommit", Value: false}, {Key: "startTransaction", Value: true}})
	assert.True(t, first.InTxn)
	assert.True(t, first.TxnStart)
	later := msgInfo(t, bson.D{{Key: "find", Value: "c"}, {Key: "$db", Value: "d"}, {Key: "txnNumber", Value: int64(1)}, {Key: "autocommit", Value: false}})
	assert.True(t, later.InTxn)
	assert.False(t, later.TxnStart)
	commit := msgInfo(t, bson.D{{Key: "commitTransaction", Value: 1}, {Key: "$db", Value: "admin"}, {Key: "txnNumber", Value: int64(1)}, {Key: "autocommit", Value: false}})
	assert.True(t, commit.InTxn)
	assert.Equal(t, ClassTxn, commit.Class)
}
