// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package mongo

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/description"
	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
	"go.mongodb.org/mongo-driver/x/mongo/driver/wiremessage"
)

func decodedRequest(t *testing.T, d bson.D) Operation {
	t.Helper()
	b, err := bson.Marshal(d)
	assert.Nil(t, err)
	op, err := Decode(NewOpMsg(b, nil).Wm)
	assert.Nil(t, err)
	return op
}

func TestCommandDocument(t *testing.T) {
	op := decodedRequest(t, bson.D{{Key: "find", Value: "c"}, {Key: "$db", Value: "d"}})
	doc := CommandDocument(op)
	assert.Equal(t, "find", mustFirstKey(t, doc))

	q := &opQuery{reqID: 1, fullCollectionName: "admin.$cmd", query: bsoncoreDoc(t, bson.D{{Key: "isMaster", Value: 1}})}
	assert.Equal(t, "isMaster", mustFirstKey(t, CommandDocument(q)))
	wrapped := &opQuery{reqID: 1, fullCollectionName: "admin.$cmd", query: bsoncoreDoc(t, bson.D{{Key: "$query", Value: bson.D{{Key: "hello", Value: 1}}}})}
	assert.Equal(t, "hello", mustFirstKey(t, CommandDocument(wrapped)), "the legacy $query wrapper is removed")
	assert.Nil(t, CommandDocument(&opQuery{reqID: 1, fullCollectionName: "db.coll", query: bsoncoreDoc(t, bson.D{})}), "a legacy find has no command")
	assert.Nil(t, CommandDocument(&opKillCursors{}))
}

func mustFirstKey(t *testing.T, d bsoncore.Document) string {
	t.Helper()
	el, err := d.IndexErr(0)
	assert.Nil(t, err)
	return el.Key()
}

func bsoncoreDoc(t *testing.T, d bson.D) bsoncore.Document {
	t.Helper()
	b, err := bson.Marshal(d)
	assert.Nil(t, err)
	return b
}

func TestErrorReplyToOpMsg(t *testing.T) {
	req := decodedRequest(t, bson.D{{Key: "find", Value: "c"}, {Key: "$db", Value: "d"}})
	rep := NewErrorReply(req, 13, "Unauthorized", "command find requires authentication")
	if !assert.NotNil(t, rep) {
		return
	}
	length, _, responseTo, opCode, _, ok := wiremessage.ReadHeader(rep.Wm)
	assert.True(t, ok)
	assert.EqualValues(t, len(rep.Wm), length)
	assert.Equal(t, wiremessage.OpMsg, opCode)
	assert.Equal(t, req.RequestID(), responseTo, "the reply answers the request")

	op, err := Decode(rep.Wm)
	assert.Nil(t, err)
	doc := CommandDocument(op)
	ok0, _ := doc.Lookup("ok").DoubleOK()
	assert.Equal(t, 0.0, ok0)
	code, _ := doc.Lookup("code").AsInt32OK()
	assert.EqualValues(t, 13, code)
	name, _ := doc.Lookup("codeName").StringValueOK()
	assert.Equal(t, "Unauthorized", name)
	msg, _ := doc.Lookup("errmsg").StringValueOK()
	assert.Equal(t, "command find requires authentication", msg)
	// a driver reads this as a command error
	assert.NotNil(t, op.Error())
}

func TestReplyToLegacyHandshakeIsOpReply(t *testing.T) {
	q := &opQuery{reqID: 77, fullCollectionName: "admin.$cmd", query: bsoncoreDoc(t, bson.D{{Key: "isMaster", Value: 1}})}
	rep := NewErrorReply(q, 18, "AuthenticationFailed", "Authentication failed.")
	if !assert.NotNil(t, rep) {
		return
	}
	_, _, responseTo, opCode, _, _ := wiremessage.ReadHeader(rep.Wm)
	assert.Equal(t, wiremessage.OpReply, opCode)
	assert.EqualValues(t, 77, responseTo)
	op, err := Decode(rep.Wm)
	assert.Nil(t, err)
	r := op.(*opReply)
	assert.EqualValues(t, 1, r.numReturned)
	assert.Len(t, r.documents, 1)
}

func TestNoReplyForRequestsThatCannotBeAnswered(t *testing.T) {
	// a request that asked for no reply
	b := bsoncoreDoc(t, bson.D{{Key: "insert", Value: "c"}})
	noReply := &opMsg{reqID: 5, flags: wiremessage.MoreToCome, sections: []opMsgSection{&opMsgSectionSingle{msg: b}}}
	assert.Nil(t, NewErrorReply(noReply, 13, "Unauthorized", "x"))
	// legacy write operations and a legacy find have no reply form for an error
	assert.Nil(t, NewErrorReply(&opInsert{}, 13, "Unauthorized", "x"))
	assert.Nil(t, NewErrorReply(&opQuery{reqID: 1, fullCollectionName: "db.coll", query: b}, 13, "Unauthorized", "x"))
}

func TestIsMasterReportsSaslMechanisms(t *testing.T) {
	for _, kind := range []description.TopologyKind{description.Single, description.Sharded} {
		im, err := IsMasterResponseWith(legacyIsMaster(), description.Topology{Kind: kind}, []string{"SCRAM-SHA-256"})
		assert.Nil(t, err)
		op, _ := Decode(im.Wm)
		doc := op.(*opReply).documents[0]
		arr, ok := doc.Lookup("saslSupportedMechs").ArrayOK()
		assert.True(t, ok, kind.String())
		vals, _ := arr.Values()
		if assert.Len(t, vals, 1) {
			assert.Equal(t, "SCRAM-SHA-256", vals[0].StringValue())
		}
	}
	// without a mechanism list the reply is what it was before: nothing for a standalone, an empty list for a shard router
	im, _ := IsMasterResponse(legacyIsMaster(), description.Topology{Kind: description.Single})
	op, _ := Decode(im.Wm)
	_, err := op.(*opReply).documents[0].LookupErr("saslSupportedMechs")
	assert.Equal(t, bsoncore.ErrElementNotFound, err)
	im, _ = IsMasterResponse(legacyIsMaster(), description.Topology{Kind: description.Sharded})
	op, _ = Decode(im.Wm)
	arr, ok := op.(*opReply).documents[0].Lookup("saslSupportedMechs").ArrayOK()
	assert.True(t, ok)
	vals, _ := arr.Values()
	assert.Len(t, vals, 0)
}

func TestErrorReplyWithLabels(t *testing.T) {
	req := decodedRequest(t, bson.D{{Key: "find", Value: "c"}, {Key: "$db", Value: "d"}})
	rep := NewErrorReplyLabels(req, 463, "IngressOperationRateLimitExceeded", "Request rejected", []string{"SystemOverloadedError", "RetryableError", "NoWritesPerformed"})
	if !assert.NotNil(t, rep) {
		return
	}
	op, err := Decode(rep.Wm)
	assert.Nil(t, err)
	doc := CommandDocument(op)
	arr, ok := doc.Lookup("errorLabels").ArrayOK()
	assert.True(t, ok)
	vals, _ := arr.Values()
	var got []string
	for _, v := range vals {
		got = append(got, v.StringValue())
	}
	assert.Equal(t, []string{"SystemOverloadedError", "RetryableError", "NoWritesPerformed"}, got)
	code, _ := doc.Lookup("code").AsInt32OK()
	assert.EqualValues(t, 463, code)
	// without labels there is no errorLabels field
	plain := NewErrorReply(req, 13, "Unauthorized", "x")
	op, _ = Decode(plain.Wm)
	_, err = CommandDocument(op).LookupErr("errorLabels")
	assert.Equal(t, bsoncore.ErrElementNotFound, err)
	// the legacy form carries them too
	q := &opQuery{reqID: 9, fullCollectionName: "admin.$cmd", query: bsoncoreDoc(t, bson.D{{Key: "find", Value: 1}})}
	legacy := NewErrorReplyLabels(q, 463, "X", "y", []string{"SystemOverloadedError"})
	op, _ = Decode(legacy.Wm)
	_, ok = op.(*opReply).documents[0].Lookup("errorLabels").ArrayOK()
	assert.True(t, ok)
}
