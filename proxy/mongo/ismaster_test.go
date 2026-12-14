// This file is derived from mongobetween (https://github.com/coinbase/mongobetween), licensed under the Apache
// License, Version 2.0. It has been modified by the mongodb-atlas-proxy authors; see NOTICE for a summary of the changes.

package mongo

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/description"
	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
	"go.mongodb.org/mongo-driver/x/mongo/driver/wiremessage"
)

func legacyIsMaster() Operation {
	return &opQuery{reqID: 10}
}

func TestIsMasterSingle(t *testing.T) {
	im, err := IsMasterResponse(legacyIsMaster(), description.Topology{Kind: description.Single})
	assert.Nil(t, err)

	op, err := Decode(im.Wm)
	assert.Nil(t, err)

	assert.Equal(t, wiremessage.OpReply, op.OpCode())

	reply := op.(*opReply)
	assert.Equal(t, 1, len(reply.documents))
	doc := reply.documents[0]

	ismaster, ok := doc.Lookup("ismaster").BooleanOK()
	assert.True(t, ok)
	assert.True(t, ismaster)

	_, err = doc.LookupErr("msg")
	assert.Equal(t, bsoncore.ErrElementNotFound, err)
}

func TestIsMasterSharded(t *testing.T) {
	im, err := IsMasterResponse(legacyIsMaster(), description.Topology{Kind: description.Sharded})
	assert.Nil(t, err)

	op, err := Decode(im.Wm)
	assert.Nil(t, err)

	assert.Equal(t, wiremessage.OpReply, op.OpCode())

	reply := op.(*opReply)
	assert.Equal(t, 1, len(reply.documents))
	doc := reply.documents[0]

	ismaster, ok := doc.Lookup("ismaster").BooleanOK()
	assert.True(t, ok)
	assert.True(t, ismaster)

	msg, ok := doc.Lookup("msg").StringValueOK()
	assert.True(t, ok)
	assert.Equal(t, "isdbgrid", msg)
}

func TestWireVersionsFollowTheUpstreamServers(t *testing.T) {
	vr := func(min, max int32) *description.VersionRange {
		r := description.NewVersionRange(min, max)
		return &r
	}
	topo := description.Topology{Kind: description.Single, Servers: []description.Server{
		{WireVersion: vr(0, 25)}, {WireVersion: vr(6, 21)}, {}, // the last one is not discovered yet
	}}
	minWire, maxWire := wireVersions(topo)
	assert.Equal(t, int32(6), minWire, "highest minimum")
	assert.Equal(t, int32(21), maxWire, "lowest maximum")

	minWire, maxWire = wireVersions(description.Topology{})
	assert.Equal(t, defaultMinWire, minWire)
	assert.Equal(t, defaultMaxWire, maxWire, "nothing discovered yet: the old fixed values")

	im, err := IsMasterResponse(legacyIsMaster(), topo)
	assert.Nil(t, err)
	op, err := Decode(im.Wm)
	assert.Nil(t, err)
	v, _ := op.(*opReply).documents[0].Lookup("maxWireVersion").AsInt32OK()
	assert.Equal(t, int32(21), v)
}

func TestHelloIsAnsweredLocallyInTheRequestsFormat(t *testing.T) {
	body, err := bson.Marshal(bson.D{{Key: "hello", Value: 1}, {Key: "client", Value: bson.D{{Key: "driver", Value: "x"}}},
		{Key: "topologyVersion", Value: bson.D{{Key: "counter", Value: 1}}}, {Key: "maxAwaitTimeMS", Value: 10000}, {Key: "$db", Value: "admin"}})
	assert.Nil(t, err)
	req := &opMsg{reqID: 77, sections: []opMsgSection{&opMsgSectionSingle{msg: body}}}
	assert.True(t, req.IsIsMaster(), "hello is a handshake the proxy answers itself")

	im, err := IsMasterResponse(req, description.Topology{Kind: description.Sharded})
	assert.Nil(t, err)
	op, err := Decode(im.Wm)
	assert.Nil(t, err)
	assert.Equal(t, wiremessage.OpMsg, op.OpCode(), "OP_MSG request, OP_MSG reply")
	doc := op.(*opMsg).sections[0].(*opMsgSectionSingle).msg
	_, hasTopologyVersion := doc.Lookup("topologyVersion").DocumentOK()
	assert.False(t, hasTopologyVersion, "no topologyVersion, so drivers poll instead of streaming")
	w, _ := doc.Lookup("isWritablePrimary").BooleanOK()
	assert.True(t, w)
	n, _ := doc.Lookup("maxWireVersion").AsInt32OK()
	assert.Equal(t, defaultMaxWire, n)

	// the response is addressed to the request
	_, _, resp, _, _, _ := wiremessage.ReadHeader(im.Wm)
	assert.Equal(t, int32(77), resp)
}
