// This file is derived from mongobetween (https://github.com/coinbase/mongobetween), licensed under the Apache
// License, Version 2.0. It has been modified by the mongodb-atlas-proxy authors; see NOTICE for a summary of the changes.

package mongo

import (
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/description"
	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
	"go.mongodb.org/mongo-driver/x/mongo/driver/wiremessage"
)

// https://github.com/mongodb/mongo/blob/ca57a4d640aee04ef373a50b24e79d85f0bb91a0/src/mongo/client/constants.h#L50
const resultFlagAwaitCapable = wiremessage.ReplyFlag(8)

// hard-coded response, emulating an upstream isMaster response from MongoDB
//
// The reply has the shape of the request: OP_REPLY for an OP_QUERY isMaster (the legacy handshake), OP_MSG for an
// OP_MSG isMaster or hello. It never carries topologyVersion, so drivers poll the proxy instead of opening a streaming
// (awaitable, exhaust) heartbeat, which the proxy could not relay.
func IsMasterResponse(request Operation, topology description.Topology) (*Message, error) {
	return IsMasterResponseWith(request, topology, nil)
}

// IsMasterResponseWith is IsMasterResponse for a proxy that authenticates its clients: saslMechs are the mechanisms
// the proxy accepts (for example SCRAM-SHA-256), reported in saslSupportedMechs so that drivers pick one of them.
func IsMasterResponseWith(request Operation, topology description.Topology, saslMechs []string) (*Message, error) {
	minWire, maxWire := wireVersions(topology)
	imd, err := isMasterDocument(topology.Kind, minWire, maxWire, saslMechs)
	if err != nil {
		return nil, err
	}
	responseTo := request.RequestID()
	if _, isMsg := request.(*opMsg); isMsg {
		reply := opMsg{sections: []opMsgSection{&opMsgSectionSingle{msg: imd}}}
		return &Message{Wm: reply.Encode(responseTo), Op: &reply}, nil
	}
	reply := opReply{
		flags:       resultFlagAwaitCapable,
		numReturned: 1,
		documents:   []bsoncore.Document{imd},
	}
	wm := reply.Encode(responseTo)
	return &Message{
		Wm: wm,
		Op: &reply,
	}, nil
}

func isMasterDocument(kind description.TopologyKind, minWire, maxWire int32, saslMechs []string) (bsoncore.Document, error) {
	ns := time.Now().UnixNano()
	ms := ns / 1e6
	var doc bson.D
	if kind == description.Single {
		doc = bson.D{
			{Key: "ismaster", Value: true},
			{Key: "isWritablePrimary", Value: true},
			{Key: "maxBsonObjectSize", Value: 16777216},                  // $numberInt
			{Key: "maxMessageSizeBytes", Value: 48000000},                // $numberInt
			{Key: "maxWriteBatchSize", Value: 100000},                    // $numberInt
			{Key: "localTime", Value: bson.D{{Key: "$date", Value: ms}}}, // $numberLong
			{Key: "logicalSessionTimeoutMinutes", Value: 30},             // $numberInt
			{Key: "maxWireVersion", Value: maxWire},                      // $numberInt
			{Key: "minWireVersion", Value: minWire},                      // $numberInt
			{Key: "readOnly", Value: false},
			{Key: "ok", Value: 1.0}, // $numberDouble
		}
		if len(saslMechs) > 0 {
			doc = append(doc, bson.E{Key: "saslSupportedMechs", Value: saslMechs})
		}
	} else {
		// IMPORTANT: if not Single, assumes Sharded!
		doc = bson.D{
			{Key: "ismaster", Value: true},
			{Key: "isWritablePrimary", Value: true},
			{Key: "msg", Value: "isdbgrid"},
			{Key: "maxBsonObjectSize", Value: 16777216},                  // $numberInt
			{Key: "maxMessageSizeBytes", Value: 48000000},                // $numberInt
			{Key: "maxWriteBatchSize", Value: 100000},                    // $numberInt
			{Key: "localTime", Value: bson.D{{Key: "$date", Value: ms}}}, // $numberLong
			{Key: "logicalSessionTimeoutMinutes", Value: 30},             // $numberInt
			{Key: "maxWireVersion", Value: maxWire},                      // $numberInt
			{Key: "minWireVersion", Value: minWire},                      // $numberInt
			{Key: "readOnly", Value: false},
			{Key: "saslSupportedMechs", Value: mechsValue(saslMechs)}, // empty unless the proxy authenticates its clients
			{Key: "ok", Value: 1.0},                                   // $numberDouble
		}
	}
	return bson.Marshal(doc)
}

// Wire versions reported when no upstream server has been discovered yet (MongoDB 4.2, the old fixed value).
const (
	defaultMinWire int32 = 0
	defaultMaxWire int32 = 8
)

// wireVersions is what the proxy tells clients: the range every known upstream server can speak. A client may be routed
// to any of them, so the highest version offered is the lowest of the servers' maximums, and the lowest version
// required is the highest of their minimums.
func wireVersions(t description.Topology) (minWire, maxWire int32) {
	found := false
	for _, s := range t.Servers {
		if s.WireVersion == nil {
			continue // not discovered yet, or unreachable
		}
		if !found {
			minWire, maxWire, found = s.WireVersion.Min, s.WireVersion.Max, true
			continue
		}
		if s.WireVersion.Min > minWire {
			minWire = s.WireVersion.Min
		}
		if s.WireVersion.Max < maxWire {
			maxWire = s.WireVersion.Max
		}
	}
	if !found {
		return defaultMinWire, defaultMaxWire
	}
	return minWire, maxWire
}

func mechsValue(m []string) bson.A {
	a := bson.A{}
	for _, v := range m {
		a = append(a, v)
	}
	return a
}
