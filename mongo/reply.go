// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package mongo

import (
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
)

// CommandDocument returns the command document of a request: the body section of an OP_MSG, or the query of an
// OP_QUERY that carries a command (the legacy handshake). It returns nil for requests that have none.
func CommandDocument(op Operation) bsoncore.Document {
	switch o := op.(type) {
	case *opMsg:
		for _, s := range o.sections {
			if single, ok := s.(*opMsgSectionSingle); ok {
				return single.msg
			}
		}
	case *opQuery:
		if strings.HasSuffix(o.fullCollectionName, ".$cmd") {
			return unwrapQuery(o.query)
		}
	}
	return nil
}

// NewDocumentReply builds a reply to a request: an OP_MSG for an OP_MSG request, an OP_REPLY for an OP_QUERY command.
// It returns nil when the request has no reply form (the legacy OP_INSERT, OP_UPDATE, OP_DELETE, OP_KILL_CURSORS and a
// request that asked for no reply), in which case the caller should end the connection.
func NewDocumentReply(request Operation, doc bsoncore.Document) *Message {
	if request.Unacknowledged() {
		return nil
	}
	responseTo := request.RequestID()
	switch r := request.(type) {
	case *opMsg:
		reply := opMsg{sections: []opMsgSection{&opMsgSectionSingle{msg: doc}}}
		return &Message{Wm: reply.Encode(responseTo), Op: &reply}
	case *opQuery:
		if !strings.HasSuffix(r.fullCollectionName, ".$cmd") {
			return nil
		}
		reply := opReply{numReturned: 1, documents: []bsoncore.Document{doc}}
		return &Message{Wm: reply.Encode(responseTo), Op: &reply}
	}
	return nil
}

// NewErrorReply builds the reply to a request that failed with a MongoDB style error: ok 0, errmsg, code and codeName.
// Use a fixed, generic message for anything a client without credentials can trigger. See NewDocumentReply for nil.
func NewErrorReply(request Operation, code int32, codeName, message string) *Message {
	doc, err := bson.Marshal(bson.D{
		{Key: "ok", Value: 0.0},
		{Key: "errmsg", Value: message},
		{Key: "code", Value: code},
		{Key: "codeName", Value: codeName},
	})
	if err != nil {
		return nil
	}
	return NewDocumentReply(request, doc)
}
