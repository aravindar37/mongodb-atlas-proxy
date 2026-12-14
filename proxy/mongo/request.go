// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package mongo

import (
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
	"go.mongodb.org/mongo-driver/x/mongo/driver"
)

// Class groups commands for telemetry.
type Class string

const (
	ClassRead  Class = "read"
	ClassWrite Class = "write"
	ClassTxn   Class = "txn"
	// ClassHandshake is what a driver sends on its own, not on behalf of the app: the monitoring heartbeats (isMaster,
	// hello), logins, ping and the clean-up of sessions. Telemetry counts it apart from the operations of the app.
	ClassHandshake Class = "handshake"
	ClassOther     Class = "other"
)

// RequestInfo is what telemetry needs to know about a request. It is computed once per message.
type RequestInfo struct {
	Command    string // the command name as sent (first key of the command document)
	Class      Class
	DB         string
	Collection string
	AppName    string // client.application.name; only set on a handshake (isMaster / hello)
	Docs       int    // documents in an insert, statements in an update or delete batch (0 for other commands)
	InTxn      bool   // the command is a statement of a multi-document transaction (autocommit: false)
	TxnStart   bool   // it is the first statement of that transaction (startTransaction: true)
}

// RoundTripMeta is filled in by Mongo.RoundTrip on the request message, for telemetry.
type RoundTripMeta struct {
	Address  string        // upstream server the request went to
	Role     string        // "primary", "secondary" or "other"
	Wait     time.Duration // server selection plus connection checkout
	Upstream time.Duration // write request to read reply on the pooled connection
	Failed   bool          // the round trip failed or the server returned an error
	ErrCode  int32         // MongoDB error code, or -1 for a transport / client side failure
}

var commandClass = map[string]Class{
	"find": ClassRead, "aggregate": ClassRead, "count": ClassRead, "distinct": ClassRead, "getMore": ClassRead,
	"listCollections": ClassRead, "listIndexes": ClassRead, "listDatabases": ClassRead, "explain": ClassRead,
	"collStats": ClassRead, "dbStats": ClassRead,

	"insert": ClassWrite, "update": ClassWrite, "delete": ClassWrite, "findAndModify": ClassWrite,
	"createIndexes": ClassWrite, "drop": ClassWrite, "dropIndexes": ClassWrite, "dropDatabase": ClassWrite,
	"create": ClassWrite, "mapReduce": ClassWrite, "collMod": ClassWrite, "renameCollection": ClassWrite,

	"commitTransaction": ClassTxn, "abortTransaction": ClassTxn,

	"isMaster": ClassHandshake, "ismaster": ClassHandshake, "hello": ClassHandshake, "ping": ClassHandshake,
	"buildInfo": ClassHandshake, "buildinfo": ClassHandshake, "saslStart": ClassHandshake, "saslContinue": ClassHandshake,
	"whatsmyuri": ClassHandshake, "hostInfo": ClassHandshake, "getParameter": ClassHandshake,
	"endSessions": ClassHandshake, "killSessions": ClassHandshake, "refreshSessions": ClassHandshake,
}

// Classify looks at a decoded message once and returns what telemetry needs.
func Classify(op Operation) RequestInfo {
	switch o := op.(type) {
	case *opMsg:
		var info RequestInfo
		found := false
		seq := 0
		for _, s := range o.sections {
			switch sec := s.(type) {
			case *opMsgSectionSingle:
				if !found {
					info, found = classifyDocument(sec.msg, ""), true
				}
			case *opMsgSectionSequence:
				if isBatchField(sec.identifier) {
					seq += len(sec.msgs)
				}
			}
		}
		if found {
			info.Docs = seq
			if seq == 0 { // some clients send the batch inline in the command document instead of as a sequence
				info.Docs = inlineBatchSize(o, info.Command)
			}
			return info
		}
	case *opQuery:
		db, coll := splitNamespace(o.fullCollectionName)
		if coll == "$cmd" {
			return classifyDocument(unwrapQuery(o.query), db)
		}
		return RequestInfo{Command: "find", Class: ClassRead, DB: db, Collection: coll}
	case *opGetMore:
		db, coll := splitNamespace(o.fullCollectionName)
		return RequestInfo{Command: "getMore", Class: ClassRead, DB: db, Collection: coll}
	case *opInsert:
		db, coll := splitNamespace(o.fullCollectionName)
		return RequestInfo{Command: "insert", Class: ClassWrite, DB: db, Collection: coll, Docs: len(o.documents)}
	case *opUpdate:
		db, coll := splitNamespace(o.fullCollectionName)
		return RequestInfo{Command: "update", Class: ClassWrite, DB: db, Collection: coll, Docs: 1}
	case *opDelete:
		db, coll := splitNamespace(o.fullCollectionName)
		return RequestInfo{Command: "delete", Class: ClassWrite, DB: db, Collection: coll, Docs: 1}
	case *opKillCursors:
		return RequestInfo{Command: "killCursors", Class: ClassOther}
	}
	return RequestInfo{Command: "unknown", Class: ClassOther}
}

// isBatchField reports whether an OP_MSG document sequence carries the documents of an insert, the statements of an
// update or the statements of a delete.
func isBatchField(identifier string) bool {
	return identifier == "documents" || identifier == "updates" || identifier == "deletes"
}

// inlineBatchSize counts the elements of the documents / updates / deletes array when the batch is part of the command
// document itself. It only looks at write commands.
func inlineBatchSize(o *opMsg, command string) int {
	var field string
	switch command {
	case "insert":
		field = "documents"
	case "update":
		field = "updates"
	case "delete":
		field = "deletes"
	default:
		return 0
	}
	for _, s := range o.sections {
		if single, ok := s.(*opMsgSectionSingle); ok {
			if arr, ok := single.msg.Lookup(field).ArrayOK(); ok {
				if values, err := arr.Values(); err == nil {
					return len(values)
				}
			}
		}
	}
	return 0
}

func splitNamespace(ns string) (db, coll string) {
	if i := strings.IndexByte(ns, '.'); i >= 0 {
		return ns[:i], ns[i+1:]
	}
	return ns, ""
}

// unwrapQuery handles the legacy {$query: {...}, $readPreference: ...} wrapper.
func unwrapQuery(doc bsoncore.Document) bsoncore.Document {
	if first, err := doc.IndexErr(0); err == nil && first.Key() == "$query" {
		if inner, ok := first.Value().DocumentOK(); ok {
			return inner
		}
	}
	return doc
}

func classifyDocument(doc bsoncore.Document, db string) RequestInfo {
	info := RequestInfo{Class: ClassOther, DB: db}
	first, err := doc.IndexErr(0)
	if err != nil {
		info.Command = "unknown"
		return info
	}
	info.Command = first.Key()
	if v, ok := doc.Lookup("$db").StringValueOK(); ok {
		info.DB = v
	}
	if s, ok := first.Value().StringValueOK(); ok {
		info.Collection = s
	}

	if class, ok := commandClass[info.Command]; ok {
		info.Class = class
	}
	if info.Command == "aggregate" && aggregateWrites(doc) {
		info.Class = ClassWrite // $out / $merge
	}
	if ac, ok := doc.Lookup("autocommit").BooleanOK(); ok && !ac {
		info.InTxn = true
		if st, ok := doc.Lookup("startTransaction").BooleanOK(); ok && st {
			info.TxnStart = true
		}
	}
	switch info.Command {
	case "isMaster", "ismaster", "hello":
		if name, ok := doc.Lookup("client", "application", "name").StringValueOK(); ok {
			info.AppName = name
		}
	}
	return info
}

// aggregateWrites reports whether the last pipeline stage is $out or $merge.
func aggregateWrites(doc bsoncore.Document) bool {
	arr, ok := doc.Lookup("pipeline").ArrayOK()
	if !ok {
		return false
	}
	values, err := arr.Values()
	if err != nil || len(values) == 0 {
		return false
	}
	stage, ok := values[len(values)-1].DocumentOK()
	if !ok {
		return false
	}
	first, err := stage.IndexErr(0)
	if err != nil {
		return false
	}
	return first.Key() == "$out" || first.Key() == "$merge"
}

// errorCode extracts a MongoDB error code from an error returned by the server response, or 0 if there is none.
func errorCode(err error) int32 {
	switch e := err.(type) {
	case driver.Error:
		return e.Code
	case driver.WriteConcernError:
		return int32(e.Code)
	case driver.WriteCommandError:
		if len(e.WriteErrors) > 0 {
			return int32(e.WriteErrors[0].Code)
		}
		if e.WriteConcernError != nil {
			return int32(e.WriteConcernError.Code)
		}
	}
	return 0
}
