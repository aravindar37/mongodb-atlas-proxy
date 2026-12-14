// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package mongo

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/readpref"
	"go.mongodb.org/mongo-driver/tag"
	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
	"go.mongodb.org/mongo-driver/x/mongo/driver/wiremessage"
)

// Secondary reads, in "honor" mode: a read that carries a read preference other than primary is sent to a server that
// matches it. The apps believe that they talk to a mongos, and a driver then adds {$readPreference: {...}} to every
// command that is not meant for the primary, so the proxy only has to read it, pick a server, and forward the message as
// it came (a mongod answers a read from a secondary when the message carries a read preference other than primary).
//
// What is never routed by a read preference, whatever the client sent: writes and every command that is not a plain
// read, a read in a transaction (the transaction is pinned to its server), a read with readConcern linearizable, an
// aggregation that ends in $out or $merge, and a getMore (it follows its cursor to the server that opened it).

// secondaryOK are the commands that a secondary can run and that follow the read preference.
var secondaryOK = map[string]bool{
	"find": true, "aggregate": true, "count": true, "distinct": true,
	"listCollections": true, "listIndexes": true, "listDatabases": true,
	"dbStats": true, "collStats": true, "explain": true,
}

// explainOK are the commands that explain may wrap and still run on a secondary.
var explainOK = map[string]bool{"find": true, "aggregate": true, "count": true, "distinct": true}

// Limits on what a client can make the proxy keep, since tag sets and staleness values come from the client.
const (
	maxTagSets        = 32
	maxTagsPerSet     = 32
	maxTagLen         = 256
	maxCachedReadPref = 512
	minMaxStaleness   = 90 * time.Second // the server and the drivers' specification: below this is an error
)

// ReadPreferenceError is a read preference that the client sent and that is not valid. The proxy answers it with
// BadValue, as a mongos does, and does not close the connection.
type ReadPreferenceError struct{ Msg string }

func (e *ReadPreferenceError) Error() string { return e.Msg }

var (
	modePrimaryPreferred   = readpref.PrimaryPreferred()
	modeSecondary          = readpref.Secondary()
	modeSecondaryPreferred = readpref.SecondaryPreferred()
	modeNearest            = readpref.Nearest()

	readPrefCache  sync.Map // canonical string -> *readpref.ReadPref, for the preferences that have tags or a staleness
	readPrefCached atomic.Int32
)

// RouteReadPreference returns the read preference to select a server with, or nil for the primary. It returns an error
// when the client sent a read preference that is not valid.
func RouteReadPreference(op Operation) (*readpref.ReadPref, error) {
	req, ok := readRequestOf(op)
	if !ok || !secondaryOK[req.command] {
		return nil, nil
	}
	cmd := req.cmd
	if req.command == "explain" {
		first, err := cmd.IndexErr(0)
		if err != nil {
			return nil, nil
		}
		inner, ok := first.Value().DocumentOK()
		if !ok {
			return nil, nil
		}
		ie, err := inner.IndexErr(0)
		if err != nil || !explainOK[ie.Key()] {
			return nil, nil
		}
	}
	if _, inTxn := cmd.Lookup("autocommit").BooleanOK(); inTxn {
		return nil, nil
	}
	if req.command == "aggregate" && aggregateWrites(cmd) {
		return nil, nil
	}
	if level, ok := cmd.Lookup("readConcern", "level").StringValueOK(); ok && level == "linearizable" {
		return nil, nil
	}
	if doc, ok := req.outer.Lookup("$readPreference").DocumentOK(); ok {
		return parseReadPreference(doc)
	}
	if req.slaveOK { // OP_QUERY with the slaveOk flag and no $readPreference: a mongos reads it as secondaryPreferred
		return modeSecondaryPreferred, nil
	}
	return nil, nil
}

// readRequest is what routing reads from a request.
type readRequest struct {
	command string            // first key of the command (find for a legacy query on a collection)
	cmd     bsoncore.Document // the command document
	outer   bsoncore.Document // the document that carries $readPreference: cmd, or the {$query, $readPreference} wrapper
	slaveOK bool              // the legacy slaveOk flag of OP_QUERY
}

func readRequestOf(op Operation) (r readRequest, ok bool) {
	switch o := op.(type) {
	case *opMsg:
		for _, s := range o.sections {
			if single, ok := s.(*opMsgSectionSingle); ok {
				first, err := single.msg.IndexErr(0)
				if err != nil {
					return r, false
				}
				return readRequest{command: first.Key(), cmd: single.msg, outer: single.msg}, true
			}
		}
	case *opQuery:
		r.slaveOK = o.flags&wiremessage.SecondaryOK == wiremessage.SecondaryOK
		r.outer, r.cmd = o.query, unwrapQuery(o.query)
		if _, coll := splitNamespace(o.fullCollectionName); coll != "$cmd" {
			r.command = "find"
			return r, true
		}
		first, err := r.cmd.IndexErr(0)
		if err != nil {
			return r, false
		}
		r.command = first.Key()
		return r, true
	}
	return r, false
}

// parseReadPreference reads {mode, tags, maxStalenessSeconds, hedge}. hedge is ignored: the proxy does not hedge.
func parseReadPreference(doc bsoncore.Document) (*readpref.ReadPref, error) {
	modeStr, ok := doc.Lookup("mode").StringValueOK()
	if !ok {
		return nil, &ReadPreferenceError{"$readPreference needs a string \"mode\""}
	}
	mode, err := readpref.ModeFromString(strings.ToLower(modeStr))
	if err != nil {
		return nil, &ReadPreferenceError{fmt.Sprintf("Unknown read preference mode: %.64s", modeStr)}
	}
	tagsVal := doc.Lookup("tags")
	stale, hasStale, err := maxStalenessOf(doc)
	if err != nil {
		return nil, err
	}
	if mode == readpref.PrimaryMode {
		return nil, nil // the primary; tags and a staleness are an error to a server, and no reason to refuse here
	}
	if tagsVal.Type == 0 && !hasStale { // the common case: no allocation, no cache
		switch mode {
		case readpref.SecondaryMode:
			return modeSecondary, nil
		case readpref.SecondaryPreferredMode:
			return modeSecondaryPreferred, nil
		case readpref.PrimaryPreferredMode:
			return modePrimaryPreferred, nil
		case readpref.NearestMode:
			return modeNearest, nil
		}
	}

	key := mode.String() + "|" + stale.String() + "|" + string(tagsVal.Data)
	if v, ok := readPrefCache.Load(key); ok {
		return v.(*readpref.ReadPref), nil
	}
	var opts []readpref.Option
	if hasStale {
		opts = append(opts, readpref.WithMaxStaleness(stale))
	}
	if tagsVal.Type != 0 {
		sets, err := tagSetsOf(tagsVal)
		if err != nil {
			return nil, err
		}
		opts = append(opts, readpref.WithTagSets(sets...))
	}
	rp, err := readpref.New(mode, opts...)
	if err != nil {
		return nil, &ReadPreferenceError{err.Error()}
	}
	if readPrefCached.Load() < maxCachedReadPref {
		if _, loaded := readPrefCache.LoadOrStore(key, rp); !loaded {
			readPrefCached.Add(1)
		}
	}
	return rp, nil
}

func maxStalenessOf(doc bsoncore.Document) (time.Duration, bool, error) {
	v := doc.Lookup("maxStalenessSeconds")
	if v.Type == 0 {
		return 0, false, nil
	}
	var secs float64
	switch v.Type {
	case bson.TypeInt32:
		secs = float64(v.Int32())
	case bson.TypeInt64:
		secs = float64(v.Int64())
	case bson.TypeDouble:
		secs = v.Double()
	default:
		return 0, false, &ReadPreferenceError{"maxStalenessSeconds must be a number"}
	}
	if secs == -1 { // "no maximum", as some drivers send it
		return 0, false, nil
	}
	d := time.Duration(secs * float64(time.Second))
	if d < minMaxStaleness {
		return 0, false, &ReadPreferenceError{"maxStalenessSeconds must be at least 90"}
	}
	return d, true, nil
}

func tagSetsOf(v bsoncore.Value) ([]tag.Set, error) {
	arr, ok := v.ArrayOK()
	if !ok {
		return nil, &ReadPreferenceError{"$readPreference tags must be an array of documents"}
	}
	values, err := arr.Values()
	if err != nil {
		return nil, &ReadPreferenceError{"$readPreference tags are malformed"}
	}
	if len(values) > maxTagSets {
		return nil, &ReadPreferenceError{fmt.Sprintf("$readPreference has more than %d tag sets", maxTagSets)}
	}
	sets := make([]tag.Set, 0, len(values))
	for _, tv := range values {
		d, ok := tv.DocumentOK()
		if !ok {
			return nil, &ReadPreferenceError{"$readPreference tags must be an array of documents"}
		}
		els, err := d.Elements()
		if err != nil {
			return nil, &ReadPreferenceError{"$readPreference tags are malformed"}
		}
		if len(els) > maxTagsPerSet {
			return nil, &ReadPreferenceError{fmt.Sprintf("a $readPreference tag set has more than %d tags", maxTagsPerSet)}
		}
		set := make(tag.Set, 0, len(els))
		for _, e := range els {
			val, ok := e.Value().StringValueOK()
			if !ok {
				return nil, &ReadPreferenceError{"$readPreference tag values must be strings"}
			}
			if len(e.Key()) > maxTagLen || len(val) > maxTagLen {
				return nil, &ReadPreferenceError{"a $readPreference tag is too long"}
			}
			set = append(set, tag.Tag{Name: e.Key(), Value: val})
		}
		sets = append(sets, set)
	}
	return sets, nil
}

// databaseOf returns the database of a request, for the key of its cursor.
func databaseOf(op Operation) string {
	switch o := op.(type) {
	case *opMsg:
		for _, s := range o.sections {
			if single, ok := s.(*opMsgSectionSingle); ok {
				if db, ok := single.msg.Lookup("$db").StringValueOK(); ok {
					return db
				}
			}
		}
	case *opQuery:
		db, _ := splitNamespace(o.fullCollectionName)
		return db
	case *opGetMore:
		db, _ := splitNamespace(o.fullCollectionName)
		return db
	}
	return ""
}
