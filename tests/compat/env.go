// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// Caps describes the server behind the comparison, found once through the direct connection.
type Caps struct {
	Version string
	Major   float64 // 7.0, 8.0 ...
	ReplSet bool
	Sharded bool
	Nodes   int // data-bearing members of the replica set
}

// Env is what one side (direct or proxy) of a case runs against.
type Env struct {
	Side      string // "direct" or "proxy"
	C         *mongo.Client
	DB        *mongo.Database
	Ctx       context.Context
	Caps      Caps
	NewClient func(mod func(*options.ClientOptions)) (*mongo.Client, error)
}

// Case is one API behaviour. Run is executed once on each side with the same inputs and returns what a caller would
// observe. Everything returned, plus the final state of the case's database, must match between the sides.
type Case struct {
	ID, Area, Name string
	MinVer         float64       // skip below this server version
	ReplSet        bool          // needs a replica set (transactions, change streams, retryable writes)
	MinNodes       int           // needs at least this many replica set members (secondary reads)
	Known          string        // a documented difference: a mismatch is reported as KNOWN, not FAIL
	Timeout        time.Duration // per side; default 90 s
	NoSnap         bool          // do not compare the database state afterwards
	Run            func(e *Env) (any, error)
}

var cases []Case

func add(c Case) { cases = append(cases, c) }

// ---- small constructors ----

// D builds an ordered document from key, value pairs.
func D(kv ...any) bson.D {
	d := make(bson.D, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		d = append(d, bson.E{Key: kv[i].(string), Value: kv[i+1]})
	}
	return d
}

func A(v ...any) bson.A {
	if len(v) == 0 {
		return bson.A{}
	}
	return bson.A(v)
}

func (e *Env) Coll(name string) *mongo.Collection { return e.DB.Collection(name) }

// CollWith is a collection handle with other options (write concern, read preference ...).
func (e *Env) CollWith(name string, o *options.CollectionOptions) *mongo.Collection {
	return e.DB.Collection(name, o)
}

// Cmd runs a command on the case's database and returns the reply as an ordered document.
func (e *Env) Cmd(cmd bson.D) (bson.D, error) { return e.CmdOn(e.DB, cmd) }

func (e *Env) CmdOn(db *mongo.Database, cmd bson.D) (bson.D, error) {
	var out bson.D
	err := db.RunCommand(e.Ctx, cmd).Decode(&out)
	return out, err
}

func (e *Env) Admin() *mongo.Database { return e.C.Database("admin") }

// Seed inserts n documents {_id: 0..n-1, grp, v, name, tags, nested, score} with fixed values.
func (e *Env) Seed(coll string, n int) error {
	return e.SeedWith(coll, n, nil)
}

func (e *Env) SeedWith(coll string, n int, sess mongo.SessionContext) error {
	docs := make([]any, n)
	for i := 0; i < n; i++ {
		docs[i] = seedDoc(i)
	}
	ctx := context.Context(e.Ctx)
	if sess != nil {
		ctx = sess
	}
	_, err := e.Coll(coll).InsertMany(ctx, docs)
	return err
}

func seedDoc(i int) bson.D {
	return D("_id", i, "grp", i%5, "v", i, "name", fmt.Sprintf("n%04d", i),
		"tags", A(fmt.Sprintf("t%d", i%3), fmt.Sprintf("u%d", i%2)),
		"nested", D("a", i%3, "b", D("c", i)), "score", float64(i)/4)
}

// All reads a cursor to the end into an array.
func All(ctx context.Context, cur *mongo.Cursor, err error) (bson.A, error) {
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	out := bson.A{}
	for cur.Next(ctx) {
		var d bson.D
		if err := cur.Decode(&d); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, cur.Err()
}

// Pick keeps only the named top-level fields of a document, in the given order.
func Pick(d bson.D, keys ...string) bson.D {
	out := bson.D{}
	for _, k := range keys {
		for _, e := range d {
			if e.Key == k {
				out = append(out, e)
			}
		}
	}
	return out
}

// Get follows a dotted path through nested documents.
func Get(d bson.D, path string) any {
	var cur any = d
	for _, p := range strings.Split(path, ".") {
		doc, ok := cur.(bson.D)
		if !ok {
			return nil
		}
		var next any
		for _, e := range doc {
			if e.Key == p {
				next = e.Value
			}
		}
		cur = next
	}
	return cur
}

// ErrInfo describes an error the way a caller can tell errors apart: kind, code, labels, per-statement codes.
func ErrInfo(err error) bson.D {
	if err == nil {
		return D("kind", "none")
	}
	var be mongo.BulkWriteException
	var we mongo.WriteException
	var ce mongo.CommandError
	switch {
	case errors.As(err, &be):
		var wes bson.A
		for _, w := range be.WriteErrors {
			wes = append(wes, D("index", w.Index, "code", w.Code, "message", w.Message))
		}
		sort.Strings(be.Labels)
		out := D("kind", "bulk", "writeErrors", wes, "labels", labelsA(be.Labels))
		if be.WriteConcernError != nil {
			out = append(out, bson.E{Key: "writeConcernError", Value: D("code", be.WriteConcernError.Code)})
		}
		return out
	case errors.As(err, &we):
		var wes bson.A
		for _, w := range we.WriteErrors {
			wes = append(wes, D("index", w.Index, "code", w.Code, "message", w.Message))
		}
		out := D("kind", "write", "writeErrors", wes, "labels", labelsA(we.Labels))
		if we.WriteConcernError != nil {
			out = append(out, bson.E{Key: "writeConcernError", Value: D("code", we.WriteConcernError.Code)})
		}
		return out
	case errors.As(err, &ce):
		return D("kind", "command", "code", ce.Code, "name", ce.Name, "labels", labelsA(ce.Labels), "message", ce.Message)
	case errors.Is(err, mongo.ErrNoDocuments):
		return D("kind", "no-documents")
	default:
		return D("kind", "client", "message", err.Error())
	}
}

func labelsA(l []string) bson.A {
	c := append([]string(nil), l...)
	sort.Strings(c)
	out := bson.A{}
	for _, s := range c {
		out = append(out, s)
	}
	return out
}

// ---- state snapshot ----

// Snapshot captures everything left in the case's database: collections with their options, indexes and documents.
// Large collections are reduced to a count and a hash, so cases that create many documents must give them explicit
// _id values.
func Snapshot(e *Env) (bson.D, error) {
	specs, err := e.DB.ListCollectionSpecifications(e.Ctx, bson.D{})
	if err != nil {
		return nil, err
	}
	sort.Slice(specs, func(i, j int) bool { return specs[i].Name < specs[j].Name })
	out := bson.A{}
	for _, sp := range specs {
		if strings.HasPrefix(sp.Name, "system.") { // views are described by their own listCollections entry; Atlas users cannot read system.views
			continue
		}
		entry := D("name", sp.Name, "type", sp.Type)
		var opts bson.D
		if len(sp.Options) > 0 {
			_ = bson.Unmarshal(sp.Options, &opts)
		}
		entry = append(entry, bson.E{Key: "options", Value: opts})
		if sp.Type == "collection" || sp.Type == "timeseries" || sp.Type == "view" {
			if sp.Type == "view" {
				out = append(out, entry)
				continue
			}
			idx, err := e.Coll(sp.Name).Indexes().List(e.Ctx)
			ixs, err := All(e.Ctx, idx, err)
			if err != nil {
				return nil, fmt.Errorf("indexes of %s: %w", sp.Name, err)
			}
			sort.Slice(ixs, func(i, j int) bool {
				return Get(ixs[i].(bson.D), "name").(string) < Get(ixs[j].(bson.D), "name").(string)
			})
			entry = append(entry, bson.E{Key: "indexes", Value: ixs})
		}
		cur, err := e.Coll(sp.Name).Find(e.Ctx, bson.D{}, options.Find().SetSort(D("_id", 1)))
		if err != nil {
			return nil, fmt.Errorf("documents of %s: %w", sp.Name, err)
		}
		var docs bson.A
		var n int64
		h := sha256.New()
		for cur.Next(e.Ctx) {
			n++
			if n <= 300 {
				var d bson.D
				if err := cur.Decode(&d); err != nil {
					return nil, err
				}
				docs = append(docs, d)
			}
			h.Write(cur.Current)
		}
		if err := cur.Err(); err != nil {
			return nil, err
		}
		_ = cur.Close(e.Ctx)
		entry = append(entry, bson.E{Key: "count", Value: n})
		if n <= 300 {
			entry = append(entry, bson.E{Key: "docs", Value: docs})
		} else {
			entry = append(entry, bson.E{Key: "sha256", Value: fmt.Sprintf("%x", h.Sum(nil))})
		}
		out = append(out, entry)
	}
	return D("collections", out), nil
}
