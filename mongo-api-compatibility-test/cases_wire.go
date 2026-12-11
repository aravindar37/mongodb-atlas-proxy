// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package main

import (
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
)

// Features a driver only uses when the server's reported wire version is high enough. The proxy answers the
// handshake itself, so these show whether the version it reports hides features that the real server has.
func init() {
	wire := func(id, name string, minVer float64, replSet bool, f func(e *Env) (any, error)) {
		add(Case{ID: id, Area: "wire-version", Name: name, MinVer: minVer, ReplSet: replSet, Run: f})
	}
	wire("W01", "deleteMany and deleteOne with hint (wire version 9)", 4.4, false, func(e *Env) (any, error) {
		_ = e.Seed("c", 20)
		_, _ = e.Coll("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("grp", 1), Options: options.Index().SetName("grp_1")})
		a := res(e.Coll("c").DeleteMany(e.Ctx, D("grp", 1), options.Delete().SetHint("grp_1")))
		b := res(e.Coll("c").DeleteOne(e.Ctx, D("grp", 2), options.Delete().SetHint("grp_1")))
		return A(a, b), nil
	})
	wire("W02", "findOneAndUpdate / findOneAndDelete with hint (wire version 9)", 4.4, false, func(e *Env) (any, error) {
		_ = e.Seed("c", 20)
		_, _ = e.Coll("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("grp", 1), Options: options.Index().SetName("grp_1")})
		a := one(e.Coll("c").FindOneAndUpdate(e.Ctx, D("grp", 1), D("$set", D("x", 1)), options.FindOneAndUpdate().SetHint("grp_1").SetSort(D("_id", 1))))
		b := one(e.Coll("c").FindOneAndDelete(e.Ctx, D("grp", 2), options.FindOneAndDelete().SetHint("grp_1").SetSort(D("_id", 1))))
		return A(a, b), nil
	})
	wire("W03", "find and aggregate with let variables (wire version 13)", 5.0, false, func(e *Env) (any, error) {
		_ = e.Seed("c", 20)
		cur, err := e.Coll("c").Find(e.Ctx, D("$expr", D("$gt", A("$v", "$$min"))), options.Find().SetLet(D("min", 15)).SetSort(D("_id", 1)).SetProjection(D("_id", 1)))
		f, err := All(e.Ctx, cur, err)
		cur2, err2 := e.Coll("c").Aggregate(e.Ctx, mongo.Pipeline{D("$match", D("$expr", D("$lt", A("$v", "$$max")))), D("$count", "n")}, options.Aggregate().SetLet(D("max", 4)))
		a, err2 := All(e.Ctx, cur2, err2)
		return D("find", f, "findErr", ErrInfo(err), "aggregate", a, "aggErr", ErrInfo(err2)), nil
	})
	wire("W04", "update and delete with let variables (wire version 13)", 5.0, false, func(e *Env) (any, error) {
		_ = e.Seed("c", 20)
		a := res(e.Coll("c").UpdateMany(e.Ctx, D("$expr", D("$eq", A("$grp", "$$g"))), D("$set", D("hit", true)), options.Update().SetLet(D("g", 3))))
		b := res(e.Coll("c").DeleteMany(e.Ctx, D("$expr", D("$eq", A("$grp", "$$g"))), options.Delete().SetLet(D("g", 4))))
		return A(a, b), nil
	})
	wire("W05", "snapshot session reads a consistent view (wire version 13)", 5.0, true, func(e *Env) (any, error) {
		_ = e.Seed("c", 10)
		time.Sleep(1500 * time.Millisecond) // a snapshot read sees data up to the majority commit point; let it catch up
		s, err := e.C.StartSession(options.Session().SetSnapshot(true))
		if err != nil {
			return D("startSession", ErrInfo(err)), nil
		}
		defer s.EndSession(e.Ctx)
		sc := mongo.NewSessionContext(e.Ctx, s)
		n1, e1 := e.Coll("c").CountDocuments(sc, D())
		_, _ = e.Coll("c").InsertOne(e.Ctx, D("_id", 500))
		time.Sleep(200 * time.Millisecond)
		n2, e2 := e.Coll("c").CountDocuments(sc, D())
		n3, _ := e.Coll("c").CountDocuments(e.Ctx, D())
		return D("first", n1, "second", n2, "outside", n3, "errors", A(ErrInfo(e1), ErrInfo(e2))), nil
	})
	wire("W06", "change stream with fullDocumentBeforeChange and expanded events (wire version 17)", 6.0, true, func(e *Env) (any, error) {
		if err := e.DB.CreateCollection(e.Ctx, "c", options.CreateCollection().SetChangeStreamPreAndPostImages(bson.D{{Key: "enabled", Value: true}})); err != nil {
			return D("create", ErrInfo(err)), nil
		}
		_, _ = e.Coll("c").InsertOne(e.Ctx, D("_id", 1, "a", 1))
		cs, err := e.Coll("c").Watch(e.Ctx, mongo.Pipeline{}, options.ChangeStream().SetFullDocumentBeforeChange(options.WhenAvailable).SetFullDocument(options.WhenAvailable).SetShowExpandedEvents(true).SetMaxAwaitTime(300*time.Millisecond))
		if err != nil {
			return D("watch", ErrInfo(err)), nil
		}
		defer cs.Close(e.Ctx)
		_, _ = e.Coll("c").UpdateOne(e.Ctx, D("_id", 1), D("$set", D("a", 2)))
		return drainChangesFields(e, cs, 1, "operationType", "fullDocumentBeforeChange", "fullDocument"), nil
	})
	wire("W07", "db.aggregate with $documents (wire version 14)", 5.1, false, func(e *Env) (any, error) {
		cur, err := e.DB.Aggregate(e.Ctx, mongo.Pipeline{D("$documents", A(D("a", 1), D("a", 2))), D("$addFields", D("b", D("$add", A("$a", 10))))})
		return All(e.Ctx, cur, err)
	})
	wire("W08", "aggregate with readConcern snapshot outside a transaction", 5.0, true, func(e *Env) (any, error) {
		_ = e.Seed("c", 10)
		c := e.CollWith("c", options.Collection().SetReadConcern(readconcern.Snapshot()))
		cur, err := c.Aggregate(e.Ctx, mongo.Pipeline{D("$count", "n")})
		return All(e.Ctx, cur, err)
	})
}

func drainChangesFields(e *Env, cs *mongo.ChangeStream, want int, fields ...string) bson.A {
	out := bson.A{}
	ctx, cancel := withTimeout(e, 15*time.Second)
	defer cancel()
	for len(out) < want && cs.Next(ctx) {
		var ev bson.D
		if err := cs.Decode(&ev); err != nil {
			return append(out, D("decodeError", err.Error()))
		}
		out = append(out, Pick(ev, fields...))
	}
	if len(out) < want {
		out = append(out, D("missing", want-len(out), "err", ErrInfo(cs.Err())))
	}
	return out
}
