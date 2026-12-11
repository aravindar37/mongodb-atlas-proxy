// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package main

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func init() {
	// ---------------- cursors ----------------
	add(Case{ID: "E01", Area: "cursor", Name: "1,000 documents in batches of 13", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 1000)
		cur, err := e.Coll("c").Find(e.Ctx, D(), options.Find().SetBatchSize(13).SetSort(D("_id", 1)))
		docs, err := All(e.Ctx, cur, err)
		return D("n", len(docs), "digest", digest(docs)), err
	}})
	add(Case{ID: "E02", Area: "cursor", Name: "killCursors, then getMore on the killed cursor", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 20)
		r, err := e.Cmd(D("find", "c", "batchSize", 2, "sort", D("_id", 1)))
		if err != nil {
			return nil, err
		}
		id, _ := Get(r, "cursor.id").(int64)
		k, kerr := e.Cmd(D("killCursors", "c", "cursors", A(id)))
		_, gerr := e.Cmd(D("getMore", id, "collection", "c"))
		return D("firstBatch", len(Get(r, "cursor.firstBatch").(bson.A)), "killed", len(Get(k, "cursorsKilled").(bson.A)), "killErr", ErrInfo(kerr), "getMore", ErrInfo(gerr)), nil
	}})
	add(Case{ID: "E03", Area: "cursor", Name: "getMore with a cursor id that never existed", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 3)
		_, err := e.Cmd(D("getMore", int64(1234567890123), "collection", "c"))
		return ErrInfo(err), nil
	}})
	add(Case{ID: "E04", Area: "cursor", Name: "40 cursors open at once on one client", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 200)
		var wg sync.WaitGroup
		var good, bad atomic.Int64
		for g := 0; g < 40; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cur, err := e.Coll("c").Find(e.Ctx, D(), options.Find().SetBatchSize(3).SetSort(D("_id", 1)))
				docs, err := All(e.Ctx, cur, err)
				if err == nil && len(docs) == 200 && digest(ids(docs)) == digest(ids(docs)) {
					good.Add(1)
				} else {
					bad.Add(1)
				}
			}()
		}
		wg.Wait()
		return D("good", good.Load(), "bad", bad.Load()), nil
	}})
	add(Case{ID: "E05", Area: "cursor", Name: "find with limit larger than batchSize (getMore with a remaining limit)", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 100)
		cur, err := e.Coll("c").Find(e.Ctx, D(), options.Find().SetBatchSize(4).SetLimit(27).SetSort(D("_id", 1)))
		docs, err := All(e.Ctx, cur, err)
		return D("n", len(docs), "last", ids(docs)[len(docs)-1]), err
	}})
	add(Case{ID: "E06", Area: "cursor", Name: "tailable awaitData cursor on a capped collection", Run: func(e *Env) (any, error) {
		if err := e.DB.CreateCollection(e.Ctx, "cap", options.CreateCollection().SetCapped(true).SetSizeInBytes(1<<16)); err != nil {
			return nil, err
		}
		_, _ = e.Coll("cap").InsertMany(e.Ctx, []any{D("_id", 1), D("_id", 2), D("_id", 3)})
		cur, err := e.Coll("cap").Find(e.Ctx, D(), options.Find().SetCursorType(options.TailableAwait).SetMaxAwaitTime(300*time.Millisecond).SetBatchSize(2))
		if err != nil {
			return nil, err
		}
		defer cur.Close(e.Ctx)
		var got bson.A
		for len(got) < 3 && cur.Next(e.Ctx) {
			var d bson.D
			_ = cur.Decode(&d)
			got = append(got, d)
		}
		go func() { time.Sleep(400 * time.Millisecond); _, _ = e.Coll("cap").InsertOne(e.Ctx, D("_id", 4)) }()
		waited := false
		ctx, cancel := withTimeout(e, 10*time.Second)
		defer cancel()
		if cur.Next(ctx) {
			var d bson.D
			_ = cur.Decode(&d)
			got = append(got, d)
			waited = true
		}
		return D("docs", got, "sawLateInsert", waited), nil
	}})
	add(Case{ID: "E07", Area: "cursor", Name: "change stream: insert, update, replace, delete", ReplSet: true, Run: func(e *Env) (any, error) {
		_, _ = e.Coll("c").InsertOne(e.Ctx, D("_id", 0))
		cs, err := e.Coll("c").Watch(e.Ctx, mongo.Pipeline{}, options.ChangeStream().SetMaxAwaitTime(300*time.Millisecond).SetFullDocument(options.UpdateLookup))
		if err != nil {
			return nil, err
		}
		defer cs.Close(e.Ctx)
		_, _ = e.Coll("c").InsertOne(e.Ctx, D("_id", 1, "a", 1))
		_, _ = e.Coll("c").UpdateOne(e.Ctx, D("_id", 1), D("$set", D("a", 2)))
		_, _ = e.Coll("c").ReplaceOne(e.Ctx, D("_id", 1), D("b", 1))
		_, _ = e.Coll("c").DeleteOne(e.Ctx, D("_id", 1))
		return drainChanges(e, cs, 4), nil
	}})
	add(Case{ID: "E08", Area: "cursor", Name: "change stream: resumeAfter a saved token, with a pipeline", ReplSet: true, Run: func(e *Env) (any, error) {
		cs, err := e.Coll("c").Watch(e.Ctx, mongo.Pipeline{}, options.ChangeStream().SetMaxAwaitTime(300*time.Millisecond))
		if err != nil {
			return nil, err
		}
		_, _ = e.Coll("c").InsertOne(e.Ctx, D("_id", 1))
		ok := false
		ctx, cancel := withTimeout(e, 10*time.Second)
		defer cancel()
		if cs.Next(ctx) {
			ok = true
		}
		token := cs.ResumeToken()
		_ = cs.Close(e.Ctx)
		_, _ = e.Coll("c").InsertMany(e.Ctx, []any{D("_id", 2, "k", "keep"), D("_id", 3, "k", "skip"), D("_id", 4, "k", "keep")})
		cs2, err := e.Coll("c").Watch(e.Ctx, mongo.Pipeline{D("$match", D("operationType", "insert", "fullDocument.k", D("$in", A("keep", "skip", nil))))},
			options.ChangeStream().SetResumeAfter(token).SetMaxAwaitTime(300*time.Millisecond))
		if err != nil {
			return nil, err
		}
		defer cs2.Close(e.Ctx)
		return D("firstSeen", ok, "afterResume", drainChanges(e, cs2, 3)), nil
	}})
	add(Case{ID: "E09", Area: "cursor", Name: "change stream on the database sees two collections", ReplSet: true, Run: func(e *Env) (any, error) {
		cs, err := e.DB.Watch(e.Ctx, mongo.Pipeline{D("$match", D("operationType", "insert"))}, options.ChangeStream().SetMaxAwaitTime(300*time.Millisecond))
		if err != nil {
			return nil, err
		}
		defer cs.Close(e.Ctx)
		_, _ = e.Coll("one").InsertOne(e.Ctx, D("_id", 1))
		_, _ = e.Coll("two").InsertOne(e.Ctx, D("_id", 2))
		return drainChanges(e, cs, 2), nil
	}})

	// ---------------- indexes ----------------
	add(Case{ID: "F01", Area: "index", Name: "createIndexes: compound, unique, partial, sparse, TTL, hashed, text, 2dsphere, wildcard, collation", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 10)
		models := []mongo.IndexModel{
			{Keys: D("grp", 1, "v", -1)},
			{Keys: D("name", 1), Options: options.Index().SetUnique(true)},
			{Keys: D("v", 1), Options: options.Index().SetName("partial_v").SetPartialFilterExpression(D("v", D("$gt", 3)))},
			{Keys: D("sp", 1), Options: options.Index().SetSparse(true)},
			{Keys: D("ttl", 1), Options: options.Index().SetExpireAfterSeconds(3600)},
			{Keys: D("score", "hashed")},
			{Keys: D("name", "text"), Options: options.Index().SetName("name_text").SetDefaultLanguage("english")},
			{Keys: D("loc", "2dsphere")},
			{Keys: D("$**", 1), Options: options.Index().SetName("wildcard_all")},
			{Keys: D("tags", 1), Options: options.Index().SetName("tags_ci").SetCollation(&options.Collation{Locale: "en", Strength: 2})},
		}
		names, err := e.Coll("c").Indexes().CreateMany(e.Ctx, models)
		sort.Strings(names)
		return D("names", names, "error", ErrInfo(err)), nil
	}})
	add(Case{ID: "F02", Area: "index", Name: "conflicting index definitions are rejected", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 3)
		_, _ = e.Coll("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("v", 1), Options: options.Index().SetName("same_name")})
		_, err1 := e.Coll("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("grp", 1), Options: options.Index().SetName("same_name")})
		_, err2 := e.Coll("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("v", 1), Options: options.Index().SetName("other_name")})
		_, err3 := e.Coll("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("v", "nonsense")})
		return A(ErrInfo(err1), ErrInfo(err2), ErrInfo(err3)), nil
	}})
	add(Case{ID: "F03", Area: "index", Name: "unique index build fails on duplicate data", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 10)
		_, err := e.Coll("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("grp", 1), Options: options.Index().SetUnique(true)})
		return ErrInfo(err), nil
	}})
	add(Case{ID: "F04", Area: "index", Name: "dropIndex, dropIndexes, and dropping _id", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 5)
		_, _ = e.Coll("c").Indexes().CreateMany(e.Ctx, []mongo.IndexModel{{Keys: D("a", 1)}, {Keys: D("b", 1)}, {Keys: D("c", 1)}})
		_, e1 := e.Coll("c").Indexes().DropOne(e.Ctx, "a_1")
		_, e2 := e.Coll("c").Indexes().DropOne(e.Ctx, "nope_1")
		_, e3 := e.Coll("c").Indexes().DropOne(e.Ctx, "_id_")
		_, e4 := e.Coll("c").Indexes().DropAll(e.Ctx)
		return A(ErrInfo(e1), ErrInfo(e2), ErrInfo(e3), ErrInfo(e4)), nil
	}})
	add(Case{ID: "F05", Area: "index", Name: "hide an index and change a TTL with collMod", MinVer: 4.4, Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 5)
		_, _ = e.Coll("c").Indexes().CreateMany(e.Ctx, []mongo.IndexModel{
			{Keys: D("a", 1)}, {Keys: D("t", 1), Options: options.Index().SetExpireAfterSeconds(100)}})
		r1, e1 := e.Cmd(D("collMod", "c", "index", D("name", "a_1", "hidden", true)))
		r2, e2 := e.Cmd(D("collMod", "c", "index", D("name", "t_1", "expireAfterSeconds", 500)))
		return D("hide", Pick(r1, "ok", "hidden_new"), "ttl", Pick(r2, "ok", "expireAfterSeconds_old", "expireAfterSeconds_new"), "errors", A(ErrInfo(e1), ErrInfo(e2))), nil
	}})
	add(Case{ID: "F06", Area: "index", Name: "queries use the index they should (explain plan stages)", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 200)
		_, _ = e.Coll("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("v", 1), Options: options.Index().SetName("v_1")})
		plan := func(filter bson.D) any {
			r, err := e.Cmd(D("explain", D("find", "c", "filter", filter), "verbosity", "queryPlanner"))
			if err != nil {
				return ErrInfo(err)
			}
			return stages(Get(r, "queryPlanner.winningPlan"))
		}
		return D("indexed", plan(D("v", D("$gt", 150))), "unindexed", plan(D("grp", 3))), nil
	}})
	add(Case{ID: "F07", Area: "index", Name: "text search", Run: func(e *Env) (any, error) {
		_, _ = e.Coll("c").InsertMany(e.Ctx, []any{D("_id", 1, "t", "coffee beans from kenya"), D("_id", 2, "t", "tea leaves"), D("_id", 3, "t", "kenya tea and coffee"), D("_id", 4, "t", "water")})
		if _, err := e.Coll("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("t", "text")}); err != nil {
			return nil, err
		}
		cur, err := e.Coll("c").Find(e.Ctx, D("$text", D("$search", "coffee kenya")), options.Find().SetSort(D("_id", 1)).SetProjection(D("_id", 1)))
		return All(e.Ctx, cur, err)
	}})
	add(Case{ID: "F08", Area: "index", Name: "geospatial queries on a 2dsphere index", Run: func(e *Env) (any, error) {
		pt := func(id int, lon, lat float64) bson.D {
			return D("_id", id, "loc", D("type", "Point", "coordinates", A(lon, lat)))
		}
		_, _ = e.Coll("c").InsertMany(e.Ctx, []any{pt(1, 0, 0), pt(2, 0.01, 0.01), pt(3, 1, 1), pt(4, 10, 10)})
		if _, err := e.Coll("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("loc", "2dsphere")}); err != nil {
			return nil, err
		}
		near, err := e.Coll("c").Find(e.Ctx, D("loc", D("$near", D("$geometry", D("type", "Point", "coordinates", A(0, 0)), "$maxDistance", 200000))), options.Find().SetProjection(D("_id", 1)))
		a, err := All(e.Ctx, near, err)
		within, err2 := e.Coll("c").Find(e.Ctx, D("loc", D("$geoWithin", D("$centerSphere", A(A(0, 0), 0.0002)))), options.Find().SetSort(D("_id", 1)).SetProjection(D("_id", 1)))
		b, err2 := All(e.Ctx, within, err2)
		return D("near", a, "within", b, "errors", A(ErrInfo(err), ErrInfo(err2))), nil
	}})
	add(Case{ID: "F09", Area: "index", Name: "listIndexes with a small batch size (getMore)", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 3)
		var m []mongo.IndexModel
		for i := 0; i < 8; i++ {
			m = append(m, mongo.IndexModel{Keys: D(fmt.Sprintf("f%d", i), 1)})
		}
		_, _ = e.Coll("c").Indexes().CreateMany(e.Ctx, m)
		cur, err := e.Coll("c").Indexes().List(e.Ctx, options.ListIndexes().SetBatchSize(2))
		docs, err := All(e.Ctx, cur, err)
		var names []string
		for _, d := range docs {
			names = append(names, Get(d.(bson.D), "name").(string))
		}
		sort.Strings(names)
		return D("names", names), err
	}})

	// ---------------- collections and databases ----------------
	add(Case{ID: "G01", Area: "ddl", Name: "validators: reject, bypass, collMod", Run: func(e *Env) (any, error) {
		v := D("$jsonSchema", D("bsonType", "object", "required", A("name"), "properties", D("name", D("bsonType", "string"), "age", D("bsonType", "int", "minimum", 0))))
		if err := e.DB.CreateCollection(e.Ctx, "people", options.CreateCollection().SetValidator(v).SetValidationAction("error").SetValidationLevel("strict")); err != nil {
			return nil, err
		}
		c := e.Coll("people")
		a := res(c.InsertOne(e.Ctx, D("_id", 1, "name", "ann", "age", 30)))
		b := res(c.InsertOne(e.Ctx, D("_id", 2, "name", 5)))
		bypass := res(c.InsertOne(e.Ctx, D("_id", 3, "name", 5), options.InsertOne().SetBypassDocumentValidation(true)))
		upd := res(c.UpdateOne(e.Ctx, D("_id", 1), D("$set", D("age", -4))))
		_, err := e.Cmd(D("collMod", "people", "validator", D("$jsonSchema", D("bsonType", "object", "required", A("email"))), "validationLevel", "moderate"))
		after := res(c.InsertOne(e.Ctx, D("_id", 4, "name", "bob")))
		return D("valid", a, "invalid", b, "bypass", bypass, "invalidUpdate", upd, "collMod", ErrInfo(err), "afterCollMod", after), nil
	}})
	add(Case{ID: "G02", Area: "ddl", Name: "capped collection evicts the oldest documents", Run: func(e *Env) (any, error) {
		if err := e.DB.CreateCollection(e.Ctx, "cap", options.CreateCollection().SetCapped(true).SetSizeInBytes(4096).SetMaxDocuments(5)); err != nil {
			return nil, err
		}
		for i := 0; i < 12; i++ {
			if _, err := e.Coll("cap").InsertOne(e.Ctx, D("_id", i)); err != nil {
				return nil, err
			}
		}
		cur, err := e.Coll("cap").Find(e.Ctx, D(), options.Find().SetSort(D("$natural", -1)))
		docs, err := All(e.Ctx, cur, err)
		del := res(e.Coll("cap").DeleteOne(e.Ctx, D("_id", 10)))
		return D("remaining", docs, "deleteOnCapped", del), err
	}})
	add(Case{ID: "G03", Area: "ddl", Name: "views: query, write attempt, collMod, drop", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 20)
		if err := e.DB.CreateView(e.Ctx, "v", "c", mongo.Pipeline{D("$match", D("grp", 1)), D("$project", D("v", 1))}); err != nil {
			return nil, err
		}
		cur, err := e.Coll("v").Find(e.Ctx, D("v", D("$gt", 5)), options.Find().SetSort(D("_id", 1)))
		docs, err := All(e.Ctx, cur, err)
		w := res(e.Coll("v").InsertOne(e.Ctx, D("_id", 1)))
		_, mod := e.Cmd(D("collMod", "v", "viewOn", "c", "pipeline", A(D("$match", D("grp", 2)))))
		cur2, err2 := e.Coll("v").Find(e.Ctx, D(), options.Find().SetSort(D("_id", 1)).SetLimit(2))
		docs2, err2 := All(e.Ctx, cur2, err2)
		drop := e.Coll("v").Drop(e.Ctx)
		return D("docs", docs, "err", ErrInfo(err), "insertIntoView", w, "collMod", ErrInfo(mod), "afterMod", docs2, "err2", ErrInfo(err2), "drop", ErrInfo(drop)), nil
	}})
	add(Case{ID: "G04", Area: "ddl", Name: "renameCollection with dropTarget", Run: func(e *Env) (any, error) {
		_ = e.Seed("a", 5)
		_ = e.Seed("b", 2)
		_, _ = e.Coll("a").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("v", 1)})
		n := e.DB.Name()
		_, err1 := e.CmdOn(e.Admin(), D("renameCollection", n+".a", "to", n+".b"))
		r2, err2 := e.CmdOn(e.Admin(), D("renameCollection", n+".a", "to", n+".b", "dropTarget", true))
		_, err3 := e.CmdOn(e.Admin(), D("renameCollection", n+".zzz", "to", n+".y"))
		return D("toExisting", ErrInfo(err1), "dropTarget", Pick(r2, "ok"), "e2", ErrInfo(err2), "missingSource", ErrInfo(err3)), nil
	}})
	add(Case{ID: "G05", Area: "ddl", Name: "drop a collection, drop it again, create an existing one", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 3)
		r1, e1 := e.Cmd(D("drop", "c"))
		_, e2 := e.Cmd(D("drop", "c"))
		_ = e.Seed("d", 1)
		e3 := e.DB.CreateCollection(e.Ctx, "d")
		return D("first", Pick(r1, "ok"), "e1", ErrInfo(e1), "again", ErrInfo(e2), "createExisting", ErrInfo(e3)), nil
	}})
	add(Case{ID: "G06", Area: "ddl", Name: "dropDatabase, then use the database again", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 3)
		r, err := e.Cmd(D("dropDatabase", 1))
		names, err2 := e.DB.ListCollectionNames(e.Ctx, D())
		_ = e.Seed("again", 2)
		cnt, _ := e.Coll("again").CountDocuments(e.Ctx, D())
		return D("drop", Pick(r, "ok"), "err", ErrInfo(err), "collectionsAfter", len(names), "err2", ErrInfo(err2), "afterRecreate", cnt), nil
	}})
	add(Case{ID: "G07", Area: "ddl", Name: "time series collection", MinVer: 5.0, NoSnap: true /* unpacked measurements come back with a varying field order */, Run: func(e *Env) (any, error) {
		ts := options.CreateCollection().SetTimeSeriesOptions(options.TimeSeries().SetTimeField("t").SetMetaField("m").SetGranularity("seconds"))
		if err := e.DB.CreateCollection(e.Ctx, "ts", ts); err != nil {
			return nil, err
		}
		base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		var docs []any
		for i := 0; i < 6; i++ {
			docs = append(docs, D("t", base.Add(time.Duration(i)*time.Minute), "m", D("sensor", i%2), "temp", 20+i))
		}
		_, err := e.Coll("ts").InsertMany(e.Ctx, docs)
		cur, err2 := e.Coll("ts").Find(e.Ctx, D("m.sensor", 1), options.Find().SetSort(D("t", 1)).SetProjection(D("_id", 0)))
		out, err2 := All(e.Ctx, cur, err2)
		cur3, err3 := e.Coll("ts").Aggregate(e.Ctx, mongo.Pipeline{D("$group", D("_id", "$m.sensor", "avg", D("$avg", "$temp"))), D("$sort", D("_id", 1))})
		g, err3 := All(e.Ctx, cur3, err3)
		return D("readings", out, "avg", g, "errors", A(ErrInfo(err), ErrInfo(err2), ErrInfo(err3))), nil
	}})
	add(Case{ID: "G08", Area: "ddl", Name: "collection with a default collation", Run: func(e *Env) (any, error) {
		if err := e.DB.CreateCollection(e.Ctx, "ci", options.CreateCollection().SetCollation(&options.Collation{Locale: "en", Strength: 2})); err != nil {
			return nil, err
		}
		_, _ = e.Coll("ci").InsertMany(e.Ctx, []any{D("_id", 1, "s", "Apple"), D("_id", 2, "s", "apple"), D("_id", 3, "s", "pear")})
		cur, err := e.Coll("ci").Find(e.Ctx, D("s", "APPLE"), options.Find().SetSort(D("_id", 1)))
		return All(e.Ctx, cur, err)
	}})
	add(Case{ID: "G09", Area: "ddl", Name: "clustered collection", MinVer: 5.3, Run: func(e *Env) (any, error) {
		if err := e.DB.CreateCollection(e.Ctx, "cl", options.CreateCollection().SetClusteredIndex(D("key", D("_id", 1), "unique", true))); err != nil {
			return nil, err
		}
		_, _ = e.Coll("cl").InsertMany(e.Ctx, []any{D("_id", 3), D("_id", 1), D("_id", 2)})
		cur, err := e.Coll("cl").Find(e.Ctx, D("_id", D("$gte", 2)))
		return All(e.Ctx, cur, err)
	}})
	add(Case{ID: "G10", Area: "ddl", Name: "collection names with dots, unicode and at the length limit", Run: func(e *Env) (any, error) {
		out := bson.A{}
		for _, name := range []string{"a.b.c", "ünï-çødé", "emoji-🍎", string(make([]byte, 0)) + fmt.Sprintf("%0100d", 7)} {
			out = append(out, D("name", name, "insert", res(e.Coll(name).InsertOne(e.Ctx, D("_id", 1)))))
		}
		out = append(out, D("name", "system.bad", "insert", res(e.Coll("system.bad").InsertOne(e.Ctx, D("_id", 1)))))
		return out, nil
	}})
}

func drainChanges(e *Env, cs *mongo.ChangeStream, want int) bson.A {
	out := bson.A{}
	ctx, cancel := withTimeout(e, 15*time.Second)
	defer cancel()
	for len(out) < want && cs.Next(ctx) {
		var ev bson.D
		if err := cs.Decode(&ev); err != nil {
			out = append(out, D("decodeError", err.Error()))
			break
		}
		out = append(out, Pick(ev, "operationType", "ns", "documentKey", "fullDocument", "updateDescription"))
	}
	if len(out) < want {
		out = append(out, D("missing", want-len(out), "err", ErrInfo(cs.Err())))
	}
	return out
}
