// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"math"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/gridfs"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/readpref"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

func init() {
	// ---------------- sessions, read preference, concerns ----------------
	add(Case{ID: "I01", Area: "session", Name: "100 operations in one explicit session; cluster time advances", Run: func(e *Env) (any, error) {
		s, err := e.C.StartSession()
		if err != nil {
			return nil, err
		}
		defer s.EndSession(e.Ctx)
		sc := mongo.NewSessionContext(e.Ctx, s)
		for i := 0; i < 100; i++ {
			if _, err := e.Coll("c").InsertOne(sc, D("_id", i)); err != nil {
				return nil, err
			}
		}
		n, err := e.Coll("c").CountDocuments(sc, D())
		return D("count", n, "hasClusterTime", s.ClusterTime() != nil, "hasOperationTime", s.OperationTime() != nil), err
	}})
	add(Case{ID: "I02", Area: "session", Name: "read preference modes on find (data replicated to every member first)", MinNodes: 2, Run: func(e *Env) (any, error) {
		all := e.CollWith("c", options.Collection().SetWriteConcern(writeconcern.New(writeconcern.W(e.Caps.Nodes))))
		docs := make([]any, 20)
		for i := range docs {
			docs[i] = seedDoc(i)
		}
		if _, err := all.InsertMany(e.Ctx, docs); err != nil {
			return nil, err
		}
		out := bson.A{}
		modes := map[string]*readpref.ReadPref{"primary": readpref.Primary(), "primaryPreferred": readpref.PrimaryPreferred(), "secondary": readpref.Secondary(), "secondaryPreferred": readpref.SecondaryPreferred(), "nearest": readpref.Nearest()}
		for _, name := range sortedKeys(modes) {
			c := e.CollWith("c", options.Collection().SetReadPreference(modes[name]))
			n, err := c.CountDocuments(e.Ctx, D("grp", 1))
			out = append(out, D("mode", name, "count", n, "err", ErrInfo(err)))
		}
		return out, nil
	}})
	add(Case{ID: "I07", Area: "session", Name: "a secondary read preference is served by a secondary", MinNodes: 2,
		Known: "the proxy answers this hello probe as the primary, so the probe cannot show which member serves a read; routing of reads to secondaries is covered by the replica set tests of the proxy",
		Run: func(e *Env) (any, error) {
			out := bson.A{}
			for _, m := range []struct {
				name string
				rp   *readpref.ReadPref
			}{{"primary", readpref.Primary()}, {"secondary", readpref.Secondary()}, {"secondaryPreferred", readpref.SecondaryPreferred()}} {
				var r bson.D
				err := e.DB.RunCommand(e.Ctx, D("hello", 1), options.RunCmd().SetReadPreference(m.rp)).Decode(&r)
				out = append(out, D("mode", m.name, "servedByPrimary", Get(r, "isWritablePrimary"), "err", ErrInfo(err)))
			}
			return out, nil
		}})
	add(Case{ID: "I03", Area: "session", Name: "read concern levels on find", ReplSet: true, Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 10)
		out := bson.A{}
		levels := map[string]*readconcern.ReadConcern{"local": readconcern.Local(), "available": readconcern.Available(), "majority": readconcern.Majority(), "linearizable": readconcern.Linearizable(), "snapshot": readconcern.Snapshot()}
		for _, name := range sortedKeys(levels) {
			c := e.CollWith("c", options.Collection().SetReadConcern(levels[name]))
			cur, err := c.Find(e.Ctx, D("grp", 1), options.Find().SetSort(D("_id", 1)))
			docs, err := All(e.Ctx, cur, err)
			out = append(out, D("level", name, "n", len(docs), "err", ErrInfo(err)))
		}
		return out, nil
	}})
	add(Case{ID: "I04", Area: "session", Name: "client with retryWrites on and off", ReplSet: true, Run: func(e *Env) (any, error) {
		out := bson.A{}
		for i, rw := range []bool{true, false} {
			c, err := e.NewClient(func(o *options.ClientOptions) { o.SetRetryWrites(rw).SetRetryReads(rw) })
			if err != nil {
				return nil, err
			}
			coll := c.Database(e.DB.Name()).Collection("c")
			a := res(coll.InsertOne(e.Ctx, D("_id", i)))
			b := res(coll.UpdateOne(e.Ctx, D("_id", i), D("$set", D("x", 1))))
			_ = c.Disconnect(e.Ctx)
			out = append(out, D("retryWrites", rw, "insert", a, "update", b))
		}
		return out, nil
	}})
	add(Case{ID: "I05", Area: "session", Name: "200 sessions started and ended in a row", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 1)
		fails := 0
		for i := 0; i < 200; i++ {
			s, err := e.C.StartSession()
			if err != nil {
				fails++
				continue
			}
			if _, err := e.Coll("c").CountDocuments(mongo.NewSessionContext(e.Ctx, s), D()); err != nil {
				fails++
			}
			s.EndSession(e.Ctx)
		}
		return D("failures", fails), nil
	}})
	add(Case{ID: "I06", Area: "session", Name: "causal consistency: read your write with secondaryPreferred", ReplSet: true, Run: func(e *Env) (any, error) {
		s, err := e.C.StartSession(options.Session().SetCausalConsistency(true))
		if err != nil {
			return nil, err
		}
		defer s.EndSession(e.Ctx)
		sc := mongo.NewSessionContext(e.Ctx, s)
		c := e.CollWith("c", options.Collection().SetReadPreference(readpref.SecondaryPreferred()).SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.Majority()))
		missed := 0
		for i := 0; i < 30; i++ {
			if _, err := c.InsertOne(sc, D("_id", i)); err != nil {
				return nil, err
			}
			n, err := c.CountDocuments(sc, D("_id", i))
			if err != nil || n != 1 {
				missed++
			}
		}
		return D("readsThatMissedTheirWrite", missed), nil
	}})

	// ---------------- BSON types ----------------
	oid := primitive.ObjectID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	dec, _ := primitive.ParseDecimal128("1234567890.123456789")
	add(Case{ID: "J01", Area: "types", Name: "every BSON type survives a round trip", Run: func(e *Env) (any, error) {
		doc := bson.D{{Key: "_id", Value: 1},
			{Key: "double", Value: 3.14159}, {Key: "nan", Value: math.NaN()}, {Key: "negZero", Value: math.Copysign(0, -1)}, {Key: "inf", Value: math.Inf(-1)},
			{Key: "string", Value: "héllo ✓ 🍎 \u0000 end"}, {Key: "empty", Value: ""},
			{Key: "doc", Value: D("a", 1, "b", A(1, "x", D("deep", true)))}, {Key: "array", Value: A(1, "two", 3.0, nil)},
			{Key: "bin0", Value: primitive.Binary{Subtype: 0, Data: []byte{1, 2, 3}}},
			{Key: "bin4", Value: primitive.Binary{Subtype: 4, Data: []byte("0123456789abcdef")}},
			{Key: "bin128", Value: primitive.Binary{Subtype: 128, Data: []byte{9, 9}}},
			{Key: "oid", Value: oid}, {Key: "true", Value: true}, {Key: "false", Value: false},
			{Key: "dateOld", Value: primitive.NewDateTimeFromTime(time.Date(1960, 5, 4, 3, 2, 1, 0, time.UTC))},
			{Key: "dateFar", Value: primitive.NewDateTimeFromTime(time.Date(2200, 1, 1, 0, 0, 0, 0, time.UTC))},
			{Key: "null", Value: nil}, {Key: "regex", Value: primitive.Regex{Pattern: "^a.*b$", Options: "im"}},
			{Key: "js", Value: primitive.JavaScript("function(){return 1}")},
			{Key: "jsScope", Value: primitive.CodeWithScope{Code: "x+1", Scope: D("x", 1)}},
			{Key: "int32", Value: int32(7)}, {Key: "int64", Value: int64(1) << 40}, {Key: "ts", Value: primitive.Timestamp{T: 1700000000, I: 5}},
			{Key: "decimal", Value: dec}, {Key: "min", Value: primitive.MinKey{}}, {Key: "max", Value: primitive.MaxKey{}},
			{Key: "undefined", Value: primitive.Undefined{}}, {Key: "symbol", Value: primitive.Symbol("sym")},
			{Key: "dbPointer", Value: primitive.DBPointer{DB: "d.c", Pointer: oid}}}
		ir := res(e.Coll("c").InsertOne(e.Ctx, doc))
		return D("insert", ir, "read", one(e.Coll("c").FindOne(e.Ctx, D("_id", 1)))), nil
	}})
	add(Case{ID: "J02", Area: "types", Name: "sort order across BSON types", Run: func(e *Env) (any, error) {
		vals := []any{nil, int32(3), 2.5, int64(10), dec, "str", "Str", D("k", 1), A(1), primitive.Binary{Data: []byte{1}}, oid, true, false,
			primitive.NewDateTimeFromTime(time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)), primitive.Timestamp{T: 5, I: 1}, primitive.Regex{Pattern: "a"}, primitive.MinKey{}, primitive.MaxKey{}}
		var docs []any
		for i, v := range vals {
			docs = append(docs, D("_id", i, "x", v))
		}
		if _, err := e.Coll("c").InsertMany(e.Ctx, docs); err != nil {
			return nil, err
		}
		asc, err := e.Coll("c").Find(e.Ctx, D(), options.Find().SetSort(D("x", 1, "_id", 1)).SetProjection(D("_id", 1)))
		a, err := All(e.Ctx, asc, err)
		desc, err2 := e.Coll("c").Find(e.Ctx, D(), options.Find().SetSort(D("x", -1, "_id", 1)).SetProjection(D("_id", 1)))
		d, err2 := All(e.Ctx, desc, err2)
		num, err3 := e.Coll("c").Find(e.Ctx, D("x", D("$gt", 2)), options.Find().SetSort(D("_id", 1)).SetProjection(D("_id", 1)))
		n, err3 := All(e.Ctx, num, err3)
		return D("asc", ids(a), "desc", ids(d), "greaterThan2", ids(n), "errors", A(ErrInfo(err), ErrInfo(err2), ErrInfo(err3))), nil
	}})
	add(Case{ID: "J03", Area: "types", Name: "numeric expressions: overflow to long, decimal, conversions", Run: func(e *Env) (any, error) {
		_, _ = e.Coll("c").InsertOne(e.Ctx, D("_id", 1, "i", int32(math.MaxInt32), "l", int64(math.MaxInt64-1), "d", 0.1, "dec", dec, "s", "42"))
		cur, err := e.Coll("c").Aggregate(e.Ctx, mongo.Pipeline{D("$project", D("_id", 0,
			"intPlus", D("$add", A("$i", 1)), "longPlus", D("$add", A("$l", 1)), "longOverflow", D("$add", A("$l", 5)),
			"dblSum", D("$add", A("$d", 0.2)), "decMul", D("$multiply", A("$dec", 2)), "round", D("$round", A(D("$toDouble", "$dec"), 3)),
			"toInt", D("$toInt", "$s"), "div", D("$divide", A(1, 3)), "mod", D("$mod", A(-7, 3)), "trunc", D("$trunc", A(-3.7, 0)),
			"types", A(D("$type", "$i"), D("$type", "$l"), D("$type", "$d"), D("$type", "$dec"))))})
		return All(e.Ctx, cur, err)
	}})
	add(Case{ID: "J04", Area: "types", Name: "unicode strings, regex and locale-aware sort", Run: func(e *Env) (any, error) {
		words := []string{"zebra", "Äpfel", "apple", "éclair", "Eclair", "ñandú", "nandu", "日本語", "🍎", "Zürich", "zurich"}
		var docs []any
		for i, w := range words {
			docs = append(docs, D("_id", i, "w", w))
		}
		_, _ = e.Coll("c").InsertMany(e.Ctx, docs)
		sorted := func(loc string) bson.A {
			cur, err := e.Coll("c").Find(e.Ctx, D(), options.Find().SetSort(D("w", 1)).SetProjection(D("_id", 1)).SetCollation(&options.Collation{Locale: loc, Strength: 2}))
			d, _ := All(e.Ctx, cur, err)
			return ids(d)
		}
		rx, err := e.Coll("c").Find(e.Ctx, D("w", D("$regex", "^\\p{Lu}", "$options", "u")), options.Find().SetSort(D("_id", 1)).SetProjection(D("_id", 1)))
		r, err := All(e.Ctx, rx, err)
		return D("en", sorted("en"), "de", sorted("de"), "sv", sorted("sv"), "fr", sorted("fr"), "regex", ids(r), "err", ErrInfo(err)), nil
	}})
	add(Case{ID: "J05", Area: "types", Name: "field order is preserved", Run: func(e *Env) (any, error) {
		_, _ = e.Coll("c").InsertOne(e.Ctx, D("_id", 1, "z", 1, "a", 2, "m", D("y", 1, "b", 2)))
		_, _ = e.Coll("c").UpdateOne(e.Ctx, D("_id", 1), D("$set", D("zz", 1, "m.c", 3)))
		return one(e.Coll("c").FindOne(e.Ctx, D("_id", 1))), nil
	}})
	add(Case{ID: "J06", Area: "types", Name: "a document with a 100,000-element array", Run: func(e *Env) (any, error) {
		arr := make(bson.A, 100000)
		for i := range arr {
			arr[i] = i
		}
		_, _ = e.Coll("c").InsertOne(e.Ctx, D("_id", 1, "a", arr))
		var out struct{ A []int32 }
		err := e.Coll("c").FindOne(e.Ctx, D("_id", 1), options.FindOne().SetProjection(D("a", D("$slice", A(1000, 5))))).Decode(&out)
		cur, err2 := e.Coll("c").Aggregate(e.Ctx, mongo.Pipeline{D("$project", D("n", D("$size", "$a"), "_id", 0))})
		n, err2 := All(e.Ctx, cur, err2)
		return D("slice", out.A, "size", n, "errors", A(ErrInfo(err), ErrInfo(err2))), nil
	}, NoSnap: true})
	add(Case{ID: "J07", Area: "types", Name: "null, missing, empty values and $exists / $type queries", Run: func(e *Env) (any, error) {
		_, _ = e.Coll("c").InsertMany(e.Ctx, []any{D("_id", 1), D("_id", 2, "a", nil), D("_id", 3, "a", A()), D("_id", 4, "a", ""), D("_id", 5, "a", D()), D("_id", 6, "a", A(nil)), D("_id", 7, "a", 0)})
		q := func(f bson.D) any {
			cur, err := e.Coll("c").Find(e.Ctx, f, options.Find().SetSort(D("_id", 1)).SetProjection(D("_id", 1)))
			d, _ := All(e.Ctx, cur, err)
			return ids(d)
		}
		return D("isNull", q(D("a", nil)), "exists", q(D("a", D("$exists", true))), "missing", q(D("a", D("$exists", false))), "typeArray", q(D("a", D("$type", "array"))),
			"typeNull", q(D("a", D("$type", 10))), "sizeZero", q(D("a", D("$size", 0))), "eqEmptyString", q(D("a", "")), "eqEmptyDoc", q(D("a", D()))), nil
	}})
	add(Case{ID: "J08", Area: "types", Name: "numeric widths are kept (int32, int64, double)", Run: func(e *Env) (any, error) {
		_, _ = e.Coll("c").InsertMany(e.Ctx, []any{D("_id", 1, "n", int32(1)), D("_id", 2, "n", int64(1)), D("_id", 3, "n", 1.0)})
		_, _ = e.Coll("c").UpdateOne(e.Ctx, D("_id", 1), D("$inc", D("n", int32(math.MaxInt32))))
		_, _ = e.Coll("c").UpdateOne(e.Ctx, D("_id", 2), D("$inc", D("n", 1.5)))
		cur, err := e.Coll("c").Aggregate(e.Ctx, mongo.Pipeline{D("$project", D("n", 1, "t", D("$type", "$n"))), D("$sort", D("_id", 1))})
		docs, err := All(e.Ctx, cur, err)
		cnt := func(t string) int64 { n, _ := e.Coll("c").CountDocuments(e.Ctx, D("n", D("$type", t))); return n }
		return D("docs", docs, "int", cnt("int"), "long", cnt("long"), "double", cnt("double"), "number", cnt("number")), err
	}})

	// ---------------- protocol and connection behaviour ----------------
	add(Case{ID: "K01", Area: "protocol", Name: "client with snappy, zlib and zstd compression enabled", Run: func(e *Env) (any, error) {
		c, err := e.NewClient(func(o *options.ClientOptions) { o.SetCompressors([]string{"snappy", "zlib", "zstd"}) })
		if err != nil {
			return nil, err
		}
		defer c.Disconnect(e.Ctx)
		coll := c.Database(e.DB.Name()).Collection("c")
		docs := make([]any, 500)
		for i := range docs {
			docs[i] = D("_id", i, "pad", strings.Repeat("compressible ", 50))
		}
		_, ierr := coll.InsertMany(e.Ctx, docs)
		cur, err := coll.Find(e.Ctx, D(), options.Find().SetSort(D("_id", 1)).SetBatchSize(100))
		out, err := All(e.Ctx, cur, err)
		return D("insert", ErrInfo(ierr), "n", len(out), "digest", digest(out), "err", ErrInfo(err)), nil
	}})
	add(Case{ID: "K02", Area: "protocol", Name: "Stable API v1 strict: allowed and disallowed commands", Run: func(e *Env) (any, error) {
		c, err := e.NewClient(func(o *options.ClientOptions) {
			o.SetServerAPIOptions(options.ServerAPI(options.ServerAPIVersion1).SetStrict(true))
		})
		if err != nil {
			return nil, err
		}
		defer c.Disconnect(e.Ctx)
		coll := c.Database(e.DB.Name()).Collection("c")
		a := res(coll.InsertOne(e.Ctx, D("_id", 1)))
		cur, ferr := coll.Find(e.Ctx, D())
		docs, ferr := All(e.Ctx, cur, ferr)
		_, cerr := c.Database(e.DB.Name()).Collection("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("v", 1)})
		var out bson.D
		serr := c.Database("admin").RunCommand(e.Ctx, D("serverStatus", 1)).Decode(&out)
		return D("insert", a, "find", docs, "findErr", ErrInfo(ferr), "createIndex", ErrInfo(cerr), "serverStatusNotInV1", ErrInfo(serr)), nil
	}})
	add(Case{ID: "K03", Area: "protocol", Name: "150 goroutines on a pool of 200 connections", Run: func(e *Env) (any, error) {
		c, err := e.NewClient(func(o *options.ClientOptions) { o.SetMaxPoolSize(200) })
		if err != nil {
			return nil, err
		}
		defer c.Disconnect(e.Ctx)
		coll := c.Database(e.DB.Name()).Collection("c")
		var wg sync.WaitGroup
		var failed atomic.Int64
		for g := 0; g < 150; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					if _, err := coll.InsertOne(e.Ctx, D("_id", g*100+i)); err != nil {
						failed.Add(1)
					}
				}
			}(g)
		}
		wg.Wait()
		n, _ := coll.CountDocuments(e.Ctx, D())
		return D("failed", failed.Load(), "count", n), nil
	}})
	add(Case{ID: "K04", Area: "protocol", Name: "60 MB written and read back in 1 MB documents (messages split at the size limit)", NoSnap: true, Timeout: 180 * time.Second, Run: func(e *Env) (any, error) {
		docs := make([]any, 60)
		for i := range docs {
			r := rand.New(rand.NewSource(int64(i))) // #nosec G404 -- seeded on purpose: both sides of a case must send identical bytes
			b := make([]byte, 1<<20-200)
			_, _ = r.Read(b)
			docs[i] = D("_id", i, "p", primitive.Binary{Data: b})
		}
		_, ierr := e.Coll("c").InsertMany(e.Ctx, docs)
		cur, err := e.Coll("c").Find(e.Ctx, D(), options.Find().SetSort(D("_id", 1)))
		var n int
		h := sha256.New()
		if err == nil {
			for cur.Next(e.Ctx) {
				n++
				h.Write(cur.Current)
			}
			err = cur.Err()
		}
		return D("insert", ErrInfo(ierr), "docs", n, "sha", fmt.Sprintf("%x", h.Sum(nil))[:16], "err", ErrInfo(err)), nil
	}})
	add(Case{ID: "K05", Area: "protocol", Name: "a command with an unrecognized field", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 3)
		_, err := e.Cmd(D("find", "c", "noSuchOption", 1))
		_, err2 := e.Cmd(D("find", "c", "filter", "not-a-document"))
		return A(ErrInfo(err), ErrInfo(err2)), nil
	}})
	add(Case{ID: "K06", Area: "protocol", Name: "malformed operators return the server's error", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 3)
		cur, err := e.Coll("c").Find(e.Ctx, D("v", D("$badOperator", 1)))
		_, err1 := All(e.Ctx, cur, err)
		_, err2 := e.Coll("c").UpdateOne(e.Ctx, D("_id", 1), D("$set", D("a", 1), "$unset", D("a", "")))
		_, err3 := e.Coll("c").Aggregate(e.Ctx, mongo.Pipeline{D("$noSuchStage", D())})
		return A(ErrInfo(err1), ErrInfo(err2), ErrInfo(err3)), nil
	}})

	// ---------------- concurrency ----------------
	add(Case{ID: "L01", Area: "concurrency", Name: "100 goroutines increment one counter 50 times each", Run: func(e *Env) (any, error) {
		_, _ = e.Coll("c").InsertOne(e.Ctx, D("_id", 1, "n", 0))
		var wg sync.WaitGroup
		var failed atomic.Int64
		for g := 0; g < 100; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 50; i++ {
					if _, err := e.Coll("c").UpdateOne(e.Ctx, D("_id", 1), D("$inc", D("n", 1))); err != nil {
						failed.Add(1)
					}
				}
			}()
		}
		wg.Wait()
		return D("failed", failed.Load(), "doc", one(e.Coll("c").FindOne(e.Ctx, D("_id", 1)))), nil
	}})
	add(Case{ID: "L02", Area: "concurrency", Name: "writers insert while readers scan with cursors", Run: func(e *Env) (any, error) {
		_ = e.Seed("base", 300)
		var wg sync.WaitGroup
		var wfail, rfail atomic.Int64
		for w := 0; w < 20; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := 0; i < 50; i++ {
					if _, err := e.Coll("w").InsertOne(e.Ctx, D("_id", w*1000+i)); err != nil {
						wfail.Add(1)
					}
				}
			}(w)
		}
		for r := 0; r < 20; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := 0; k < 3; k++ {
					cur, err := e.Coll("base").Find(e.Ctx, D(), options.Find().SetBatchSize(10).SetSort(D("_id", 1)))
					d, err := All(e.Ctx, cur, err)
					if err != nil || len(d) != 300 {
						rfail.Add(1)
					}
				}
			}()
		}
		wg.Wait()
		n, _ := e.Coll("w").CountDocuments(e.Ctx, D())
		return D("writeFailures", wfail.Load(), "readFailures", rfail.Load(), "written", n), nil
	}})
	add(Case{ID: "L03", Area: "concurrency", Name: "bank transfers in transactions keep the total constant", ReplSet: true, Timeout: 180 * time.Second, Run: func(e *Env) (any, error) {
		for i := 0; i < 10; i++ {
			_, _ = e.Coll("acct").InsertOne(e.Ctx, D("_id", i, "bal", 1000))
		}
		var wg sync.WaitGroup
		var committed, failed atomic.Int64
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(g))) // #nosec G404 -- seeded on purpose: both sides of a case must send identical bytes
				s, err := e.C.StartSession()
				if err != nil {
					failed.Add(25)
					return
				}
				defer s.EndSession(e.Ctx)
				for i := 0; i < 25; i++ {
					from, to := rng.Intn(10), rng.Intn(10)
					if from == to {
						to = (to + 1) % 10
					}
					_, err := s.WithTransaction(e.Ctx, func(sc mongo.SessionContext) (any, error) {
						if _, err := e.Coll("acct").UpdateOne(sc, D("_id", from), D("$inc", D("bal", -10))); err != nil {
							return nil, err
						}
						return e.Coll("acct").UpdateOne(sc, D("_id", to), D("$inc", D("bal", 10)))
					})
					if err != nil {
						failed.Add(1)
					} else {
						committed.Add(1)
					}
				}
			}(g)
		}
		wg.Wait()
		cur, err := e.Coll("acct").Aggregate(e.Ctx, mongo.Pipeline{D("$group", D("_id", nil, "total", D("$sum", "$bal")))})
		tot, _ := All(e.Ctx, cur, err)
		return D("committed", committed.Load(), "failed", failed.Load(), "total", tot), nil
	}, NoSnap: true})
	add(Case{ID: "L04", Area: "concurrency", Name: "50 slow cursors while 20 writers update the same collection", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 100)
		var wg sync.WaitGroup
		var good, bad atomic.Int64
		for r := 0; r < 50; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cur, err := e.Coll("c").Find(e.Ctx, D(), options.Find().SetBatchSize(2).SetSort(D("_id", 1)))
				if err != nil {
					bad.Add(1)
					return
				}
				defer cur.Close(e.Ctx)
				n := 0
				for cur.Next(e.Ctx) {
					n++
					if n%10 == 0 {
						time.Sleep(5 * time.Millisecond)
					}
				}
				if cur.Err() == nil && n == 100 {
					good.Add(1)
				} else {
					bad.Add(1)
				}
			}()
		}
		for w := 0; w < 20; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := 0; i < 30; i++ {
					_, _ = e.Coll("c").UpdateOne(e.Ctx, D("_id", (w*7+i)%100), D("$inc", D("v", 1)))
				}
			}(w)
		}
		wg.Wait()
		return D("goodCursors", good.Load(), "badCursors", bad.Load()), nil
	}, NoSnap: true})

	// ---------------- GridFS ----------------
	add(Case{ID: "M01", Area: "gridfs", Name: "GridFS upload, download, list, delete (5 MB and a custom chunk size)", NoSnap: true, Timeout: 120 * time.Second, Run: func(e *Env) (any, error) {
		bucket, err := gridfs.NewBucket(e.DB)
		if err != nil {
			return nil, err
		}
		mk := func(seed int64, n int) []byte {
			b := make([]byte, n)
			_, _ = rand.New(rand.NewSource(seed)).Read(b) // #nosec G404 -- seeded on purpose: both sides of a case must send identical bytes
			return b
		}
		data1, data2 := mk(1, 5<<20), mk(2, 300_000)
		id1, err := bucket.UploadFromStream("one.bin", bytes.NewReader(data1))
		if err != nil {
			return nil, err
		}
		id2, err := bucket.UploadFromStream("two.bin", bytes.NewReader(data2), options.GridFSUpload().SetChunkSizeBytes(100*1024).SetMetadata(D("kind", "small")))
		if err != nil {
			return nil, err
		}
		var back1, back2 bytes.Buffer
		_, e1 := bucket.DownloadToStream(id1, &back1)
		_, e2 := bucket.DownloadToStream(id2, &back2)
		var part bytes.Buffer
		ds, e3 := bucket.OpenDownloadStreamByName("two.bin")
		if e3 == nil {
			_, _ = ds.Skip(1000)
			_, _ = io.CopyN(&part, ds, 5000)
			_ = ds.Close()
		}
		cur, e4 := bucket.Find(D(), options.GridFSFind().SetSort(D("filename", 1)))
		files, e4 := All(e.Ctx, cur, e4)
		var summary bson.A
		for _, f := range files {
			summary = append(summary, Pick(f.(bson.D), "length", "chunkSize", "filename", "metadata"))
		}
		chunks, _ := e.DB.Collection("fs.chunks").CountDocuments(e.Ctx, D())
		e5 := bucket.Delete(id1)
		_, e6 := bucket.DownloadToStream(id1, &bytes.Buffer{})
		left, _ := e.DB.Collection("fs.chunks").CountDocuments(e.Ctx, D())
		return D("sha1", fmt.Sprintf("%x", sha256.Sum256(back1.Bytes()))[:16], "same1", bytes.Equal(back1.Bytes(), data1),
			"sha2", fmt.Sprintf("%x", sha256.Sum256(back2.Bytes()))[:16], "partialRead", fmt.Sprintf("%x", sha256.Sum256(part.Bytes()))[:16],
			"files", summary, "chunks", chunks, "chunksAfterDelete", left,
			"errors", A(ErrInfo(e1), ErrInfo(e2), ErrInfo(e3), ErrInfo(e4), ErrInfo(e5), ErrInfo(e6))), nil
	}})
}
