// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package main

import (
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func ins(doc bson.D) mongo.WriteModel { return mongo.NewInsertOneModel().SetDocument(doc) }
func upd(f, u bson.D) mongo.WriteModel {
	return mongo.NewUpdateOneModel().SetFilter(f).SetUpdate(u)
}

func init() {
	add(Case{ID: "C01", Area: "bulkWrite", Name: "ordered bulk of inserts, updates, replace and deletes", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 10)
		return res(e.Coll("c").BulkWrite(e.Ctx, []mongo.WriteModel{
			ins(D("_id", 100, "x", 1)),
			upd(D("_id", 1), D("$set", D("bulk", true))),
			mongo.NewUpdateManyModel().SetFilter(D("grp", 2)).SetUpdate(D("$inc", D("v", 1000))),
			mongo.NewReplaceOneModel().SetFilter(D("_id", 3)).SetReplacement(D("replaced", true)),
			mongo.NewDeleteOneModel().SetFilter(D("_id", 4)),
			mongo.NewDeleteManyModel().SetFilter(D("grp", 0)),
			ins(D("_id", 101)),
		})), nil
	}})
	add(Case{ID: "C02", Area: "bulkWrite", Name: "unordered bulk keeps going after a duplicate key", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 5)
		return res(e.Coll("c").BulkWrite(e.Ctx, []mongo.WriteModel{
			ins(D("_id", 50)), ins(D("_id", 2)), upd(D("_id", 1), D("$set", D("a", 1))), ins(D("_id", 3)), ins(D("_id", 51)),
		}, options.BulkWrite().SetOrdered(false))), nil
	}})
	add(Case{ID: "C03", Area: "bulkWrite", Name: "ordered bulk stops at the first error", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 5)
		return res(e.Coll("c").BulkWrite(e.Ctx, []mongo.WriteModel{
			ins(D("_id", 50)), ins(D("_id", 2)), ins(D("_id", 51)), upd(D("_id", 1), D("$set", D("a", 1))),
		})), nil
	}})
	add(Case{ID: "C04", Area: "bulkWrite", Name: "bulk of 45,000 mixed operations", Timeout: 180 * time.Second, Run: func(e *Env) (any, error) {
		var m []mongo.WriteModel
		for i := 0; i < 30000; i++ {
			m = append(m, ins(D("_id", i, "v", i)))
		}
		for i := 0; i < 10000; i++ {
			m = append(m, upd(D("_id", i*3), D("$inc", D("v", 1))))
		}
		for i := 0; i < 5000; i++ {
			m = append(m, mongo.NewDeleteOneModel().SetFilter(D("_id", i*5)))
		}
		return res(e.Coll("c").BulkWrite(e.Ctx, m)), nil
	}})
	add(Case{ID: "C05", Area: "bulkWrite", Name: "bulk upserts report the upserted ids", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 3)
		return res(e.Coll("c").BulkWrite(e.Ctx, []mongo.WriteModel{
			mongo.NewUpdateOneModel().SetFilter(D("_id", 1)).SetUpdate(D("$set", D("a", 1))).SetUpsert(true),
			mongo.NewUpdateOneModel().SetFilter(D("_id", 77)).SetUpdate(D("$set", D("a", 1))).SetUpsert(true),
			mongo.NewReplaceOneModel().SetFilter(D("_id", 88)).SetReplacement(D("r", 1)).SetUpsert(true),
			mongo.NewUpdateOneModel().SetFilter(D("k", "new")).SetUpdate(D("$set", D("a", 1))).SetUpsert(true),
		})), nil
	}})
	add(Case{ID: "C06", Area: "bulkWrite", Name: "bulk models with arrayFilters, collation and hint", Run: func(e *Env) (any, error) {
		_, _ = e.Coll("c").InsertMany(e.Ctx, []any{D("_id", 1, "s", "Ab", "a", A(1, 5, 9)), D("_id", 2, "s", "ab", "a", A(2, 6))})
		_, _ = e.Coll("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("s", 1), Options: options.Index().SetName("s_1")})
		coll := &options.Collation{Locale: "en", Strength: 2}
		return res(e.Coll("c").BulkWrite(e.Ctx, []mongo.WriteModel{
			mongo.NewUpdateManyModel().SetFilter(D()).SetUpdate(D("$set", D("a.$[big]", 0))).SetArrayFilters(options.ArrayFilters{Filters: A(D("big", D("$gte", 5)))}),
			mongo.NewUpdateManyModel().SetFilter(D("s", "AB")).SetUpdate(D("$set", D("hit", true))).SetCollation(coll).SetHint("s_1"),
			mongo.NewDeleteManyModel().SetFilter(D("s", "AB")).SetCollation(coll),
		})), nil
	}})
	add(Case{ID: "C07", Area: "bulkWrite", Name: "bulkWrite command across namespaces (server 8.0+)", MinVer: 8.0, Run: func(e *Env) (any, error) {
		ns1, ns2 := e.DB.Name()+".bw1", e.DB.Name()+".bw2"
		r, err := e.CmdOn(e.Admin(), D("bulkWrite", 1,
			"ops", A(
				D("insert", 0, "document", D("_id", 1, "a", 1)),
				D("insert", 1, "document", D("_id", 1, "b", 1)),
				D("update", 0, "filter", D("_id", 1), "updateMods", D("$set", D("a", 2))),
				D("delete", 1, "filter", D("_id", 1))),
			"nsInfo", A(D("ns", ns1), D("ns", ns2))))
		return D("reply", Pick(r, "ok", "nErrors", "nInserted", "nMatched", "nModified", "nUpserted", "nDeleted"), "error", ErrInfo(err)), nil
	}})

	// ---- aggregation ----
	agg := func(id, name string, minVer float64, seed int, pipe func(e *Env) mongo.Pipeline, opts ...*options.AggregateOptions) {
		add(Case{ID: id, Area: "aggregate", Name: name, MinVer: minVer, Run: func(e *Env) (any, error) {
			_ = e.Seed("c", seed)
			_ = e.Seed("other", seed/2)
			cur, err := e.Coll("c").Aggregate(e.Ctx, pipe(e), opts...)
			return All(e.Ctx, cur, err)
		}})
	}
	agg("D01", "$match, $group, $sort, $limit", 0, 100, func(e *Env) mongo.Pipeline {
		return mongo.Pipeline{D("$match", D("v", D("$gte", 10))), D("$group", D("_id", "$grp", "n", D("$sum", 1), "avg", D("$avg", "$score"), "max", D("$max", "$v"))), D("$sort", D("_id", 1)), D("$limit", 4)}
	})
	agg("D02", "$project, $addFields, $unwind", 0, 20, func(e *Env) mongo.Pipeline {
		return mongo.Pipeline{D("$addFields", D("double", D("$multiply", A("$v", 2)))), D("$unwind", "$tags"), D("$project", D("_id", 1, "tags", 1, "double", 1)), D("$sort", D("_id", 1, "tags", 1)), D("$limit", 15)}
	})
	agg("D03", "$lookup (localField and pipeline forms)", 0, 30, func(e *Env) mongo.Pipeline {
		return mongo.Pipeline{D("$match", D("_id", D("$lt", 6))),
			D("$lookup", D("from", "other", "localField", "_id", "foreignField", "_id", "as", "same")),
			D("$lookup", D("from", "other", "let", D("g", "$grp"), "pipeline", A(D("$match", D("$expr", D("$eq", A("$grp", "$$g")))), D("$count", "n")), "as", "peers")),
			D("$sort", D("_id", 1)), D("$project", D("same._id", 1, "peers", 1))}
	})
	agg("D04", "$facet", 0, 60, func(e *Env) mongo.Pipeline {
		return mongo.Pipeline{D("$facet", D("byGrp", A(D("$group", D("_id", "$grp", "n", D("$sum", 1))), D("$sort", D("_id", 1))), "top", A(D("$sort", D("v", -1)), D("$limit", 3), D("$project", D("v", 1))), "total", A(D("$count", "n"))))}
	})
	agg("D05", "$bucket and $bucketAuto", 0, 80, func(e *Env) mongo.Pipeline {
		return mongo.Pipeline{D("$facet", D("fixed", A(D("$bucket", D("groupBy", "$v", "boundaries", A(0, 20, 40, 80), "default", "other", "output", D("n", D("$sum", 1))))),
			"auto", A(D("$bucketAuto", D("groupBy", "$v", "buckets", 4)))))}
	})
	agg("D06", "$count and $sortByCount", 0, 50, func(e *Env) mongo.Pipeline {
		return mongo.Pipeline{D("$facet", D("c", A(D("$match", D("grp", 1)), D("$count", "n")), "s", A(D("$sortByCount", "$grp"), D("$sort", D("_id", 1)))))}
	})
	add(Case{ID: "D07", Area: "aggregate", Name: "$out writes a collection", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 30)
		cur, err := e.Coll("c").Aggregate(e.Ctx, mongo.Pipeline{D("$match", D("grp", 1)), D("$project", D("v", 1)), D("$out", "out_c")})
		docs, err := All(e.Ctx, cur, err)
		return D("returned", docs, "error", ErrInfo(err)), nil
	}})
	add(Case{ID: "D08", Area: "aggregate", Name: "$merge with whenMatched and whenNotMatched", MinVer: 4.4, Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 20)
		_, _ = e.Coll("target").InsertMany(e.Ctx, []any{D("_id", 1, "v", 1000), D("_id", 500, "v", 5)})
		cur, err := e.Coll("c").Aggregate(e.Ctx, mongo.Pipeline{D("$match", D("_id", D("$lt", 4))), D("$project", D("v", 1)),
			D("$merge", D("into", "target", "on", "_id", "whenMatched", "merge", "whenNotMatched", "insert"))})
		docs, err := All(e.Ctx, cur, err)
		return D("returned", docs, "error", ErrInfo(err)), nil
	}})
	agg("D09", "$unionWith", 4.4, 20, func(e *Env) mongo.Pipeline {
		return mongo.Pipeline{D("$match", D("_id", D("$lt", 3))), D("$project", D("_id", 1)), D("$unionWith", D("coll", "other", "pipeline", A(D("$project", D("_id", 1))))), D("$sort", D("_id", 1))}
	})
	add(Case{ID: "D10", Area: "aggregate", Name: "$graphLookup over a tree", Run: func(e *Env) (any, error) {
		_, _ = e.Coll("tree").InsertMany(e.Ctx, []any{D("_id", 1, "parent", nil), D("_id", 2, "parent", 1), D("_id", 3, "parent", 2), D("_id", 4, "parent", 2), D("_id", 5, "parent", 4)})
		cur, err := e.Coll("tree").Aggregate(e.Ctx, mongo.Pipeline{D("$match", D("_id", 1)),
			D("$graphLookup", D("from", "tree", "startWith", "$_id", "connectFromField", "_id", "connectToField", "parent", "as", "descendants", "depthField", "depth")),
			D("$project", D("ids", D("$sortArray", D("input", "$descendants._id", "sortBy", 1))))})
		return All(e.Ctx, cur, err)
	}, MinVer: 5.2})
	agg("D11", "$setWindowFields (running total, rank)", 5.0, 30, func(e *Env) mongo.Pipeline {
		return mongo.Pipeline{D("$setWindowFields", D("partitionBy", "$grp", "sortBy", D("v", 1), "output", D("running", D("$sum", "$v", "window", D("documents", A("unbounded", "current"))), "rank", D("$rank", D())))),
			D("$sort", D("_id", 1)), D("$limit", 12), D("$project", D("running", 1, "rank", 1))}
	})
	add(Case{ID: "D12", Area: "aggregate", Name: "20,000 results with batchSize 500 and allowDiskUse (getMore)", Timeout: 120 * time.Second, Run: func(e *Env) (any, error) {
		docs := make([]any, 20000)
		for i := range docs {
			docs[i] = D("_id", i, "k", (i*7919)%20011, "pad", "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
		}
		if _, err := e.Coll("c").InsertMany(e.Ctx, docs); err != nil {
			return nil, err
		}
		cur, err := e.Coll("c").Aggregate(e.Ctx, mongo.Pipeline{D("$sort", D("k", 1)), D("$project", D("k", 1))}, options.Aggregate().SetBatchSize(500).SetAllowDiskUse(true))
		out, err := All(e.Ctx, cur, err)
		return D("n", len(out), "digest", digest(out)), err
	}})
	agg("D13", "aggregate with collation", 0, 5, func(e *Env) mongo.Pipeline {
		return mongo.Pipeline{D("$group", D("_id", "$name")), D("$sort", D("_id", 1))}
	}, options.Aggregate().SetCollation(&options.Collation{Locale: "en", Strength: 2}))
	add(Case{ID: "D14", Area: "aggregate", Name: "aggregate with hint and explain", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 50)
		_, _ = e.Coll("c").Indexes().CreateOne(e.Ctx, mongo.IndexModel{Keys: D("grp", 1), Options: options.Index().SetName("grp_1")})
		cur, err := e.Coll("c").Aggregate(e.Ctx, mongo.Pipeline{D("$match", D("grp", 2)), D("$count", "n")}, options.Aggregate().SetHint("grp_1"))
		docs, err := All(e.Ctx, cur, err)
		r, err2 := e.Cmd(D("aggregate", "c", "pipeline", A(D("$match", D("grp", 2))), "explain", true))
		return D("docs", docs, "explainOk", Get(r, "ok"), "err", ErrInfo(err2)), err
	}})
	add(Case{ID: "D15", Area: "aggregate", Name: "aggregate on a view", Run: func(e *Env) (any, error) {
		_ = e.Seed("c", 30)
		if err := e.DB.CreateView(e.Ctx, "evens", "c", mongo.Pipeline{D("$match", D("v", D("$mod", A(2, 0))))}); err != nil {
			return nil, err
		}
		cur, err := e.Coll("evens").Aggregate(e.Ctx, mongo.Pipeline{D("$group", D("_id", "$grp", "n", D("$sum", 1))), D("$sort", D("_id", 1))})
		return All(e.Ctx, cur, err)
	}})
	agg("D16", "expressions: $expr, $cond, $switch, $dateFromParts, $regexMatch", 0, 20, func(e *Env) mongo.Pipeline {
		return mongo.Pipeline{D("$match", D("$expr", D("$gt", A("$v", 3)))),
			D("$project", D("kind", D("$switch", D("branches", A(D("case", D("$lt", A("$v", 8)), "then", "low"), D("case", D("$lt", A("$v", 14)), "then", "mid")), "default", "high")),
				"d", D("$dateFromParts", D("year", 2020, "month", D("$add", A(1, "$grp")), "day", 1)),
				"m", D("$regexMatch", D("input", "$name", "regex", "n00[01]")))),
			D("$sort", D("_id", 1)), D("$limit", 10)}
	})
	agg("D17", "$indexStats lists index names", 0, 5, func(e *Env) mongo.Pipeline {
		return mongo.Pipeline{D("$indexStats", D()), D("$project", D("name", 1, "key", 1))}
	})
}
