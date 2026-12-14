// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package main

import (
	stdctx "context"
	"crypto/sha256"
	"fmt"
	"sort"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

// res packages a driver result and its error the way a caller sees them.
func res(v any, err error) bson.D { return D("value", conv(v), "error", ErrInfo(err)) }

func conv(v any) any {
	switch t := v.(type) {
	case *mongo.InsertOneResult:
		if t == nil {
			return nil
		}
		return D("insertedId", t.InsertedID)
	case *mongo.InsertManyResult:
		if t == nil {
			return nil
		}
		return D("insertedIds", A(t.InsertedIDs...))
	case *mongo.UpdateResult:
		if t == nil {
			return nil
		}
		return D("matched", t.MatchedCount, "modified", t.ModifiedCount, "upserted", t.UpsertedCount, "upsertedId", t.UpsertedID)
	case *mongo.DeleteResult:
		if t == nil {
			return nil
		}
		return D("deleted", t.DeletedCount)
	case *mongo.BulkWriteResult:
		if t == nil {
			return nil
		}
		idx := make([]int64, 0, len(t.UpsertedIDs))
		for k := range t.UpsertedIDs {
			idx = append(idx, k)
		}
		sort.Slice(idx, func(i, j int) bool { return idx[i] < idx[j] })
		ups := bson.A{}
		for _, k := range idx {
			ups = append(ups, D("index", k, "id", t.UpsertedIDs[k]))
		}
		return D("inserted", t.InsertedCount, "matched", t.MatchedCount, "modified", t.ModifiedCount,
			"deleted", t.DeletedCount, "upserted", t.UpsertedCount, "upsertedIds", ups)
	case *mongo.SingleResult:
		var d bson.D
		err := t.Decode(&d)
		if err != nil {
			return D("doc", nil, "error", ErrInfo(err))
		}
		return D("doc", d)
	}
	return v
}

func one(sr *mongo.SingleResult) bson.D { return conv(sr).(bson.D) }

// digest hashes a list of values, for results too large to compare one by one.
func digest(vals bson.A) string {
	h := sha256.New()
	for _, v := range vals {
		b, _ := bson.Marshal(bson.D{{Key: "v", Value: v}})
		h.Write(b)
	}
	return fmt.Sprintf("%x", h.Sum(nil))[:16]
}

// ids lists the _id of each document in an array of documents.
func ids(docs bson.A) bson.A {
	out := bson.A{}
	for _, d := range docs {
		if dd, ok := d.(bson.D); ok {
			out = append(out, Get(dd, "_id"))
		}
	}
	return out
}

// stages walks a query plan down its inputStage chain.
func stages(plan any) bson.A {
	out := bson.A{}
	for {
		d, ok := plan.(bson.D)
		if !ok {
			return out
		}
		if s, ok := Get(d, "stage").(string); ok {
			out = append(out, s)
		}
		next := Get(d, "inputStage")
		if next == nil {
			next = Get(d, "queryPlan")
		}
		if next == nil {
			return out
		}
		plan = next
	}
}

type ctxT = stdctx.Context

func withTimeout(e *Env, d time.Duration) (ctxT, func()) {
	return stdctx.WithTimeout(e.Ctx, d)
}
