// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package main

import "go.mongodb.org/mongo-driver/bson"

// Cases that must be reported as FAIL: they prove the harness notices differences in a result and in the database
// state. They run only with -selftest.
func init() {
	add(Case{ID: "Z01", Area: "selftest", Name: "control: the returned values differ (must FAIL)", Run: func(e *Env) (any, error) {
		return D("side", e.Side), nil
	}})
	add(Case{ID: "Z02", Area: "selftest", Name: "control: only the database state differs (must FAIL)", Run: func(e *Env) (any, error) {
		if e.Side == "proxy" {
			_, _ = e.Coll("c").InsertOne(e.Ctx, bson.D{{Key: "_id", Value: "extra"}})
		}
		return D("same", true), nil
	}})
}
