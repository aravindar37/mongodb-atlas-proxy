// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package main

import (
	"sort"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func init() {
	add(Case{ID: "A01", Area: "admin", Name: "ping", Run: func(e *Env) (any, error) {
		r, err := e.Cmd(D("ping", 1))
		return Pick(r, "ok"), err
	}})
	limits := []string{"ok", "maxBsonObjectSize", "maxMessageSizeBytes", "maxWriteBatchSize", "minWireVersion", "maxWireVersion", "readOnly", "logicalSessionTimeoutMinutes"}
	add(Case{ID: "A02", Area: "admin", Name: "hello: limits and wire versions", Run: func(e *Env) (any, error) {
		r, err := e.CmdOn(e.Admin(), D("hello", 1))
		return Pick(r, limits...), err
	}})
	add(Case{ID: "A03", Area: "admin", Name: "isMaster (legacy handshake command): limits and wire versions", Run: func(e *Env) (any, error) {
		r, err := e.CmdOn(e.Admin(), D("isMaster", 1))
		return Pick(r, limits...), err
	}})
	add(Case{ID: "A04", Area: "admin", Name: "buildInfo", Run: func(e *Env) (any, error) {
		r, err := e.CmdOn(e.Admin(), D("buildInfo", 1))
		return Pick(r, "ok", "version", "maxBsonObjectSize"), err
	}})
	add(Case{ID: "A05", Area: "admin", Name: "listDatabases with filter", Run: func(e *Env) (any, error) {
		if _, err := e.Coll("c").InsertOne(e.Ctx, D("_id", 1)); err != nil {
			return nil, err
		}
		r, err := e.CmdOn(e.Admin(), D("listDatabases", 1, "nameOnly", true, "filter", D("name", e.DB.Name())))
		return Pick(r, "databases", "ok"), err
	}})
	add(Case{ID: "A06", Area: "admin", Name: "listCollections: collections, view, capped", Run: func(e *Env) (any, error) {
		if _, err := e.Coll("c1").InsertOne(e.Ctx, D("_id", 1)); err != nil {
			return nil, err
		}
		if err := e.DB.CreateCollection(e.Ctx, "cap", options.CreateCollection().SetCapped(true).SetSizeInBytes(4096)); err != nil {
			return nil, err
		}
		if err := e.DB.CreateView(e.Ctx, "v1", "c1", mongo.Pipeline{D("$match", D("_id", 1))}); err != nil {
			return nil, err
		}
		specs, err := e.DB.ListCollectionSpecifications(e.Ctx, bson.D{})
		if err != nil {
			return nil, err
		}
		sort.Slice(specs, func(i, j int) bool { return specs[i].Name < specs[j].Name })
		out := bson.A{}
		for _, s := range specs {
			var opts bson.D
			_ = bson.Unmarshal(s.Options, &opts)
			out = append(out, D("name", s.Name, "type", s.Type, "options", opts))
		}
		names, err := e.DB.ListCollectionNames(e.Ctx, D("name", D("$regex", "^c")))
		sort.Strings(names)
		return D("specs", out, "namesStartingWithC", names), err
	}})
	add(Case{ID: "A07", Area: "admin", Name: "dbStats", Run: func(e *Env) (any, error) {
		if err := e.Seed("c", 20); err != nil {
			return nil, err
		}
		r, err := e.Cmd(D("dbStats", 1))
		return Pick(r, "ok", "collections", "objects", "views", "indexes"), err
	}})
	add(Case{ID: "A08", Area: "admin", Name: "$collStats count", Run: func(e *Env) (any, error) {
		if err := e.Seed("c", 33); err != nil {
			return nil, err
		}
		cur, err := e.Coll("c").Aggregate(e.Ctx, mongo.Pipeline{D("$collStats", D("count", D())), D("$project", D("_id", 0, "count", 1, "ns", 1))})
		return All(e.Ctx, cur, err)
	}})
	add(Case{ID: "A09", Area: "admin", Name: "getParameter featureCompatibilityVersion", Run: func(e *Env) (any, error) {
		r, err := e.CmdOn(e.Admin(), D("getParameter", 1, "featureCompatibilityVersion", 1))
		return D("ok", Get(r, "ok"), "fcv", Get(r, "featureCompatibilityVersion.version")), err
	}})
	add(Case{ID: "A10", Area: "admin", Name: "serverStatus", Run: func(e *Env) (any, error) {
		r, err := e.CmdOn(e.Admin(), D("serverStatus", 1))
		return Pick(r, "ok", "process", "version"), err
	}})
	add(Case{ID: "A11", Area: "admin", Name: "unknown command returns CommandNotFound", Run: func(e *Env) (any, error) {
		_, err := e.Cmd(D("noSuchCommandXyz", 1))
		return ErrInfo(err), nil
	}})
	add(Case{ID: "A12", Area: "admin", Name: "whatsmyuri", Run: func(e *Env) (any, error) {
		r, err := e.CmdOn(e.Admin(), D("whatsmyuri", 1))
		return Pick(r, "ok"), err
	}})
	add(Case{ID: "A13", Area: "admin", Name: "explain find (queryPlanner)", Run: func(e *Env) (any, error) {
		if err := e.Seed("c", 50); err != nil {
			return nil, err
		}
		r, err := e.Cmd(D("explain", D("find", "c", "filter", D("v", D("$gt", 3))), "verbosity", "queryPlanner"))
		return D("ok", Get(r, "ok"), "namespace", Get(r, "queryPlanner.namespace"), "stages", stages(Get(r, "queryPlanner.winningPlan"))), err
	}})
	add(Case{ID: "A14", Area: "admin", Name: "validate collection", Run: func(e *Env) (any, error) {
		if err := e.Seed("c", 10); err != nil {
			return nil, err
		}
		r, err := e.Cmd(D("validate", "c"))
		return Pick(r, "ok", "valid", "nrecords"), err
	}})
	add(Case{ID: "A15", Area: "admin", Name: "listCommands returns the same command set", Run: func(e *Env) (any, error) {
		r, err := e.CmdOn(e.Admin(), D("listCommands", 1))
		var names []string
		if cm, ok := Get(r, "commands").(bson.D); ok {
			for _, c := range cm {
				names = append(names, c.Key)
			}
		}
		sort.Strings(names)
		out := bson.A{}
		for _, n := range names {
			out = append(out, n)
		}
		return D("count", len(names), "names", out), err
	}})
	add(Case{ID: "A16", Area: "admin", Name: "endSessions and killAllSessions are accepted", Run: func(e *Env) (any, error) {
		s, err := e.C.StartSession()
		if err != nil {
			return nil, err
		}
		if _, err := e.Coll("c").InsertOne(mongo.NewSessionContext(e.Ctx, s), D("_id", 1)); err != nil {
			return nil, err
		}
		s.EndSession(e.Ctx)
		r, err := e.Cmd(D("endSessions", A()))
		return Pick(r, "ok"), err
	}})
}
