// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package auth

import (
	"regexp"
	"sync/atomic"

	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
)

// Policy decides which databases and commands an authenticated application may use ("enforce_db").
type Policy struct {
	// DBPattern maps a database name to the app that owns it, with DBTemplate (for example ^app_(\d+)$ and app-$1). An app
	// owns a database when the mapped name equals its identity. Optional: the users file can list databases instead.
	DBPattern  *regexp.Regexp
	DBTemplate string

	// dbMap assigns databases to apps explicitly (database name to app identity). An entry settles the question for its
	// database: the named app owns it and no other app does, whatever DBPattern says. It lets an app, a certificate
	// identity too, own several databases. It is replaced as a whole while the proxy runs (SetDatabaseMap).
	dbMap atomic.Pointer[map[string]string]
	// gen counts the replacements of dbMap, so that a connection does not trust an answer it cached before one.
	gen atomic.Uint64
}

// OwnedCache is what a connection remembers about the last database it was allowed to use: a connection nearly always
// uses one database, so the ownership check is skipped for it. The answer is dropped when the database map changes.
type OwnedCache struct {
	db  string
	gen uint64
}

// SetDatabaseMap replaces the explicit database-to-app assignments. A nil map removes them.
func (p *Policy) SetDatabaseMap(m map[string]string) {
	if m == nil {
		p.dbMap.Store(nil)
	} else {
		cp := make(map[string]string, len(m))
		for db, app := range m {
			cp[db] = app
		}
		p.dbMap.Store(&cp)
	}
	p.gen.Add(1)
}

// DatabaseMap returns a copy of the explicit assignments (nil: none).
func (p *Policy) DatabaseMap() map[string]string {
	m := p.dbMap.Load()
	if m == nil {
		return nil
	}
	cp := make(map[string]string, len(*m))
	for db, app := range *m {
		cp[db] = app
	}
	return cp
}

// adminCommands are the only commands an application may send to the admin database: the handshake, health check,
// session and transaction housekeeping that drivers send there.
var adminCommands = map[string]bool{
	"isMaster": true, "ismaster": true, "hello": true, "ping": true, "endSessions": true, "commitTransaction": true,
	"abortTransaction": true, "buildInfo": true, "buildinfo": true, "logout": true, "saslStart": true, "saslContinue": true,
}

// deniedCommands are refused on every database: user and role management and commands that list other databases.
var deniedCommands = map[string]bool{
	"createUser": true, "updateUser": true, "dropUser": true, "dropAllUsersFromDatabase": true, "grantRolesToUser": true,
	"revokeRolesFromUser": true, "usersInfo": true, "createRole": true, "updateRole": true, "dropRole": true,
	"dropAllRolesFromDatabase": true, "grantRolesToRole": true, "revokeRolesFromRole": true, "grantPrivilegesToRole": true,
	"revokePrivilegesFromRole": true, "rolesInfo": true, "listDatabases": true,
}

// Owns reports whether the identity may use the database. The explicit database map comes first: a database assigned to
// an app belongs to that app alone. Then the databases in the user's entry, then the name pattern.
func (p *Policy) Owns(identity string, user *User, db string) bool {
	if p != nil {
		if m := p.dbMap.Load(); m != nil {
			if owner, ok := (*m)[db]; ok {
				return owner == identity
			}
		}
	}
	if user != nil && user.Databases[db] {
		return true
	}
	if p != nil && p.DBPattern != nil {
		if m := p.DBPattern.FindStringSubmatchIndex(db); m != nil {
			return string(p.DBPattern.ExpandString(nil, p.DBTemplate, db, m)) == identity
		}
	}
	return false
}

// Check returns "" when the command may run, or the reason it may not (a short text that is safe to send to the client).
// command and db are the first key and the $db of the request, doc is its command document.
func (p *Policy) Check(identity string, user *User, command, db string, doc bsoncore.Document) string {
	return p.CheckCached(identity, user, command, db, doc, nil)
}

// CheckCached is Check for a connection that remembers the last database it was allowed to use in *lastOwned (it may be
// nil): a connection nearly always uses one database, so the ownership check is skipped for it. Only an allowed database is
// remembered, and the identity of a connection never changes; the answer is dropped when the database map is replaced.
func (p *Policy) CheckCached(identity string, user *User, command, db string, doc bsoncore.Document, lastOwned *OwnedCache) string {
	if db == "" {
		return "not authorized to execute command " + command
	}
	if deniedCommands[command] {
		return "not authorized to execute command " + command
	}
	if db == "admin" {
		if adminCommands[command] {
			return ""
		}
		return "not authorized on admin to execute command " + command
	}
	if lastOwned == nil || lastOwned.db != db || lastOwned.gen != p.gen.Load() {
		if !p.Owns(identity, user, db) {
			return "not authorized on " + db + " to execute command " + command
		}
		if lastOwned != nil {
			*lastOwned = OwnedCache{db: db, gen: p.gen.Load()}
		}
	}
	// a stage or an output may name another database when the app owns that one too
	owns := func(other string) bool {
		return other == db || (other != "admin" && other != "local" && other != "config" && p.Owns(identity, user, other))
	}
	switch command {
	case "aggregate":
		if crossDatabase(doc, owns) {
			return "not authorized to use another database in an aggregation"
		}
	case "mapReduce":
		if out, ok := doc.Lookup("out").DocumentOK(); ok {
			if other, ok := out.Lookup("db").StringValueOK(); ok && !owns(other) {
				return "not authorized to write to another database"
			}
		}
	}
	return ""
}

const maxPipelineDepth = 8

// dataStages are the stages that work on the documents of the pipeline and never name another database; a field called
// "db" in their argument is data.
var dataStages = map[string]bool{
	"$match": true, "$group": true, "$project": true, "$sort": true, "$limit": true, "$skip": true, "$unwind": true,
	"$addFields": true, "$set": true, "$unset": true, "$replaceRoot": true, "$replaceWith": true, "$count": true,
	"$sample": true, "$bucket": true, "$bucketAuto": true, "$sortByCount": true, "$geoNear": true, "$redact": true,
	"$setWindowFields": true, "$densify": true, "$fill": true, "$search": true, "$searchMeta": true, "$vectorSearch": true,
	"$documents": true, "$collStats": true, "$indexStats": true, "$planCacheStats": true, "$listSearchIndexes": true,
	"$queryStats": true, "$rankFusion": true, "$scoreFusion": true, "$score": true, "$rerank": true,
}

// crossDatabase reports whether an aggregate command names a database that the app does not own (owns says which) in a
// stage that can read or write one: $out, $merge, $lookup, $graphLookup, $unionWith, and the pipelines nested in $lookup,
// $unionWith and $facet. A stage the proxy does not know is checked for a "db" field at the top of its argument. A
// pipeline nested deeper than maxPipelineDepth counts as crossing, since it cannot be checked.
func crossDatabase(cmd bsoncore.Document, owns func(db string) bool) bool {
	arr, ok := cmd.Lookup("pipeline").ArrayOK()
	if !ok {
		return false
	}
	return pipelineCrosses(arr, owns, 0)
}

func pipelineCrosses(arr bsoncore.Array, owns func(db string) bool, depth int) bool {
	if depth > maxPipelineDepth {
		return true
	}
	vals, err := arr.Values()
	if err != nil {
		return true
	}
	for _, v := range vals {
		stage, ok := v.DocumentOK()
		if !ok {
			continue
		}
		el, err := stage.IndexErr(0)
		if err != nil {
			continue
		}
		body := el.Value()
		switch el.Key() {
		case "$out":
			if namesOther(body, owns) {
				return true
			}
		case "$merge":
			if d, ok := body.DocumentOK(); ok {
				if into := d.Lookup("into"); namesOther(into, owns) {
					return true
				}
			}
		case "$lookup", "$graphLookup":
			d, ok := body.DocumentOK()
			if !ok {
				continue
			}
			if namesOther(d.Lookup("from"), owns) {
				return true
			}
			if sub, ok := d.Lookup("pipeline").ArrayOK(); ok && pipelineCrosses(sub, owns, depth+1) {
				return true
			}
		case "$unionWith":
			if namesOther(body, owns) {
				return true
			}
			if d, ok := body.DocumentOK(); ok {
				if sub, ok := d.Lookup("pipeline").ArrayOK(); ok && pipelineCrosses(sub, owns, depth+1) {
					return true
				}
			}
		case "$facet":
			if d, ok := body.DocumentOK(); ok {
				els, err := d.Elements()
				if err != nil {
					return true
				}
				for _, f := range els {
					if sub, ok := f.Value().ArrayOK(); ok && pipelineCrosses(sub, owns, depth+1) {
						return true
					}
				}
			}
		default:
			// a stage this code does not know (added by a newer server): refuse it when it names a database. The stages
			// in dataStages take filters and expressions over the app's own documents, where a field called "db" is data.
			if !dataStages[el.Key()] && namesOther(body, owns) {
				return true
			}
		}
	}
	return false
}

// namesOther reports whether a "collection" argument of a stage ({db, coll} or a plain name) names a database that the
// app does not own. A plain collection name and a document without db stay in the command's own database.
func namesOther(v bsoncore.Value, owns func(db string) bool) bool {
	d, ok := v.DocumentOK()
	if !ok {
		return false
	}
	if other, ok := d.Lookup("db").StringValueOK(); ok && !owns(other) {
		return true
	}
	return false
}
