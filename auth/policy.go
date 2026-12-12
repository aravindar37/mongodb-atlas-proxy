// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package auth

import (
	"regexp"

	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
)

// Policy decides which databases and commands an authenticated application may use ("enforce_db").
type Policy struct {
	// DBPattern maps a database name to the app that owns it, with DBTemplate (for example ^app_(\d+)$ and app-$1). An app
	// owns a database when the mapped name equals its identity. Optional: the users file can list databases instead.
	DBPattern  *regexp.Regexp
	DBTemplate string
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

// Owns reports whether the identity may use the database.
func (p *Policy) Owns(identity string, user *User, db string) bool {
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
// nil): a connection nearly always uses one database, so the pattern match is skipped for it. Only an allowed database is
// remembered, and the identity of a connection never changes, so a cached answer cannot become wrong.
func (p *Policy) CheckCached(identity string, user *User, command, db string, doc bsoncore.Document, lastOwned *string) string {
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
	if lastOwned == nil || *lastOwned != db {
		if !p.Owns(identity, user, db) {
			return "not authorized on " + db + " to execute command " + command
		}
		if lastOwned != nil {
			*lastOwned = db
		}
	}
	switch command {
	case "aggregate":
		if crossDatabase(doc, db) {
			return "not authorized to use another database in an aggregation"
		}
	case "mapReduce":
		if out, ok := doc.Lookup("out").DocumentOK(); ok {
			if other, ok := out.Lookup("db").StringValueOK(); ok && other != db {
				return "not authorized to write to another database"
			}
		}
	}
	return ""
}

const maxPipelineDepth = 8

// crossDatabase reports whether an aggregate command names a database other than db in a stage that can read or write
// one: $out, $merge, $lookup, $graphLookup, $unionWith, and the pipelines nested in $lookup, $unionWith and $facet. A
// pipeline nested deeper than maxPipelineDepth counts as crossing, since it cannot be checked.
func crossDatabase(cmd bsoncore.Document, db string) bool {
	arr, ok := cmd.Lookup("pipeline").ArrayOK()
	if !ok {
		return false
	}
	return pipelineCrosses(arr, db, 0)
}

func pipelineCrosses(arr bsoncore.Array, db string, depth int) bool {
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
			if namesOther(body, db) {
				return true
			}
		case "$merge":
			if d, ok := body.DocumentOK(); ok {
				if into := d.Lookup("into"); namesOther(into, db) {
					return true
				}
			}
		case "$lookup", "$graphLookup":
			d, ok := body.DocumentOK()
			if !ok {
				continue
			}
			if namesOther(d.Lookup("from"), db) {
				return true
			}
			if sub, ok := d.Lookup("pipeline").ArrayOK(); ok && pipelineCrosses(sub, db, depth+1) {
				return true
			}
		case "$unionWith":
			if namesOther(body, db) {
				return true
			}
			if d, ok := body.DocumentOK(); ok {
				if sub, ok := d.Lookup("pipeline").ArrayOK(); ok && pipelineCrosses(sub, db, depth+1) {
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
					if sub, ok := f.Value().ArrayOK(); ok && pipelineCrosses(sub, db, depth+1) {
						return true
					}
				}
			}
		}
	}
	return false
}

// namesOther reports whether a "collection" argument of a stage ({db, coll} or a plain name) names another database.
// A plain collection name and a document without db stay in the command's own database.
func namesOther(v bsoncore.Value, db string) bool {
	d, ok := v.DocumentOK()
	if !ok {
		return false
	}
	if other, ok := d.Lookup("db").StringValueOK(); ok && other != db {
		return true
	}
	return false
}
