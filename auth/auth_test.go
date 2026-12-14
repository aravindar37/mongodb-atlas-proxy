// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package auth

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/xdg-go/scram"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
	"go.uber.org/zap"
)

func doc(t *testing.T, d bson.D) bsoncore.Document {
	t.Helper()
	b, err := bson.Marshal(d)
	assert.Nil(t, err)
	return b
}

func newStore(t *testing.T, users map[string]string, dbs map[string][]string) *Store {
	t.Helper()
	f := File{Users: map[string]UserEntry{}}
	for name, pw := range users {
		e, err := NewEntry(pw, 4096, dbs[name])
		assert.Nil(t, err)
		f.Users[name] = e
	}
	path := filepath.Join(t.TempDir(), "users.json")
	b, _ := json.Marshal(f)
	assert.Nil(t, os.WriteFile(path, b, 0o600))
	s, err := LoadStore(path)
	assert.Nil(t, err)
	return s
}

func payload(d bsoncore.Document) []byte {
	_, b, _ := d.Lookup("payload").BinaryOK()
	return b
}

// login runs a whole SCRAM-SHA-256 login with the real client library. skip chooses the shorter exchange.
func login(t *testing.T, s *Session, user, password string, skip bool) (*User, *Error) {
	t.Helper()
	client, err := scram.SHA256.NewClient(user, password, "")
	assert.Nil(t, err)
	conv := client.NewConversation()
	first, err := conv.Step("")
	assert.Nil(t, err)
	start := bson.D{{Key: "saslStart", Value: 1}, {Key: "mechanism", Value: Mechanism}, {Key: "payload", Value: primitive.Binary{Data: []byte(first)}}}
	if skip {
		start = append(start, bson.E{Key: "options", Value: bson.D{{Key: "skipEmptyExchange", Value: true}}})
	}
	r, done, aerr := s.Handle(doc(t, start), "saslStart")
	if aerr != nil {
		return nil, aerr
	}
	assert.False(t, done)
	id, _ := r.Lookup("conversationId").AsInt32OK()
	second, err := conv.Step(string(payload(r)))
	assert.Nil(t, err)
	r, done, aerr = s.Handle(doc(t, bson.D{{Key: "saslContinue", Value: 1}, {Key: "conversationId", Value: id}, {Key: "payload", Value: primitive.Binary{Data: []byte(second)}}}), "saslContinue")
	if aerr != nil {
		return nil, aerr
	}
	// the client checks the server's signature
	_, err = conv.Step(string(payload(r)))
	assert.Nil(t, err)
	assert.True(t, conv.Valid())
	if skip {
		assert.True(t, done)
		assert.True(t, bsoncore.Value(r.Lookup("done")).Boolean())
		return s.User(), nil
	}
	assert.False(t, done)
	r, done, aerr = s.Handle(doc(t, bson.D{{Key: "saslContinue", Value: 1}, {Key: "conversationId", Value: id}, {Key: "payload", Value: primitive.Binary{Data: []byte{}}}}), "saslContinue")
	assert.Nil(t, aerr)
	assert.True(t, done)
	assert.Equal(t, 0, len(payload(r)))
	return s.User(), nil
}

func TestLoginWithAndWithoutSkipEmptyExchange(t *testing.T) {
	st := newStore(t, map[string]string{"app-0001": "correct horse"}, nil)
	for _, skip := range []bool{true, false} {
		s, err := NewSession(st)
		assert.Nil(t, err)
		u, aerr := login(t, s, "app-0001", "correct horse", skip)
		assert.Nil(t, aerr)
		if assert.NotNil(t, u) {
			assert.Equal(t, "app-0001", u.Name)
		}
	}
}

func TestWrongPasswordAndUnknownUserLookTheSame(t *testing.T) {
	st := newStore(t, map[string]string{"app-0001": "correct horse"}, nil)
	for _, c := range []struct{ user, pw string }{{"app-0001", "wrong"}, {"nobody", "whatever"}} {
		s, _ := NewSession(st)
		u, aerr := login(t, s, c.user, c.pw, true)
		assert.Nil(t, u)
		assert.Equal(t, ErrAuthFailed, aerr)
	}
}

func TestOnlyScramSHA256IsAccepted(t *testing.T) {
	st := newStore(t, map[string]string{"app-0001": "pw"}, nil)
	s, _ := NewSession(st)
	_, _, aerr := s.Handle(doc(t, bson.D{{Key: "saslStart", Value: 1}, {Key: "mechanism", Value: "SCRAM-SHA-1"}, {Key: "payload", Value: primitive.Binary{Data: []byte("n,,n=a,r=b")}}}), "saslStart")
	if assert.NotNil(t, aerr) {
		assert.Equal(t, int32(334), aerr.Code)
	}
	_, _, aerr = s.Handle(doc(t, bson.D{{Key: "saslStart", Value: 1}, {Key: "mechanism", Value: Mechanism}}), "saslStart")
	assert.NotNil(t, aerr, "a missing payload is refused")
	_, _, aerr = s.Handle(doc(t, bson.D{{Key: "saslContinue", Value: 1}, {Key: "conversationId", Value: 1}, {Key: "payload", Value: primitive.Binary{}}}), "saslContinue")
	assert.NotNil(t, aerr, "a continue without a start is refused")
}

func TestWrongConversationIDIsRefused(t *testing.T) {
	st := newStore(t, map[string]string{"app-0001": "pw"}, nil)
	s, _ := NewSession(st)
	client, _ := scram.SHA256.NewClient("app-0001", "pw", "")
	first, _ := client.NewConversation().Step("")
	r, _, aerr := s.Handle(doc(t, bson.D{{Key: "saslStart", Value: 1}, {Key: "mechanism", Value: Mechanism}, {Key: "payload", Value: primitive.Binary{Data: []byte(first)}}}), "saslStart")
	assert.Nil(t, aerr)
	id, _ := r.Lookup("conversationId").AsInt32OK()
	_, _, aerr = s.Handle(doc(t, bson.D{{Key: "saslContinue", Value: 1}, {Key: "conversationId", Value: id + 5}, {Key: "payload", Value: primitive.Binary{Data: []byte("x")}}}), "saslContinue")
	assert.NotNil(t, aerr)
}

func TestNewEntryRules(t *testing.T) {
	_, err := NewEntry("", 4096, nil)
	assert.NotNil(t, err)
	_, err = NewEntry("pw", 100, nil)
	assert.NotNil(t, err, "fewer iterations than MongoDB allows")
	e, err := NewEntry("pw", 0, []string{"app_0001"})
	assert.Nil(t, err)
	assert.Equal(t, DefaultIterations, e.Iterations)
	assert.Equal(t, []string{"app_0001"}, e.Databases)
	e2, _ := NewEntry("pw", 0, nil)
	assert.NotEqual(t, e.Salt, e2.Salt, "every entry has its own salt")
	assert.NotEqual(t, e.StoredKey, e2.StoredKey)
}

func TestStoreRejectsBadFilesAndReloads(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "u.json")
	assert.Nil(t, os.WriteFile(path, []byte(`{"users":{"a":{"iterations":4096,"salt":"!!","storedKey":"","serverKey":""}}}`), 0o600))
	_, err := LoadStore(path)
	assert.NotNil(t, err, "a bad entry stops the start")
	_, err = LoadStore(filepath.Join(dir, "missing.json"))
	assert.NotNil(t, err)

	e, _ := NewEntry("pw", 4096, nil)
	write := func(names ...string) {
		f := File{Users: map[string]UserEntry{}}
		for _, n := range names {
			f.Users[n] = e
		}
		b, _ := json.Marshal(f)
		assert.Nil(t, os.WriteFile(path, b, 0o600))
	}
	write("a")
	s, err := LoadStore(path)
	assert.Nil(t, err)
	assert.Equal(t, 1, s.Len())

	stop := make(chan struct{})
	defer close(stop)
	go s.Watch(stop, 20*time.Millisecond, zap.NewNop())
	time.Sleep(50 * time.Millisecond)
	write("a", "b")
	later := time.Now().Add(2 * time.Second)
	assert.Nil(t, os.Chtimes(path, later, later))
	assert.Eventually(t, func() bool { return s.Len() == 2 }, 2*time.Second, 20*time.Millisecond)

	// a file that no longer parses keeps the previous users
	assert.Nil(t, os.WriteFile(path, []byte("{not json"), 0o600))
	later = later.Add(time.Second)
	assert.Nil(t, os.Chtimes(path, later, later))
	time.Sleep(150 * time.Millisecond)
	assert.Equal(t, 2, s.Len())
}

func TestPolicyOwnership(t *testing.T) {
	p := &Policy{DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"}
	assert.True(t, p.Owns("app-0007", nil, "app_0007"))
	assert.False(t, p.Owns("app-0007", nil, "app_0008"))
	assert.False(t, p.Owns("app-0007", nil, "other"))
	u := &User{Databases: map[string]bool{"shared": true}}
	assert.True(t, p.Owns("app-0007", u, "shared"), "a database listed for the user")
	assert.False(t, (&Policy{}).Owns("app-0007", nil, "app_0007"), "no rule means no access")
	var nilPolicy *Policy
	assert.False(t, nilPolicy.Owns("app-0007", nil, "app_0007"))
}

func TestPolicyCheck(t *testing.T) {
	p := &Policy{DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"}
	id := "app-0007"
	empty := doc(t, bson.D{})
	for _, c := range []struct {
		command, db string
		allowed     bool
	}{
		{"find", "app_0007", true},
		{"insert", "app_0007", true},
		{"find", "app_0008", false},
		{"find", "", false},
		{"find", "admin", false},
		{"find", "config", false},
		{"find", "local", false},
		{"ping", "admin", true},
		{"hello", "admin", true},
		{"endSessions", "admin", true},
		{"commitTransaction", "admin", true},
		{"abortTransaction", "admin", true},
		{"listDatabases", "admin", false},
		{"listDatabases", "app_0007", false},
		{"currentOp", "admin", false},
		{"renameCollection", "admin", false},
		{"createUser", "app_0007", false},
		{"usersInfo", "app_0007", false},
		{"grantRolesToUser", "app_0007", false},
		{"dropDatabase", "app_0007", true}, // the app's own database
		{"dropDatabase", "app_0008", false},
	} {
		got := p.Check(id, nil, c.command, c.db, empty)
		assert.Equal(t, c.allowed, got == "", "%s on %q: %q", c.command, c.db, got)
	}
}

func pipe(stages ...bson.D) bson.A {
	a := bson.A{}
	for _, s := range stages {
		a = append(a, s)
	}
	return a
}

func TestAggregationCannotReachAnotherDatabase(t *testing.T) {
	p := &Policy{DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"}
	check := func(pl bson.A) string {
		return p.Check("app-0007", nil, "aggregate", "app_0007", doc(t, bson.D{{Key: "aggregate", Value: "c"}, {Key: "pipeline", Value: pl}}))
	}
	assert.Equal(t, "", check(pipe(bson.D{{Key: "$match", Value: bson.D{{Key: "a", Value: 1}}}})))
	assert.Equal(t, "", check(pipe(bson.D{{Key: "$out", Value: "copy"}})), "a plain collection name is the same database")
	assert.Equal(t, "", check(pipe(bson.D{{Key: "$out", Value: bson.D{{Key: "db", Value: "app_0007"}, {Key: "coll", Value: "x"}}}})))
	assert.NotEqual(t, "", check(pipe(bson.D{{Key: "$out", Value: bson.D{{Key: "db", Value: "app_0008"}, {Key: "coll", Value: "x"}}}})))
	assert.NotEqual(t, "", check(pipe(bson.D{{Key: "$merge", Value: bson.D{{Key: "into", Value: bson.D{{Key: "db", Value: "app_0008"}, {Key: "coll", Value: "x"}}}}}})))
	assert.Equal(t, "", check(pipe(bson.D{{Key: "$merge", Value: bson.D{{Key: "into", Value: "local_copy"}}}})))
	assert.NotEqual(t, "", check(pipe(bson.D{{Key: "$lookup", Value: bson.D{{Key: "from", Value: bson.D{{Key: "db", Value: "app_0008"}, {Key: "coll", Value: "x"}}}, {Key: "as", Value: "y"}}}})))
	assert.NotEqual(t, "", check(pipe(bson.D{{Key: "$unionWith", Value: bson.D{{Key: "db", Value: "app_0008"}, {Key: "coll", Value: "x"}}}})))
	// nested: a $lookup sub-pipeline and a $facet branch that end in a cross-database $merge
	evil := pipe(bson.D{{Key: "$merge", Value: bson.D{{Key: "into", Value: bson.D{{Key: "db", Value: "other"}, {Key: "coll", Value: "x"}}}}}})
	assert.NotEqual(t, "", check(pipe(bson.D{{Key: "$lookup", Value: bson.D{{Key: "from", Value: "c"}, {Key: "pipeline", Value: evil}, {Key: "as", Value: "y"}}}})))
	assert.NotEqual(t, "", check(pipe(bson.D{{Key: "$facet", Value: bson.D{{Key: "branch", Value: evil}}}})))
	// a pipeline nested beyond the depth limit cannot be checked, so it is refused
	deep := pipe(bson.D{{Key: "$match", Value: bson.D{}}})
	for i := 0; i < maxPipelineDepth+2; i++ {
		deep = pipe(bson.D{{Key: "$facet", Value: bson.D{{Key: "b", Value: deep}}}})
	}
	assert.NotEqual(t, "", check(deep))
	// mapReduce can write to another database
	mr := doc(t, bson.D{{Key: "mapReduce", Value: "c"}, {Key: "out", Value: bson.D{{Key: "replace", Value: "x"}, {Key: "db", Value: "app_0008"}}}})
	assert.NotEqual(t, "", p.Check("app-0007", nil, "mapReduce", "app_0007", mr))
}

func BenchmarkPolicyCheck(b *testing.B) {
	p := &Policy{DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"}
	cmd, _ := bson.Marshal(bson.D{{Key: "find", Value: "tasks"}, {Key: "filter", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "$db", Value: "app_0007"}})
	b.Run("every request matches the pattern", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if p.Check("app-0007", nil, "find", "app_0007", cmd) != "" {
				b.Fatal("denied")
			}
		}
	})
	b.Run("with the last allowed database remembered", func(b *testing.B) {
		b.ReportAllocs()
		var last OwnedCache
		for i := 0; i < b.N; i++ {
			if p.CheckCached("app-0007", nil, "find", "app_0007", cmd, &last) != "" {
				b.Fatal("denied")
			}
		}
	})
}

func TestCachedCheckNeverTurnsADenialIntoAnAllow(t *testing.T) {
	p := &Policy{DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"}
	cmd := doc(t, bson.D{})
	var last OwnedCache
	assert.Equal(t, "", p.CheckCached("app-0007", nil, "find", "app_0007", cmd, &last))
	assert.Equal(t, "app_0007", last.db)
	assert.NotEqual(t, "", p.CheckCached("app-0007", nil, "find", "app_0008", cmd, &last), "another database is still checked")
	assert.Equal(t, "app_0007", last.db, "a denied database is not remembered")
	assert.NotEqual(t, "", p.CheckCached("app-0007", nil, "listDatabases", "app_0007", cmd, &last), "denied commands do not depend on the cache")
	assert.NotEqual(t, "", p.CheckCached("app-0007", nil, "aggregate", "app_0007",
		doc(t, bson.D{{Key: "pipeline", Value: pipe(bson.D{{Key: "$out", Value: bson.D{{Key: "db", Value: "x"}, {Key: "coll", Value: "y"}}}})}}), &last), "the aggregation check runs for a cached database too")
	assert.Equal(t, p.Check("app-0007", nil, "find", "app_0008", cmd), p.CheckCached("app-0007", nil, "find", "app_0008", cmd, nil))
}

func TestPolicyDatabaseMap(t *testing.T) {
	p := &Policy{DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"}
	// a certificate identity has no users-file entry: only the pattern, so one database
	assert.True(t, p.Owns("app-0007", nil, "app_0007"))
	assert.False(t, p.Owns("app-0007", nil, "app_0007_reports"))

	p.SetDatabaseMap(map[string]string{"app_0007_reports": "app-0007", "shared_ref": "app-0007", "app_0009": "app-0008"})
	assert.True(t, p.Owns("app-0007", nil, "app_0007_reports"), "an assigned database belongs to the app, a certificate identity too")
	assert.True(t, p.Owns("app-0007", nil, "app_0007"), "the pattern still works for the databases that are not assigned")
	assert.False(t, p.Owns("app-0008", nil, "app_0007_reports"), "another app does not own an assigned database")
	assert.True(t, p.Owns("app-0008", nil, "app_0009"), "the map names the owner")
	assert.False(t, p.Owns("app-0009", nil, "app_0009"), "an assignment overrides the pattern: app_0009 now belongs to app-0008")

	// removing the map goes back to the pattern
	p.SetDatabaseMap(nil)
	assert.False(t, p.Owns("app-0007", nil, "app_0007_reports"))
	assert.True(t, p.Owns("app-0009", nil, "app_0009"))
}

func TestPolicyOwnedDatabaseInAnotherDatabaseStage(t *testing.T) {
	p := &Policy{DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"}
	p.SetDatabaseMap(map[string]string{"app_0007_reports": "app-0007"})
	user := &User{Name: "app-0007", Databases: map[string]bool{"app_0007_archive": true}}
	check := func(identity string, u *User, stages ...bson.D) string {
		return p.Check(identity, u, "aggregate", "app_0007", doc(t, bson.D{{Key: "pipeline", Value: pipe(stages...)}}))
	}
	lookup := func(db string) bson.D {
		return bson.D{{Key: "$lookup", Value: bson.D{{Key: "from", Value: bson.D{{Key: "db", Value: db}, {Key: "coll", Value: "c"}}}, {Key: "localField", Value: "a"}, {Key: "foreignField", Value: "b"}, {Key: "as", Value: "x"}}}}
	}
	merge := func(db string) bson.D {
		return bson.D{{Key: "$merge", Value: bson.D{{Key: "into", Value: bson.D{{Key: "db", Value: db}, {Key: "coll", Value: "c"}}}}}}
	}
	assert.Equal(t, "", check("app-0007", nil, lookup("app_0007_reports")), "$lookup into an assigned database")
	assert.Equal(t, "", check("app-0007", user, lookup("app_0007_archive")), "$lookup into a database in the user's entry")
	assert.Equal(t, "", check("app-0007", nil, merge("app_0007_reports")), "$merge into an owned database")
	assert.Equal(t, "", check("app-0007", nil, bson.D{{Key: "$unionWith", Value: bson.D{{Key: "db", Value: "app_0007_reports"}, {Key: "coll", Value: "c"}}}}))
	assert.NotEqual(t, "", check("app-0007", nil, lookup("app_0008")), "a database of another app is still refused")
	assert.NotEqual(t, "", check("app-0007", nil, merge("app_0007_archive")), "an archive database not in the entry is refused")
	assert.NotEqual(t, "", check("app-0007", nil, lookup("admin")), "admin is never owned")
	assert.NotEqual(t, "", check("app-0007", nil, lookup("local")))
	// nested in a facet and a sub-pipeline: the same rule
	nested := bson.D{{Key: "$facet", Value: bson.D{{Key: "a", Value: pipe(merge("app_0007_reports"))}, {Key: "b", Value: pipe(merge("app_0008"))}}}}
	assert.NotEqual(t, "", check("app-0007", nil, nested), "one branch writes to a database of another app")
	// mapReduce writes to an owned database
	mr := func(db string) bsoncore.Document {
		return doc(t, bson.D{{Key: "mapReduce", Value: "c"}, {Key: "out", Value: bson.D{{Key: "replace", Value: "x"}, {Key: "db", Value: db}}}})
	}
	assert.Equal(t, "", p.Check("app-0007", nil, "mapReduce", "app_0007", mr("app_0007_reports")))
	assert.NotEqual(t, "", p.Check("app-0007", nil, "mapReduce", "app_0007", mr("app_0008")))
}

func TestPolicyUnknownStageNamingADatabase(t *testing.T) {
	p := &Policy{DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"}
	check := func(stage bson.D) string {
		return p.Check("app-0007", nil, "aggregate", "app_0007", doc(t, bson.D{{Key: "pipeline", Value: pipe(stage)}}))
	}
	// a stage of a newer server that names a database is refused like the known ones
	assert.NotEqual(t, "", check(bson.D{{Key: "$futureStage", Value: bson.D{{Key: "db", Value: "app_0008"}, {Key: "coll", Value: "c"}}}}))
	assert.Equal(t, "", check(bson.D{{Key: "$futureStage", Value: bson.D{{Key: "db", Value: "app_0007"}}}}))
	// a field called db in the filter or expressions of an ordinary stage is data
	assert.Equal(t, "", check(bson.D{{Key: "$match", Value: bson.D{{Key: "db", Value: "production"}}}}))
	assert.Equal(t, "", check(bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$db"}, {Key: "db", Value: bson.D{{Key: "$first", Value: "$db"}}}}}}))
}

func TestCachedOwnershipIsDroppedWhenTheDatabaseMapChanges(t *testing.T) {
	p := &Policy{}
	p.SetDatabaseMap(map[string]string{"reports": "app-0007"})
	cmd := doc(t, bson.D{})
	var last OwnedCache
	assert.Equal(t, "", p.CheckCached("app-0007", nil, "find", "reports", cmd, &last))
	assert.Equal(t, "", p.CheckCached("app-0007", nil, "find", "reports", cmd, &last), "answered from the cache")
	p.SetDatabaseMap(map[string]string{"reports": "app-0008"}) // the database was reassigned
	assert.NotEqual(t, "", p.CheckCached("app-0007", nil, "find", "reports", cmd, &last), "the cached yes does not outlive the change")
}
