// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package metadata

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.uber.org/zap"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/auth"
)

func raw(t *testing.T, d bson.D) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(d)
	require.NoError(t, err)
	return b
}

func userDoc(t *testing.T, name, password string, dbs ...string) bson.Raw {
	t.Helper()
	e, err := auth.NewEntry(password, 0, dbs)
	require.NoError(t, err)
	doc := bson.D{{Key: "_id", Value: name}, {Key: "iterations", Value: int32(e.Iterations)}, {Key: "salt", Value: e.Salt}, {Key: "storedKey", Value: e.StoredKey}, {Key: "serverKey", Value: e.ServerKey}}
	if len(dbs) > 0 {
		doc = append(doc, bson.E{Key: "databases", Value: dbs})
	}
	return raw(t, doc)
}

func TestSettingsOfAProxyAreTheDefaultOverlaidByItsOwnDocument(t *testing.T) {
	def := raw(t, bson.D{{Key: "_id", Value: "default"}, {Key: "version", Value: int32(3)},
		{Key: "throttle", Value: bson.D{{Key: "enabled", Value: true}, {Key: "enforce", Value: false}}},
		{Key: "Telemetry", Value: bson.D{{Key: "Level", Value: "latency"}}},
		{Key: "databases", Value: bson.D{{Key: "reports", Value: "app-0001"}}}})
	own := raw(t, bson.D{{Key: "_id", Value: "proxy-2"}, {Key: "version", Value: int64(7)},
		{Key: "throttle", Value: bson.D{{Key: "enabled", Value: true}, {Key: "enforce", Value: true}}}})
	other := raw(t, bson.D{{Key: "_id", Value: "proxy-9"}, {Key: "throttle", Value: bson.D{{Key: "enabled", Value: false}}}})

	snap, err := BuildSnapshot("proxy-2", []bson.Raw{other, def, own}, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"Telemetry", "databases", "throttle"}, snap.Keys())
	assert.JSONEq(t, `{"enabled":true,"enforce":true}`, string(snap.Settings["throttle"]), "the proxy's value replaces the default's whole key")
	assert.JSONEq(t, `{"Level":"latency"}`, string(snap.Settings["Telemetry"]), "keys the proxy does not set come from the default")
	assert.Equal(t, map[string]int64{"default": 3, "proxy-2": 7}, snap.Versions, "the document of another proxy is not read")
	assert.NotContains(t, snap.Settings, "version")
	assert.NotContains(t, snap.Settings, "_id")

	// the default alone, and nothing at all
	snap, err = BuildSnapshot("proxy-5", []bson.Raw{def}, nil)
	require.NoError(t, err)
	assert.JSONEq(t, `{"enabled":true,"enforce":false}`, string(snap.Settings["throttle"]))
	snap, err = BuildSnapshot("proxy-5", nil, nil)
	require.NoError(t, err)
	assert.Empty(t, snap.Settings)
}

func TestNumbersStoredAsDoublesAreReadAsIntegers(t *testing.T) {
	// the shell and Compass store 100 as a double: the integer fields of the settings must still read it
	doc := raw(t, bson.D{{Key: "_id", Value: "default"},
		{Key: "throttle", Value: bson.D{{Key: "enabled", Value: true}, {Key: "default", Value: bson.D{{Key: "ops_per_sec", Value: 100.0}, {Key: "burst", Value: 246.0}, {Key: "max_delay_ms", Value: 0.5}}}}},
		{Key: "list", Value: bson.A{1.0, 2.5, int64(3), int32(4), -7.0, 1e3}}})
	snap, err := BuildSnapshot("p", []bson.Raw{doc}, nil)
	require.NoError(t, err)
	assert.JSONEq(t, `{"enabled":true,"default":{"ops_per_sec":100,"burst":246,"max_delay_ms":0.5}}`, string(snap.Settings["throttle"]))
	assert.JSONEq(t, `[1,2.5,3,4,-7,1000]`, string(snap.Settings["list"]))
}

func TestUsersAreReadAndDisabledOnesSkipped(t *testing.T) {
	off := raw(t, bson.D{{Key: "_id", Value: "app-0002"}, {Key: "disabled", Value: true}})
	snap, err := BuildSnapshot("p", nil, []bson.Raw{userDoc(t, "app-0001", "pw", "app_0001", "app_0001_reports"), off})
	require.NoError(t, err)
	assert.Len(t, snap.Users, 1)
	assert.Equal(t, []string{"app_0001", "app_0001_reports"}, snap.Users["app-0001"].Databases)
	assert.Equal(t, auth.DefaultIterations, snap.Users["app-0001"].Iterations)

	// the entries must be usable by the user store
	store := auth.NewStore()
	require.NoError(t, store.Replace(snap.Users))
	u, ok := store.Lookup("app-0001")
	require.True(t, ok)
	assert.True(t, u.Databases["app_0001_reports"])
}

func TestADocumentWithoutAStringIDRejectsTheSet(t *testing.T) {
	_, err := BuildSnapshot("p", []bson.Raw{raw(t, bson.D{{Key: "_id", Value: int32(1)}})}, nil)
	assert.Error(t, err)
	_, err = BuildSnapshot("p", nil, []bson.Raw{raw(t, bson.D{{Key: "iterations", Value: int32(4096)}})})
	assert.Error(t, err)
}

// a source whose database read is replaced
func fakeSource(t *testing.T, cache string, fetch func(context.Context) (*Snapshot, error)) *Source {
	t.Helper()
	s := newSource(Options{URI: "mongodb://x", ProxyID: "proxy-1", CachePath: cache, Poll: time.Hour}, zap.NewNop())
	s.fetch = fetch
	return s
}

func snapshotOf(version int64, users ...string) *Snapshot {
	snap := &Snapshot{Settings: map[string]json.RawMessage{"throttle": json.RawMessage(`{"enabled":true}`)}, Users: map[string]auth.UserEntry{}, Versions: map[string]int64{"proxy-1": version}}
	for _, u := range users {
		snap.Users[u] = auth.UserEntry{Iterations: auth.MinIterations, Salt: "c2FsdA==", StoredKey: "x", ServerKey: "y"}
	}
	return snap
}

func TestReloadAppliesAChangedSetOnceAndKeepsThePreviousOnAnError(t *testing.T) {
	cur := snapshotOf(1, "app-1")
	var fetchErr error
	s := fakeSource(t, "", func(context.Context) (*Snapshot, error) {
		if fetchErr != nil {
			return nil, fetchErr
		}
		c := *cur
		return &c, nil
	})
	applied := 0
	var refuse error
	s.apply = func(*Snapshot) error {
		if refuse != nil {
			return refuse
		}
		applied++
		return nil
	}
	ctx := context.Background()

	require.NoError(t, s.Reload(ctx))
	assert.Equal(t, 1, applied)
	require.NoError(t, s.Reload(ctx))
	assert.Equal(t, 1, applied, "an unchanged set is not applied again")
	assert.Equal(t, int64(1), s.Status().Applied)

	cur = snapshotOf(2, "app-1", "app-2")
	require.NoError(t, s.Reload(ctx))
	assert.Equal(t, 2, applied)
	assert.Equal(t, 2, s.Status().Users)
	assert.Equal(t, map[string]int64{"proxy-1": 2}, s.Status().Versions)

	// the store is unreachable: an error, the set in force is untouched
	fetchErr = errors.New("server selection timeout")
	assert.Error(t, s.Reload(ctx))
	st := s.Status()
	assert.Contains(t, st.LastError, "server selection timeout")
	assert.Equal(t, 2, st.Users)
	assert.Equal(t, int64(1), st.Failures)

	// a set that apply refuses is not put in force and is tried again at the next read
	fetchErr = nil
	cur = snapshotOf(3, "bad")
	refuse = errors.New("user \"bad\": bad storedKey")
	assert.Error(t, s.Reload(ctx))
	assert.Equal(t, 2, applied)
	assert.Equal(t, 2, s.Status().Users, "the users of version 2 are still in force")
	refuse = nil
	require.NoError(t, s.Reload(ctx))
	assert.Equal(t, 3, applied)
	assert.Equal(t, "", s.Status().LastError)
}

func TestTheLastGoodSetIsCachedAndUsedWhenTheStoreIsDownAtStart(t *testing.T) {
	cache := filepath.Join(t.TempDir(), "cache.json")
	up := true
	s := fakeSource(t, cache, func(context.Context) (*Snapshot, error) {
		if !up {
			return nil, errors.New("connection refused")
		}
		return snapshotOf(5, "app-1"), nil
	})
	require.NoError(t, s.Start(context.Background(), func(*Snapshot) error { return nil }))
	s.Close()
	fi, err := os.Stat(cache)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm(), "the cache holds password verifiers")

	// a new process: the store is down
	up = false
	var got *Snapshot
	s2 := fakeSource(t, cache, func(context.Context) (*Snapshot, error) { return nil, errors.New("connection refused") })
	require.NoError(t, s2.Start(context.Background(), func(sn *Snapshot) error { got = sn; return nil }))
	defer s2.Close()
	require.NotNil(t, got)
	assert.Contains(t, got.Users, "app-1")
	assert.True(t, s2.Status().FromCache)
	assert.Equal(t, 1, s2.Status().Users)

	// no cache, no store: the proxy does not start
	s3 := fakeSource(t, filepath.Join(t.TempDir(), "none.json"), func(context.Context) (*Snapshot, error) { return nil, errors.New("connection refused") })
	assert.Error(t, s3.Start(context.Background(), func(*Snapshot) error { return nil }))
	s4 := fakeSource(t, "", func(context.Context) (*Snapshot, error) { return nil, errors.New("connection refused") })
	assert.Error(t, s4.Start(context.Background(), func(*Snapshot) error { return nil }))
}

func TestACacheOfAnotherProxyIsNotUsed(t *testing.T) {
	cache := filepath.Join(t.TempDir(), "cache.json")
	s := fakeSource(t, cache, func(context.Context) (*Snapshot, error) { return snapshotOf(1), nil })
	require.NoError(t, s.Reload(context.Background()))
	s.apply = func(*Snapshot) error { return nil }
	require.NoError(t, s.Reload(context.Background()))
	require.NoError(t, s.saveCache(snapshotOf(1)))

	other := newSource(Options{URI: "mongodb://x", ProxyID: "proxy-2", CachePath: cache, Poll: time.Hour}, zap.NewNop())
	_, err := other.loadCache()
	assert.Error(t, err)
}

func TestOptionsValidate(t *testing.T) {
	ok := Options{URI: "mongodb://x", ProxyID: "p1", Poll: time.Minute}
	assert.NoError(t, ok.Validate())
	for name, o := range map[string]Options{
		"no uri": {ProxyID: "p1", Poll: time.Minute}, "no proxy id": {URI: "mongodb://x", Poll: time.Minute},
		"default as id":  {URI: "mongodb://x", ProxyID: "default", Poll: time.Minute},
		"poll too short": {URI: "mongodb://x", ProxyID: "p1", Poll: time.Millisecond}, "poll too long": {URI: "mongodb://x", ProxyID: "p1", Poll: 48 * time.Hour},
	} {
		assert.Error(t, o.Validate(), name)
	}
}

// TestAgainstADatabase reads a real store. Set METADATA_TEST_URI to a MongoDB that may be written to (the test uses a
// database of its own and drops it); without it the test is skipped.
func TestAgainstADatabase(t *testing.T) {
	uri := os.Getenv("METADATA_TEST_URI")
	if uri == "" {
		t.Skip("METADATA_TEST_URI is not set")
	}
	dbName := "proxy_meta_test_" + time.Now().UTC().Format("150405")
	s, err := New(Options{URI: uri, DB: dbName, ProxyID: "proxy-1", Poll: time.Hour}, zap.NewNop())
	require.NoError(t, err)
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	db := s.client.Database(dbName)
	defer func() { _ = db.Drop(context.Background()) }()

	_, err = db.Collection(SettingsCollection).InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "default"}, {Key: "version", Value: 1}, {Key: "throttle", Value: bson.D{{Key: "enabled", Value: true}, {Key: "enforce", Value: false}}}},
		bson.D{{Key: "_id", Value: "proxy-1"}, {Key: "version", Value: 2}, {Key: "databases", Value: bson.D{{Key: "reports", Value: "app-0001"}}}},
		bson.D{{Key: "_id", Value: "proxy-2"}, {Key: "version", Value: 9}, {Key: "throttle", Value: bson.D{{Key: "enabled", Value: false}}}},
	})
	require.NoError(t, err)
	e, err := auth.NewEntry("pw", 0, []string{"app_0001"})
	require.NoError(t, err)
	_, err = db.Collection(UsersCollection).InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "app-0001"}, {Key: "iterations", Value: e.Iterations}, {Key: "salt", Value: e.Salt}, {Key: "storedKey", Value: e.StoredKey}, {Key: "serverKey", Value: e.ServerKey}, {Key: "databases", Value: e.Databases}},
		bson.D{{Key: "_id", Value: "app-0002"}, {Key: "disabled", Value: true}},
	})
	require.NoError(t, err)

	var got *Snapshot
	require.NoError(t, s.Start(ctx, func(sn *Snapshot) error { got = sn; return nil }))
	require.NotNil(t, got)
	assert.JSONEq(t, `{"enabled":true,"enforce":false}`, string(got.Settings["throttle"]))
	assert.JSONEq(t, `{"reports":"app-0001"}`, string(got.Settings["databases"]))
	assert.Equal(t, map[string]int64{"default": 1, "proxy-1": 2}, got.Versions)
	assert.Len(t, got.Users, 1)

	// a change in the store is seen by the next reload
	_, err = db.Collection(SettingsCollection).UpdateOne(ctx, bson.D{{Key: "_id", Value: "proxy-1"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "version", Value: 3}}}})
	require.NoError(t, err)
	require.NoError(t, s.Reload(ctx))
	assert.Equal(t, int64(3), s.Status().Versions["proxy-1"])
}
