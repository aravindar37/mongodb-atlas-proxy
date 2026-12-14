// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package config

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/auth"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/metadata"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/server"
)

func snapshot(t *testing.T, settings map[string]string, users map[string]auth.UserEntry) *metadata.Snapshot {
	t.Helper()
	s := &metadata.Snapshot{Settings: map[string]json.RawMessage{}, Users: users, Versions: map[string]int64{}}
	for k, v := range settings {
		s.Settings[k] = json.RawMessage(v)
	}
	return s
}

func metadataConfig(t *testing.T) (*Config, *server.Dynamic) {
	t.Helper()
	d, err := server.NewDynamic("", zap.NewNop())
	require.NoError(t, err)
	sec := &server.Security{Users: auth.NewStore(), Policy: &auth.Policy{}}
	return &Config{sec: sec, metaUsers: true, dyn: d}, d
}

func TestASnapshotIsPutInForceAsAWhole(t *testing.T) {
	c, d := metadataConfig(t)
	entry, err := auth.NewEntry("pw", 0, []string{"app_0001"})
	require.NoError(t, err)

	good := snapshot(t, map[string]string{
		"throttle":  `{"enabled":true,"enforce":false,"default":{"ops_per_sec":50,"burst":100,"mode":"reject"}}`,
		"Telemetry": `{"Level":"counts"}`,
		"databases": `{"reports":"app-0001"}`,
		"Clusters":  `{":27016":{"DisableWrites":true}}`,
	}, map[string]auth.UserEntry{"app-0001": entry})
	require.NoError(t, c.applySnapshot(d, good))
	cur, _ := d.Config()
	c.applyDatabases(cur, zap.NewNop()) // what the OnUpdate function does in a running proxy

	_, ok := c.sec.Users.Lookup("app-0001")
	assert.True(t, ok, "the users came in")
	cfg, ok := d.Config()
	require.True(t, ok)
	require.NotNil(t, cfg.Throttle)
	assert.True(t, cfg.Throttle.Enabled)
	assert.Equal(t, map[string]string{"reports": "app-0001"}, cfg.Databases)
	assert.True(t, d.ForAddress(":27016").DisableWrites)
	assert.True(t, c.sec.Policy.Owns("app-0001", nil, "reports"), "the database assignment reached the policy")
}

func TestASnapshotWithOneBadPartChangesNothing(t *testing.T) {
	c, d := metadataConfig(t)
	entry, err := auth.NewEntry("pw", 0, nil)
	require.NoError(t, err)
	require.NoError(t, c.applySnapshot(d, snapshot(t, map[string]string{"databases": `{"reports":"app-0001"}`}, map[string]auth.UserEntry{"app-0001": entry})))

	bad := map[string]*metadata.Snapshot{
		"unknown setting":  snapshot(t, map[string]string{"throtle": `{}`}, map[string]auth.UserEntry{"new": entry}),
		"bad throttle":     snapshot(t, map[string]string{"throttle": `{"enabled":true,"default":{"ops_per_sec":-1,"burst":1,"mode":"reject"}}`}, map[string]auth.UserEntry{"new": entry}),
		"bad level":        snapshot(t, map[string]string{"Telemetry": `{"Level":"verbose"}`}, map[string]auth.UserEntry{"new": entry}),
		"bad user":         snapshot(t, map[string]string{"databases": `{"x":"app-9"}`}, map[string]auth.UserEntry{"new": {Iterations: 10}}),
		"settings not obj": snapshot(t, map[string]string{"databases": `[1]`}, nil),
	}
	for name, s := range bad {
		assert.Error(t, c.applySnapshot(d, s), name)
	}
	_, ok := c.sec.Users.Lookup("new")
	assert.False(t, ok, "no part of a refused set is in force")
	_, ok = c.sec.Users.Lookup("app-0001")
	assert.True(t, ok)
	cfg, _ := d.Config()
	assert.Equal(t, map[string]string{"reports": "app-0001"}, cfg.Databases)
}

func TestReloadReadsTheFilesAtOnce(t *testing.T) {
	dir := t.TempDir()
	dynFile := filepath.Join(dir, "dynamic.json")
	require.NoError(t, os.WriteFile(dynFile, []byte(`{"databases":{"a":"app-1"}}`), 0o600))
	d, err := server.NewDynamic(dynFile, zap.NewNop())
	require.NoError(t, err)

	users := filepath.Join(dir, "users.json")
	e, err := auth.NewEntry("pw", 0, nil)
	require.NoError(t, err)
	b, _ := json.Marshal(auth.File{Users: map[string]auth.UserEntry{"app-1": e}})
	require.NoError(t, os.WriteFile(users, b, 0o600))
	store, err := auth.LoadStore(users)
	require.NoError(t, err)

	c := &Config{dynamic: dynFile, dyn: d, sec: &server.Security{Users: store}}
	cfg, _ := d.Config()
	assert.Equal(t, "app-1", cfg.Databases["a"])
	assert.Equal(t, 1, store.Len())

	// both files change; nothing is polled, Reload reads them now (the users file keeps its modification time)
	require.NoError(t, os.WriteFile(dynFile, []byte(`{"databases":{"a":"app-2"}}`), 0o600))
	b, _ = json.Marshal(auth.File{Users: map[string]auth.UserEntry{"app-1": e, "app-2": e}})
	st, _ := os.Stat(users)
	require.NoError(t, os.WriteFile(users, b, 0o600))
	require.NoError(t, os.Chtimes(users, st.ModTime(), st.ModTime()))

	res, err := c.Reload(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "reloaded", res["dynamic"])
	assert.Contains(t, res["users"], "2 users")
	cfg, _ = d.Config()
	assert.Equal(t, "app-2", cfg.Databases["a"])
	assert.Equal(t, 2, store.Len())

	// a users file that does not parse: an error for that source, the users stay, the other source still reloads
	require.NoError(t, os.WriteFile(users, []byte("{broken"), 0o600))
	require.NoError(t, os.WriteFile(dynFile, []byte(`{"databases":{"a":"app-3"}}`), 0o600))
	res, err = c.Reload(context.Background())
	assert.Error(t, err)
	assert.Contains(t, res["users"], "error")
	assert.Equal(t, "reloaded", res["dynamic"])
	assert.Equal(t, 2, store.Len())
}

func TestReloadWithNothingToReload(t *testing.T) {
	c := &Config{}
	res, err := c.Reload(context.Background())
	assert.NoError(t, err)
	assert.Contains(t, res["none"], "no dynamic file")
}
