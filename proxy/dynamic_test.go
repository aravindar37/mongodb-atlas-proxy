// This file is derived from mongobetween (https://github.com/coinbase/mongobetween), licensed under the Apache
// License, Version 2.0. It has been modified by the mongodb-atlas-proxy authors; see NOTICE for a summary of the changes.

package proxy

import (
	"go.uber.org/zap"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/aravindar37/mongodb-atlas-proxy/throttle"
)

func TestDynamic(t *testing.T) {
	json := `{
	  "Clusters": {
		":12345": {
		  "DisableWrites": true,
		  "RedirectTo": ""
		},
		"/var/tmp/mongo.sock": {
		  "DisableWrites": false,
		  "RedirectTo": "/var/tmp/another.sock"
		}
	  }
	}`
	f, err := os.CreateTemp("", "*.json")
	assert.Nil(t, err)
	defer func() {
		_ = os.Remove(f.Name())
	}()
	_, err = f.Write([]byte(json))
	assert.Nil(t, err)
	err = f.Close()
	assert.Nil(t, err)

	d, err := NewDynamic(f.Name(), zap.L())
	assert.Nil(t, err)

	dy := d.ForAddress(":12345")
	assert.True(t, dy.DisableWrites)
	assert.Equal(t, dy.RedirectTo, "")

	dy = d.ForAddress("/var/tmp/mongo.sock")
	assert.False(t, dy.DisableWrites)
	assert.Equal(t, dy.RedirectTo, "/var/tmp/another.sock")

	dy = d.ForAddress("non-existent")
	assert.False(t, dy.DisableWrites)
	assert.Equal(t, dy.RedirectTo, "")
}

func TestDynamicConfigCarriesTheThrottleLimits(t *testing.T) {
	f, err := os.CreateTemp("", "*.json")
	assert.Nil(t, err)
	defer func() { _ = os.Remove(f.Name()) }()
	_, err = f.Write([]byte(`{
	  "telemetry": {"enabled": true},
	  "throttle": {"enabled": true, "enforce": true,
	    "default": {"ops_per_sec": 50, "max_delay": "250ms", "mode": "delay"},
	    "apps": {"app-0007": {"ops_per_sec": 200}},
	    "_unknown": {"ops_per_sec": 5, "mode": "reject"}}
	}`))
	assert.Nil(t, err)
	assert.Nil(t, f.Close())

	d, err := NewDynamic(f.Name(), zap.NewNop())
	assert.Nil(t, err)
	cfg, ok := d.Config()
	assert.True(t, ok)
	if assert.NotNil(t, cfg.Throttle) {
		assert.True(t, cfg.Throttle.Enabled && cfg.Throttle.Enforce)
		assert.Equal(t, 50.0, *cfg.Throttle.Default.OpsPerSec)
		assert.Equal(t, 200.0, *cfg.Throttle.Apps["app-0007"].OpsPerSec)
		assert.Equal(t, "reject", cfg.Throttle.Unknown.Mode)
		m := throttle.NewManager()
		assert.Nil(t, m.SetConfig(*cfg.Throttle), "what the file carries is a valid configuration")
	}
	assert.NotNil(t, cfg.Telemetry, "the other parts are read as before")
}

func TestHonorReadPreferenceFlagAndClusterOverride(t *testing.T) {
	f, err := os.CreateTemp("", "*.json")
	assert.Nil(t, err)
	defer func() { _ = os.Remove(f.Name()) }()
	_, err = f.Write([]byte(`{"Clusters": {":1": {"ReadPreference": "honor"}, ":2": {"ReadPreference": "primary"}, ":3": {}}}`))
	assert.Nil(t, err)
	assert.Nil(t, f.Close())

	d, err := NewDynamic(f.Name(), zap.NewNop())
	assert.Nil(t, err)

	// the default is on: only a cluster that says "primary" does not
	assert.True(t, d.HonorReadPreference(":1"))
	assert.False(t, d.HonorReadPreference(":2"))
	assert.True(t, d.HonorReadPreference(":3"))
	assert.True(t, d.HonorReadPreference("unknown"))

	// the flag is off: only a cluster that says "honor" honors it
	d.SetHonorReadPreference(false)
	assert.True(t, d.HonorReadPreference(":1"))
	assert.False(t, d.HonorReadPreference(":2"))
	assert.False(t, d.HonorReadPreference(":3"))
	assert.False(t, d.HonorReadPreference("unknown"))

	// the flag is on: only a cluster that says "primary" does not
	d.SetHonorReadPreference(true)
	assert.True(t, d.HonorReadPreference(":1"))
	assert.False(t, d.HonorReadPreference(":2"))
	assert.True(t, d.HonorReadPreference(":3"))
	assert.True(t, d.HonorReadPreference("unknown"))
}
