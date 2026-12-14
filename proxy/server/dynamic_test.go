// This file is derived from mongobetween (https://github.com/coinbase/mongobetween), licensed under the Apache
// License, Version 2.0. It has been modified by the mongodb-atlas-proxy authors; see NOTICE for a summary of the changes.

package server

import (
	"fmt"
	"go.uber.org/zap"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/throttle"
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

func TestDynamicPollInterval(t *testing.T) {
	assert.NotNil(t, ValidatePollInterval("x", 0))
	assert.NotNil(t, ValidatePollInterval("x", 999*time.Millisecond))
	assert.NotNil(t, ValidatePollInterval("x", 25*time.Hour))
	assert.Nil(t, ValidatePollInterval("x", time.Second))
	assert.Nil(t, ValidatePollInterval("x", DefaultPollInterval))
	_, err := NewDynamicEvery("", zap.NewNop(), 0)
	assert.NotNil(t, err, "an interval of 0 would read the file without a pause")

	f, err := os.CreateTemp("", "*.json")
	assert.Nil(t, err)
	defer func() { _ = os.Remove(f.Name()) }()
	write := func(v string) {
		assert.Nil(t, os.WriteFile(f.Name(), []byte(fmt.Sprintf(`{"Clusters": {":1": {"DisableWrites": %s}}}`, v)), 0o600))
	}
	write("false")
	d, err := NewDynamicEvery(f.Name(), zap.NewNop(), time.Second)
	assert.Nil(t, err)
	assert.False(t, d.ForAddress(":1").DisableWrites)
	write("true")
	// the default of 10 s would take much longer than this
	assert.Eventually(t, func() bool { return d.ForAddress(":1").DisableWrites }, 4*time.Second, 100*time.Millisecond,
		"a change is picked up within the configured interval")
}

func TestDynamicDatabasesPollNowAndSet(t *testing.T) {
	f, err := os.CreateTemp("", "*.json")
	assert.Nil(t, err)
	defer func() { _ = os.Remove(f.Name()) }()
	_, err = f.WriteString(`{"databases":{"reports":"app-0001"}}`)
	assert.Nil(t, err)
	assert.Nil(t, f.Close())

	d, err := NewDynamic(f.Name(), zap.NewNop())
	assert.Nil(t, err)
	var seen []DynamicClusters
	d.OnUpdate(func(c DynamicClusters) { seen = append(seen, c) })
	cfg, _ := d.Config()
	assert.Equal(t, map[string]string{"reports": "app-0001"}, cfg.Databases)

	// PollNow reads the file again without waiting for the poll interval
	assert.Nil(t, os.WriteFile(f.Name(), []byte(`{"databases":{"reports":"app-0002"}}`), 0o600))
	assert.Nil(t, d.PollNow())
	cfg, _ = d.Config()
	assert.Equal(t, "app-0002", cfg.Databases["reports"])
	assert.Len(t, seen, 1)

	// a broken file is an error and the configuration stays
	assert.Nil(t, os.WriteFile(f.Name(), []byte(`{broken`), 0o600))
	assert.Error(t, d.PollNow())
	cfg, _ = d.Config()
	assert.Equal(t, "app-0002", cfg.Databases["reports"])

	// Set takes a configuration from somewhere else (the metadata store) and calls the same function
	d.Set(DynamicClusters{Databases: map[string]string{"x": "app-9"}})
	cfg, _ = d.Config()
	assert.Equal(t, map[string]string{"x": "app-9"}, cfg.Databases)
	assert.Len(t, seen, 2)

	// no file or URL: PollNow does nothing
	none, err := NewDynamic("", zap.NewNop())
	assert.Nil(t, err)
	assert.Nil(t, none.PollNow())
}
