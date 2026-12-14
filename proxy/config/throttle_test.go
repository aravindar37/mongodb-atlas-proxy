// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/throttle"
)

func throttleDefaults() throttleFlags {
	return throttleFlags{mode: throttle.ModeDelay, maxDelay: 500 * time.Millisecond, unknownOps: -1}
}

func TestThrottleFlagsBuildTheStartingConfiguration(t *testing.T) {
	// nothing asked for: the limiter is off
	f := throttleDefaults()
	cfg, err := f.config()
	assert.Nil(t, err)
	assert.False(t, cfg.Enabled)

	// -throttle alone: on, observing, with no limit yet (it only counts exempt commands and decisions of rules from the dynamic file)
	f = throttleDefaults()
	f.enabled = true
	cfg, err = f.config()
	assert.Nil(t, err)
	assert.True(t, cfg.Enabled)
	assert.False(t, cfg.Enforce, "observe mode unless asked otherwise")
	assert.Nil(t, cfg.Default.OpsPerSec)
	assert.Nil(t, cfg.Unknown)

	f = throttleDefaults()
	f.enabled, f.enforce, f.ops, f.burst, f.mode, f.maxInflight, f.unknownOps = true, true, 50, 100, throttle.ModeReject, 20, 5
	f.maxDelay = 250 * time.Millisecond
	cfg, err = f.config()
	assert.Nil(t, err)
	assert.True(t, cfg.Enforce)
	assert.Equal(t, 50.0, *cfg.Default.OpsPerSec)
	assert.Equal(t, 100, *cfg.Default.Burst)
	assert.Equal(t, 20, *cfg.Default.MaxInflight)
	assert.Equal(t, throttle.ModeReject, cfg.Default.Mode)
	assert.Equal(t, 250*time.Millisecond, time.Duration(*cfg.Default.MaxDelay))
	assert.Equal(t, 5.0, *cfg.Unknown.OpsPerSec)

	// the limit of unknown apps can be switched off while the default stays
	f.unknownOps = 0
	cfg, _ = f.config()
	assert.Equal(t, 0.0, *cfg.Unknown.OpsPerSec)

	// the configuration is accepted by the limiter itself
	m := throttle.NewManager()
	assert.Nil(t, m.SetConfig(cfg))
	assert.True(t, m.Enforcing())
}

func TestThrottleFlagsAreChecked(t *testing.T) {
	for name, mod := range map[string]func(*throttleFlags){
		"negative rate":     func(f *throttleFlags) { f.ops = -1 },
		"negative burst":    func(f *throttleFlags) { f.burst = -1 },
		"negative inflight": func(f *throttleFlags) { f.maxInflight = -1 },
		"negative delay":    func(f *throttleFlags) { f.maxDelay = -time.Second },
		"unknown mode":      func(f *throttleFlags) { f.mode = "wait" },
	} {
		f := throttleDefaults()
		f.enabled = true
		mod(&f)
		_, err := f.config()
		assert.NotNil(t, err, name)
	}
}
