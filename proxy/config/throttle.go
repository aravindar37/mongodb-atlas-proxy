// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package config

import (
	"errors"
	"flag"
	"time"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/throttle"
)

// throttleFlags are the throttling settings from the command line: the master switch and the default limits. Per-app
// limits, patterns and the other details come from the "throttle" part of the dynamic configuration file.
type throttleFlags struct {
	enabled     bool
	enforce     bool
	ops         float64
	burst       int
	mode        string
	maxDelay    time.Duration
	maxInflight int
	unknownOps  float64
}

func (f *throttleFlags) register() {
	flag.BoolVar(&f.enabled, "throttle", false, "Turn the per-app limiter on. It decides and counts every request but lets all of them through until -throttle-enforce (or enforce in the dynamic file)")
	flag.BoolVar(&f.enforce, "throttle-enforce", false, "Apply the limits: delay or refuse the requests of an app that is over its limit")
	flag.Float64Var(&f.ops, "throttle-ops-per-sec", 0, "Default limit of an app, in commands per second (0: none)")
	flag.IntVar(&f.burst, "throttle-burst", 0, "How much of a spike the default limit absorbs (0: twice the rate)")
	flag.StringVar(&f.mode, "throttle-mode", throttle.ModeDelay, "What an app over its limit gets: delay (wait up to -throttle-max-delay, then refuse) or reject (refuse at once)")
	flag.DurationVar(&f.maxDelay, "throttle-max-delay", 500*time.Millisecond, "Longest wait in mode delay")
	flag.IntVar(&f.maxInflight, "throttle-max-inflight", 0, "Default limit of operations of one app running at once at Atlas (0: none)")
	flag.Float64Var(&f.unknownOps, "throttle-unknown-ops-per-sec", -1, "Limit of the requests that name no app (_unknown), in commands per second (-1: the default limit, 0: none)")
}

// config turns the flags into the starting configuration of the limiter.
func (f *throttleFlags) config() (throttle.Config, error) {
	if f.ops < 0 || f.burst < 0 || f.maxInflight < 0 || f.maxDelay < 0 {
		return throttle.Config{}, errors.New("throttle limits cannot be negative")
	}
	d := throttle.Duration(f.maxDelay)
	r := throttle.Rule{Mode: f.mode, MaxDelay: &d}
	if f.ops > 0 {
		r.OpsPerSec = &f.ops
	}
	if f.burst > 0 {
		r.Burst = &f.burst
	}
	if f.maxInflight > 0 {
		r.MaxInflight = &f.maxInflight
	}
	cfg := throttle.Config{Enabled: f.enabled, Enforce: f.enforce, Default: r}
	if f.unknownOps >= 0 {
		u := f.unknownOps
		cfg.Unknown = &throttle.Rule{OpsPerSec: &u}
	}
	// the same checks as for a configuration that arrives in the dynamic file
	if err := throttle.NewManager().SetConfig(cfg); err != nil {
		return throttle.Config{}, err
	}
	return cfg, nil
}
