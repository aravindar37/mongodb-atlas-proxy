// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package config

import (
	"os"
	"testing"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"github.com/stretchr/testify/assert"
)

func parseWith(t *testing.T, args ...string) (*Config, error) {
	t.Helper()
	oldArgs := os.Args
	defer func() { os.Args = oldArgs }()
	os.Args = append([]string{"mongodb-atlas-proxy"}, args...)
	original := newStatsdClientInit
	newStatsdClientInit = func(string) (*statsd.Client, error) { return statsd.NewWithWriter(statsdWriterWrapper{}) }
	defer func() { newStatsdClientInit = original }()
	resetFlags()
	return parseFlags()
}

const tuningCluster = "127.0.0.1:27016=mongodb://localhost:27127/database?label=c1"

func TestRetentionAndPollDefaults(t *testing.T) {
	c, err := parseWith(t, tuningCluster)
	assert.Nil(t, err)
	assert.Equal(t, 100, c.tel.ndjsonMB)
	assert.Equal(t, 1, c.tel.ndjsonKeep)
	assert.Equal(t, 10*time.Second, c.dynamicPoll)
	assert.Equal(t, 10*time.Second, c.usersPoll)
}

func TestRetentionAndPollFlags(t *testing.T) {
	c, err := parseWith(t, "-telemetry-ndjson-max-mb", "500", "-telemetry-ndjson-keep", "6",
		"-dynamic-poll-interval", "2s", "-auth-users-poll-interval", "1m", tuningCluster)
	assert.Nil(t, err)
	assert.Equal(t, 500, c.tel.ndjsonMB)
	assert.Equal(t, 6, c.tel.ndjsonKeep)
	assert.Equal(t, 2*time.Second, c.dynamicPoll)
	assert.Equal(t, time.Minute, c.usersPoll)

	c, err = parseWith(t, "-telemetry-ndjson-max-mb", "0", "-telemetry-ndjson-keep", "0", tuningCluster)
	assert.Nil(t, err, "0 is allowed: never rotate, and delete a full file")
	assert.Equal(t, 0, c.tel.ndjsonMB)
}

func TestRetentionAndPollFlagsAreChecked(t *testing.T) {
	for _, args := range [][]string{
		{"-telemetry-ndjson-max-mb", "-1"},
		{"-telemetry-ndjson-max-mb", "100001"},
		{"-telemetry-ndjson-keep", "-1"},
		{"-telemetry-ndjson-keep", "1001"},
		{"-dynamic-poll-interval", "0s"},
		{"-dynamic-poll-interval", "100ms"},
		{"-dynamic-poll-interval", "25h"},
		{"-auth-users-poll-interval", "0"},
	} {
		_, err := parseWith(t, append(args, tuningCluster)...)
		assert.NotNil(t, err, "%v", args)
	}
}

func TestStatsdCanBeSwitchedOff(t *testing.T) {
	c, err := parseWith(t, "-statsd", "off", tuningCluster)
	assert.Nil(t, err)
	assert.Nil(t, c.statsd, "no client: nothing is sent")
	c, err = parseWith(t, tuningCluster)
	assert.Nil(t, err)
	assert.NotNil(t, c.statsd)
}
