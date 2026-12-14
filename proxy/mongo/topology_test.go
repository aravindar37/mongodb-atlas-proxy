// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package mongo

import (
	"context"
	"testing"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.uber.org/zap"
)

// The proxy reads the driver's unexported "deployment" field. If a driver upgrade changes it, this test fails in CI
// (and Connect fails at start-up with the same message) instead of the proxy panicking on its first connection.
func TestExtractTopologyFromTheDriversClient(t *testing.T) {
	c, err := mongo.Connect(context.Background(), options.Client().ApplyURI("mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=100"))
	assert.Nil(t, err) // Connect does not wait for a server
	defer func() { _ = c.Disconnect(context.Background()) }()
	top, err := extractTopology(c)
	assert.Nil(t, err)
	assert.NotNil(t, top)
	assert.NotNil(t, top.Description().Servers, "a description can be read from it")
}

func TestExtractTopologySaysWhatChanged(t *testing.T) {
	type noField struct{ other int }
	_, err := topologyOf(&noField{other: 1})
	if assert.NotNil(t, err) {
		assert.Contains(t, err.Error(), `no field "deployment"`)
	}
	type wrongType struct{ deployment interface{} }
	_, err = topologyOf(&wrongType{deployment: "not a topology"})
	if assert.NotNil(t, err) {
		assert.Contains(t, err.Error(), "not a *topology.Topology")
		assert.Contains(t, err.Error(), "string")
	}
	_, err = topologyOf(&wrongType{})
	if assert.NotNil(t, err) {
		assert.Contains(t, err.Error(), "is empty")
	}
	type structField struct{ deployment struct{ x int } }
	_, err = topologyOf(&structField{deployment: struct{ x int }{x: 1}})
	assert.NotNil(t, err)
	_, err = topologyOf(noField{})
	assert.NotNil(t, err)
	_, err = topologyOf((*noField)(nil))
	assert.NotNil(t, err)
	_, err = topologyOf(nil)
	assert.NotNil(t, err)
}

func TestLocalThresholdComesFromTheConnectionString(t *testing.T) {
	sd, err := statsd.New("localhost:8125")
	assert.Nil(t, err)
	for uri, want := range map[string]time.Duration{
		"mongodb://127.0.0.1:1/":                     defaultLocalThreshold,
		"mongodb://127.0.0.1:1/?localThresholdMS=40": 40 * time.Millisecond,
	} {
		m, err := Connect(zap.NewNop(), sd, options.Client().ApplyURI(uri), false) // no ping: nothing listens on port 1
		assert.Nil(t, err)
		assert.Equal(t, want, m.localThreshold, uri)
		m.Close()
	}
}
