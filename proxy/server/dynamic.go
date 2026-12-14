// This file is derived from mongobetween (https://github.com/coinbase/mongobetween), licensed under the Apache
// License, Version 2.0. It has been modified by the mongodb-atlas-proxy authors; see NOTICE for a summary of the changes.

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/throttle"
)

type Dynamic struct {
	primaryOnly atomic.Bool // the -honor-read-preference=false flag; a cluster can override it. Zero value: honor
	config      *DynamicClusters
	mutex       sync.RWMutex
	onUpdate    func(DynamicClusters)
	url         string      // the file or URL that is polled (empty: none; the configuration may still be set with Set)
	log         *zap.Logger // for PollNow
}

type DynamicClusters struct {
	Clusters map[string]DynamicCluster

	// Throttle replaces the limits of the limiter while the proxy runs (the proxy must have been started with -throttle).
	// Absent: the limits from the command line stay.
	Throttle *throttle.Config `json:"throttle,omitempty"`

	// Telemetry switches per-app telemetry on or off and changes its level while the proxy is running.
	Telemetry *DynamicTelemetry `json:",omitempty"`

	// Databases assigns databases to apps (database name to app name), so that an app, one that logs in with a
	// certificate too, can own several databases (used with -enforce-db). Absent: the assignments stay as they are; an
	// empty object removes them.
	Databases map[string]string `json:"databases,omitempty"`
}

type DynamicTelemetry struct {
	Enabled *bool
	Level   string // counts, latency or requests
}

type DynamicCluster struct {
	DisableWrites bool
	RedirectTo    string

	// ReadPreference says what the proxy does with the read preference that an app sends: "honor" sends a read that asks
	// for a secondary to a server that matches it (the default), "primary" sends every request to the primary. Empty: the
	// setting of the -honor-read-preference flag, which is on unless it is set to false.
	ReadPreference string `json:",omitempty"`
}

const (
	ReadPreferenceHonor   = "honor"
	ReadPreferencePrimary = "primary"
)

// How often the dynamic file and the users file are read again, unless told otherwise, and the limits of the setting.
const (
	DefaultPollInterval = 10 * time.Second
	MinPollInterval     = time.Second
	MaxPollInterval     = 24 * time.Hour
)

// ValidatePollInterval checks a poll interval setting: a loop that polls without a pause would read the file all the time.
func ValidatePollInterval(name string, d time.Duration) error {
	if d < MinPollInterval || d > MaxPollInterval {
		return fmt.Errorf("%s must be between %s and %s, not %s", name, MinPollInterval, MaxPollInterval, d)
	}
	return nil
}

// NewDynamic reads the dynamic configuration (a file or a URL; empty: none) and polls it every DefaultPollInterval.
func NewDynamic(url string, log *zap.Logger) (*Dynamic, error) {
	return NewDynamicEvery(url, log, DefaultPollInterval)
}

// NewDynamicEvery is NewDynamic with the interval at which the source is read again.
func NewDynamicEvery(url string, log *zap.Logger, every time.Duration) (*Dynamic, error) {
	if err := ValidatePollInterval("the dynamic poll interval", every); err != nil {
		return nil, err
	}
	d := Dynamic{}
	err := d.start(url, log, every)
	if err != nil {
		return nil, err
	}
	return &d, nil
}

// OnUpdate registers a function that is called with the configuration every time it is polled successfully.
func (d *Dynamic) OnUpdate(f func(DynamicClusters)) {
	d.mutex.Lock()
	d.onUpdate = f
	d.mutex.Unlock()
}

// Config returns the last configuration that was loaded, if any.
func (d *Dynamic) Config() (DynamicClusters, bool) {
	d.mutex.RLock()
	defer d.mutex.RUnlock()
	if d.config == nil {
		return DynamicClusters{}, false
	}
	return *d.config, true
}

// SetHonorReadPreference sets what a cluster does when its dynamic configuration does not say.
func (d *Dynamic) SetHonorReadPreference(honor bool) { d.primaryOnly.Store(!honor) }

// HonorReadPreference reports whether reads that ask for a secondary go to one, for the cluster of an address.
func (d *Dynamic) HonorReadPreference(address string) bool {
	return d.honorFor(d.ForAddress(address))
}

func (d *Dynamic) honorFor(c DynamicCluster) bool {
	switch c.ReadPreference {
	case ReadPreferenceHonor:
		return true
	case ReadPreferencePrimary:
		return false
	}
	return !d.primaryOnly.Load()
}

func (d *Dynamic) ForAddress(address string) DynamicCluster {
	d.mutex.RLock()
	defer d.mutex.RUnlock()

	if d.config != nil && d.config.Clusters != nil {
		if v, ok := d.config.Clusters[address]; ok {
			return v
		}
	}

	return DynamicCluster{}
}

func (d *Dynamic) start(url string, log *zap.Logger, every time.Duration) error {
	d.log = log
	if url == "" {
		return nil
	}
	d.url = url

	// poll at least once in the main thread
	if err := d.poll(url, log); err != nil {
		return err
	}

	go func() {
		for {
			time.Sleep(every)
			if err := d.poll(url, log); err != nil {
				log.Error("Error polling dynamic URL", zap.String("url", redact(url)), zap.Error(err))
			}
		}
	}()

	return nil
}

// PollNow reads the file or URL again at once, instead of waiting for the next poll. It does nothing when there is none.
func (d *Dynamic) PollNow() error {
	if d.url == "" {
		return nil
	}
	return d.poll(d.url, d.log)
}

func (d *Dynamic) poll(url string, log *zap.Logger) error {
	body, err := readSource(context.Background(), url)
	if err != nil {
		return err
	}

	config := DynamicClusters{}
	if err = json.Unmarshal(body, &config); err != nil {
		return err
	}
	d.Set(config)
	return nil
}

// Set makes config the dynamic configuration, as if it had been polled: used when it does not come from a file or a URL
// (the metadata store). The registered OnUpdate function is called with it.
func (d *Dynamic) Set(config DynamicClusters) {
	log := d.log
	if log == nil {
		log = zap.NewNop()
	}
	d.mutex.Lock()
	newConfig, _ := json.Marshal(config)
	if d.config == nil {
		log.Info("Loaded dynamic config", zap.String("config", string(newConfig)))
	} else {
		oldConfig, _ := json.Marshal(*d.config)
		if !bytes.Equal(oldConfig, newConfig) {
			log.Info("Updated dynamic config", zap.String("config", string(newConfig)), zap.String("old_config", string(oldConfig)))
		}
	}

	d.config = &config
	onUpdate := d.onUpdate
	d.mutex.Unlock()

	if onUpdate != nil {
		onUpdate(config)
	}
}
