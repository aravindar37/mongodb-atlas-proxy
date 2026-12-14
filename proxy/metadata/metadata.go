// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

// Package metadata reads the proxy's settings and users from a MongoDB database (the metadata store), so that apps,
// limits and switches change without editing a file on every proxy host.
//
// The store has two collections:
//
//	settings  one document per proxy id, plus the shared document "default". A document has the shape of the dynamic
//	          configuration file (throttle, Telemetry, Clusters, databases) and optionally "version" and "updatedAt".
//	          The settings of a proxy are the default document with every top-level key that the proxy's own document
//	          has replaced by the proxy's value.
//	users     one document per app: _id is the app name, with the SCRAM-SHA-256 keys of the users file (iterations, salt,
//	          storedKey, serverKey) and optionally "databases" and "disabled".
//
// A proxy reads them at start and again every poll interval and on demand. A set that does not validate as a whole is
// refused and the previous one stays in force. The last good set is kept in a file, so that a proxy that starts while the
// store is down starts with it.
package metadata

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.uber.org/zap"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/auth"
)

const (
	DefaultDB          = "proxy_meta"
	SettingsCollection = "settings"
	UsersCollection    = "users"
	DefaultID          = "default" // the settings document that every proxy reads

	DefaultPoll = 5 * time.Minute
	MinPoll     = time.Second
	MaxPoll     = 24 * time.Hour

	fetchTimeout = 15 * time.Second
)

// metaKeys are the keys of a settings document that are not settings.
var metaKeys = map[string]bool{"_id": true, "version": true, "updatedAt": true, "comment": true}

// Options say where the store is and which proxy reads it.
type Options struct {
	URI       string // connection string of the metadata cluster (never logged)
	DB        string // database (DefaultDB)
	ProxyID   string // the proxy's id: names its settings document
	CachePath string // file for the last good set (empty: none)
	Poll      time.Duration
}

// Validate checks the options.
func (o Options) Validate() error {
	if o.URI == "" {
		return errors.New("the metadata URI is empty")
	}
	if o.ProxyID == "" {
		return errors.New("the metadata store needs a proxy id")
	}
	if o.ProxyID == DefaultID {
		return fmt.Errorf("the proxy id cannot be %q: that is the shared document", DefaultID)
	}
	if o.Poll < MinPoll || o.Poll > MaxPoll {
		return fmt.Errorf("the metadata poll interval must be between %s and %s, not %s", MinPoll, MaxPoll, o.Poll)
	}
	return nil
}

// Snapshot is everything read from the store in one go.
type Snapshot struct {
	// Settings are the merged top-level keys, as JSON (the shape of the dynamic configuration file).
	Settings map[string]json.RawMessage `json:"settings"`
	Users    map[string]auth.UserEntry  `json:"users"`
	// Versions are the "version" values of the settings documents read, by document id (0 when a document has none).
	Versions map[string]int64 `json:"versions"`
}

func (s *Snapshot) hash() string {
	b, _ := json.Marshal(s)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// Status is what the proxy reports about the store in /status.
type Status struct {
	ProxyID      string           `json:"proxy_id"`
	LastAttempt  time.Time        `json:"last_attempt"`
	LastSuccess  time.Time        `json:"last_success"`
	LastError    string           `json:"last_error,omitempty"`
	FromCache    bool             `json:"from_cache"`    // the settings in force came from the cache file, not from the store
	Users        int              `json:"users"`         // users in force
	Versions     map[string]int64 `json:"versions"`      // settings documents in force
	Applied      int64            `json:"applied"`       // times a changed set was put in force
	Failures     int64            `json:"failures"`      // reads or sets that failed
	SetHash      string           `json:"set_hash"`      // short fingerprint of the set in force
	PollInterval string           `json:"poll_interval"` // how often the store is read
}

// Source reads the store.
type Source struct {
	opts Options
	log  *zap.Logger

	client *mongo.Client
	fetch  func(ctx context.Context) (*Snapshot, error) // the database read; tests replace it

	refreshMu sync.Mutex // one refresh at a time
	apply     func(*Snapshot) error
	lastHash  string

	mu     sync.Mutex
	status Status

	trigger chan struct{}
	stop    chan struct{}
	done    sync.WaitGroup
}

// New prepares a source. It does not read the store yet (see Start); the driver connects when it is first used.
func New(opts Options, log *zap.Logger) (*Source, error) {
	if opts.DB == "" {
		opts.DB = DefaultDB
	}
	if opts.Poll == 0 {
		opts.Poll = DefaultPoll
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	client, err := mongo.Connect(context.Background(), options.Client().ApplyURI(opts.URI).SetAppName("mongodb-atlas-proxy-metadata").
		SetServerSelectionTimeout(10*time.Second).SetMaxPoolSize(2))
	if err != nil {
		return nil, fmt.Errorf("metadata store: %w", err)
	}
	s := newSource(opts, log)
	s.client = client
	s.fetch = s.fetchFromDatabase
	return s, nil
}

func newSource(opts Options, log *zap.Logger) *Source {
	return &Source{opts: opts, log: log, trigger: make(chan struct{}, 1), stop: make(chan struct{}),
		status: Status{ProxyID: opts.ProxyID, PollInterval: opts.Poll.String(), Versions: map[string]int64{}}}
}

// Start reads the store and puts the result in force with apply, then keeps reading it every poll interval. When the
// store cannot be read and there is a cached set, the cached set is put in force and the proxy starts with it; with no
// cache the error is returned. apply must accept or refuse a snapshot as a whole.
func (s *Source) Start(ctx context.Context, apply func(*Snapshot) error) error {
	s.apply = apply
	err := s.Reload(ctx)
	if err != nil {
		cached, cerr := s.loadCache()
		if cerr != nil {
			return fmt.Errorf("the metadata store cannot be read (%v) and there is no usable cache: %w", err, cerr)
		}
		if aerr := apply(cached); aerr != nil {
			return fmt.Errorf("the metadata store cannot be read (%v) and the cached set is refused: %w", err, aerr)
		}
		s.mu.Lock()
		s.status.FromCache = true
		s.status.Users, s.status.Versions = len(cached.Users), cached.Versions
		s.status.SetHash = cached.hash()[:12]
		s.mu.Unlock()
		s.refreshMu.Lock()
		s.lastHash = cached.hash()
		s.refreshMu.Unlock()
		s.log.Warn("Started with the cached metadata, the store could not be read", zap.Error(err), zap.Int("users", len(cached.Users)))
	}
	s.done.Add(1)
	go s.loop()
	return nil
}

func (s *Source) loop() {
	defer s.done.Done()
	t := time.NewTicker(s.opts.Poll)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
		case <-s.trigger:
		}
		ctx, cancel := context.WithTimeout(context.Background(), fetchTimeout+5*time.Second)
		if err := s.Reload(ctx); err != nil {
			s.log.Error("Metadata store not read, keeping the previous set", zap.Error(err))
		}
		cancel()
	}
}

// Reload reads the store now and puts a changed set in force. On an error the previous set stays. It returns when done.
func (s *Source) Reload(ctx context.Context) error {
	s.refreshMu.Lock()
	defer s.refreshMu.Unlock()
	s.mu.Lock()
	s.status.LastAttempt = time.Now()
	s.mu.Unlock()

	snap, err := s.fetch(ctx)
	if err != nil {
		s.fail(err)
		return err
	}
	h := snap.hash()
	if h == s.lastHash {
		s.mu.Lock()
		s.status.LastSuccess, s.status.LastError, s.status.FromCache = time.Now(), "", false
		s.mu.Unlock()
		return nil
	}
	if s.apply != nil {
		if err := s.apply(snap); err != nil {
			err = fmt.Errorf("the set read from the store was refused: %w", err)
			s.fail(err)
			return err
		}
	}
	s.lastHash = h
	if err := s.saveCache(snap); err != nil {
		s.log.Warn("Metadata cache not written", zap.Error(err))
	}
	s.mu.Lock()
	s.status.LastSuccess, s.status.LastError, s.status.FromCache = time.Now(), "", false
	s.status.Users, s.status.Versions, s.status.SetHash = len(snap.Users), snap.Versions, h[:12]
	s.status.Applied++
	s.mu.Unlock()
	s.log.Info("Metadata set in force", zap.String("proxy_id", s.opts.ProxyID), zap.Any("versions", snap.Versions), zap.Int("users", len(snap.Users)), zap.String("set", h[:12]))
	return nil
}

// ReloadSoon asks the loop to read the store; it does not wait.
func (s *Source) ReloadSoon() {
	select {
	case s.trigger <- struct{}{}:
	default:
	}
}

func (s *Source) fail(err error) {
	s.mu.Lock()
	s.status.LastError = err.Error()
	s.status.Failures++
	s.mu.Unlock()
}

// Status returns what is reported in /status.
func (s *Source) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.status
	st.Versions = make(map[string]int64, len(s.status.Versions))
	for k, v := range s.status.Versions {
		st.Versions[k] = v
	}
	return st
}

// Close stops the loop and closes the connection.
func (s *Source) Close() {
	select {
	case <-s.stop:
	default:
		close(s.stop)
	}
	s.done.Wait()
	if s.client != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.client.Disconnect(ctx)
	}
}

// ---- reading the database ----

func (s *Source) fetchFromDatabase(ctx context.Context) (*Snapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	db := s.client.Database(s.opts.DB, options.Database().SetReadConcern(readconcern.Majority()))

	cur, err := db.Collection(SettingsCollection).Find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: bson.A{DefaultID, s.opts.ProxyID}}}}})
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", SettingsCollection, err)
	}
	var settingsDocs []bson.Raw
	if err := cur.All(ctx, &settingsDocs); err != nil {
		return nil, fmt.Errorf("reading %s: %w", SettingsCollection, err)
	}
	ucur, err := db.Collection(UsersCollection).Find(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", UsersCollection, err)
	}
	var userDocs []bson.Raw
	if err := ucur.All(ctx, &userDocs); err != nil {
		return nil, fmt.Errorf("reading %s: %w", UsersCollection, err)
	}
	return BuildSnapshot(s.opts.ProxyID, settingsDocs, userDocs)
}

// BuildSnapshot turns the documents read from the store into a snapshot: the settings of the proxy (the default document
// overlaid by the proxy's own) and the enabled users. A document that cannot be read rejects the whole set.
func BuildSnapshot(proxyID string, settingsDocs, userDocs []bson.Raw) (*Snapshot, error) {
	snap := &Snapshot{Settings: map[string]json.RawMessage{}, Users: map[string]auth.UserEntry{}, Versions: map[string]int64{}}
	byID := map[string]bson.Raw{}
	for _, d := range settingsDocs {
		id, ok := d.Lookup("_id").StringValueOK()
		if !ok {
			return nil, errors.New("a settings document has no string _id")
		}
		byID[id] = d
	}
	for _, id := range []string{DefaultID, proxyID} { // the proxy's own document last: it wins
		d, ok := byID[id]
		if !ok {
			continue
		}
		keys, err := topLevel(d)
		if err != nil {
			return nil, fmt.Errorf("settings document %q: %w", id, err)
		}
		for k, v := range keys {
			if !metaKeys[k] {
				snap.Settings[k] = v
			}
		}
		var version int64
		if v, ok := d.Lookup("version").AsInt64OK(); ok {
			version = v
		}
		snap.Versions[id] = version
	}
	for _, d := range userDocs {
		name, ok := d.Lookup("_id").StringValueOK()
		if !ok || name == "" {
			return nil, errors.New("a user document has no string _id")
		}
		if off, ok := d.Lookup("disabled").BooleanOK(); ok && off {
			continue
		}
		keys, err := topLevel(d)
		if err != nil {
			return nil, fmt.Errorf("user %q: %w", name, err)
		}
		var e auth.UserEntry
		b, _ := json.Marshal(keys)
		if err := json.Unmarshal(b, &e); err != nil {
			return nil, fmt.Errorf("user %q: %w", name, err)
		}
		snap.Users[name] = e
	}
	return snap, nil
}

// topLevel converts a document to its top-level keys with the values as JSON (relaxed extended JSON). A number that
// holds a whole value is written without a fraction: the shell and most tools store the number 100 as a double, and the
// settings and users have integer fields that would not accept 100.0.
func topLevel(d bson.Raw) (map[string]json.RawMessage, error) {
	b, err := bson.MarshalExtJSON(d, false, false)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var top map[string]any
	if err := dec.Decode(&top); err != nil {
		return nil, err
	}
	m := make(map[string]json.RawMessage, len(top))
	for k, v := range top {
		out, err := json.Marshal(wholeNumbers(v))
		if err != nil {
			return nil, err
		}
		m[k] = out
	}
	return m, nil
}

// wholeNumbers returns v with every json.Number that has a whole value (246.0, 1e3) as an integer.
func wholeNumbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		if _, err := x.Int64(); err == nil {
			return x
		}
		if f, err := x.Float64(); err == nil && f == math.Trunc(f) && math.Abs(f) < 1<<53 {
			return json.Number(strconv.FormatInt(int64(f), 10))
		}
		return x
	case map[string]any:
		for k, e := range x {
			x[k] = wholeNumbers(e)
		}
		return x
	case []any:
		for i, e := range x {
			x[i] = wholeNumbers(e)
		}
		return x
	}
	return v
}

// ---- the cache file ----

type cacheFile struct {
	ProxyID string    `json:"proxy_id"`
	SavedAt time.Time `json:"saved_at"`
	Set     *Snapshot `json:"set"`
}

func (s *Source) saveCache(snap *Snapshot) error {
	if s.opts.CachePath == "" {
		return nil
	}
	b, err := json.Marshal(cacheFile{ProxyID: s.opts.ProxyID, SavedAt: time.Now().UTC(), Set: snap})
	if err != nil {
		return err
	}
	// written next to the file and renamed, so that a reader never sees half of it; it holds password verifiers: 0600
	tmp, err := os.CreateTemp(filepath.Dir(s.opts.CachePath), ".metadata-cache-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if err := tmp.Chmod(0o600); err != nil {
		return err
	}
	if _, err := tmp.Write(b); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), s.opts.CachePath)
}

func (s *Source) loadCache() (*Snapshot, error) {
	if s.opts.CachePath == "" {
		return nil, errors.New("no cache file is configured")
	}
	b, err := os.ReadFile(s.opts.CachePath)
	if err != nil {
		return nil, err
	}
	var c cacheFile
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("cache file %s: %w", s.opts.CachePath, err)
	}
	if c.Set == nil || c.ProxyID != s.opts.ProxyID {
		return nil, fmt.Errorf("cache file %s belongs to proxy %q, not %q", s.opts.CachePath, c.ProxyID, s.opts.ProxyID)
	}
	return c.Set, nil
}

// Keys lists the settings keys of a snapshot, sorted (for logs and tests).
func (s *Snapshot) Keys() []string {
	keys := make([]string, 0, len(s.Settings))
	for k := range s.Settings {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
