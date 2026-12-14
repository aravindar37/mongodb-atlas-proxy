// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

// Package telemetry records per-application operation counts and latency for mongodb-atlas-proxy.
//
// The request path only does atomic increments. A background goroutine turns the counters into one record per
// application per window and hands it to the sinks (log, NDJSON file, live stream). Prometheus reads the same
// counters directly, so /metrics is never a window behind.
package telemetry

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

type Level int32

const (
	LevelCounts   Level = 0 // operation counts and bytes
	LevelLatency  Level = 1 // plus latency histograms
	LevelRequests Level = 2 // plus individual records for errors, slow requests and a sample
)

func ParseLevel(s string) (Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "counts":
		return LevelCounts, nil
	case "", "latency":
		return LevelLatency, nil
	case "requests":
		return LevelRequests, nil
	}
	return 0, fmt.Errorf("invalid telemetry level %q (counts, latency or requests)", s)
}

func (l Level) String() string {
	switch l {
	case LevelCounts:
		return "counts"
	case LevelRequests:
		return "requests"
	}
	return "latency"
}

type Options struct {
	Enabled    bool
	Level      Level
	Window     time.Duration // default 10s
	SlowMs     int           // level requests: always record requests slower than this
	SampleRate float64       // level requests: share of the other requests that are recorded
	MaxApps    int           // most distinct app names tracked per cluster (0: no limit); the rest are counted as OverflowApp
}

// OverflowApp is the app name used for requests of the apps that do not fit under Options.MaxApps, so that a client
// that invents names cannot make the recorder (and the metrics) grow without limit.
const OverflowApp = "_overflow"

// Rejection reasons counted by Recorder.Reject.
const (
	RejectNotAllowed   = "not_allowed"     // source address outside the allow-list
	RejectMaxConns     = "max_connections" // listener connection limit reached
	RejectMaxConnsIP   = "max_conns_per_ip"
	RejectMessageSize  = "message_size" // length header outside the allowed range
	RejectTLS          = "tls_handshake"
	RejectAuthFailed   = "auth_failed"
	RejectUnauthorized = "unauthorized" // a command before authentication
	RejectDBDenied     = "db_denied"    // a command on a database the app does not own
	RejectIdleTimeout  = "idle_timeout" // connection closed after the idle timeout
	RejectMsgTimeout   = "message_timeout"
	RejectMaxApps      = "max_apps" // an app name beyond the limit, counted as OverflowApp
)

var rejectReasons = [...]string{RejectNotAllowed, RejectMaxConns, RejectMaxConnsIP, RejectMessageSize, RejectTLS, RejectAuthFailed,
	RejectUnauthorized, RejectDBDenied, RejectIdleTimeout, RejectMsgTimeout, RejectMaxApps}

// Obs is one finished request.
type Obs struct {
	Command, Class    string
	Role              string // primary, secondary, other, or local for a reply the proxy answered itself
	DB, Collection    string
	OK                bool
	ErrCode           int32
	Total, Upstream   time.Duration
	Wait              time.Duration
	BytesIn, BytesOut int
	Docs              int // documents or statements in a write batch (insert / update / delete), 0 otherwise
}

type Recorder struct {
	log *zap.Logger

	enabled atomic.Bool
	level   atomic.Int32
	slowNs  atomic.Int64
	sample  atomic.Uint64 // record every Nth request at level requests; 0 = none
	seq     atomic.Uint64
	window  time.Duration

	mu      sync.RWMutex
	apps    map[string]*App
	maxApps int
	perCl   map[string]int // apps per cluster, for maxApps

	rejected [len(rejectReasons)]atomic.Int64                 // by rejectReasons
	extras   map[string]func() interface{}                    // more parts of /status, for example the limiter
	reload   func(context.Context) (map[string]string, error) // POST /reload

	sinks  []Sink
	hub    *Hub
	events chan []byte
	// Dropped counts request events and windows that could not be handed to a sink.
	Dropped atomic.Int64

	stop chan struct{}
	done sync.WaitGroup
}

func New(log *zap.Logger, o Options) *Recorder {
	if o.Window <= 0 {
		o.Window = 10 * time.Second
	}
	r := &Recorder{
		log:     log,
		window:  o.Window,
		apps:    make(map[string]*App),
		perCl:   make(map[string]int),
		maxApps: o.MaxApps,
		hub:     NewHub(),
		events:  make(chan []byte, 2048),
		stop:    make(chan struct{}),
	}
	r.enabled.Store(o.Enabled)
	r.level.Store(int32(o.Level))
	r.slowNs.Store(int64(o.SlowMs) * int64(time.Millisecond))
	r.setSample(o.SampleRate)
	return r
}

func (r *Recorder) setSample(rate float64) {
	if rate <= 0 {
		r.sample.Store(0)
		return
	}
	if rate >= 1 {
		r.sample.Store(1)
		return
	}
	r.sample.Store(uint64(math.Round(1 / rate)))
}

// AddSink registers a sink. Call before Start.
func (r *Recorder) AddSink(s Sink) { r.sinks = append(r.sinks, s) }

func (r *Recorder) Hub() *Hub             { return r.hub }
func (r *Recorder) Enabled() bool         { return r.enabled.Load() }
func (r *Recorder) SetEnabled(on bool)    { r.enabled.Store(on) }
func (r *Recorder) CurrentLevel() Level   { return Level(r.level.Load()) }
func (r *Recorder) SetLevel(l Level)      { r.level.Store(int32(l)) }
func (r *Recorder) Window() time.Duration { return r.window }

// App returns the statistics handle for an application on a cluster, creating it on first use.
func (r *Recorder) App(cluster, name string) *App {
	key := cluster + "\x00" + name
	r.mu.RLock()
	a := r.apps[key]
	r.mu.RUnlock()
	if a != nil {
		return a
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if a = r.apps[key]; a == nil {
		if r.maxApps > 0 && r.perCl[cluster] >= r.maxApps && name != OverflowApp {
			// too many names: count the request under one shared name (created even when the limit is reached)
			okey := cluster + "\x00" + OverflowApp
			if a = r.apps[okey]; a == nil {
				a = &App{cluster: cluster, name: OverflowApp}
				r.apps[okey] = a
			}
			r.rejected[rejectIndex(RejectMaxApps)].Add(1)
			return a
		}
		a = &App{cluster: cluster, name: name}
		r.apps[key] = a
		r.perCl[cluster]++
	}
	return a
}

// SetReload sets what POST /reload does on the admin listener: f reads the configuration sources again and returns what
// happened to each and an error if any failed. Without it the route answers 404. Call before the admin listener starts.
func (r *Recorder) SetReload(f func(context.Context) (map[string]string, error)) { r.reload = f }

// SetStatusExtra adds a part to /status that f computes when it is asked for. Call before the admin listener starts.
func (r *Recorder) SetStatusExtra(name string, f func() interface{}) {
	if r.extras == nil {
		r.extras = map[string]func() interface{}{}
	}
	r.extras[name] = f
}

// Reject counts a rejected connection or request by reason (one of the Reject constants).
func (r *Recorder) Reject(reason string) {
	if r == nil {
		return
	}
	if i := rejectIndex(reason); i >= 0 {
		r.rejected[i].Add(1)
	}
}

func rejectIndex(reason string) int {
	for i, n := range rejectReasons {
		if n == reason {
			return i
		}
	}
	return -1
}

func (r *Recorder) listApps() []*App {
	r.mu.RLock()
	out := make([]*App, 0, len(r.apps))
	for _, a := range r.apps {
		out = append(out, a)
	}
	r.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].cluster != out[j].cluster {
			return out[i].cluster < out[j].cluster
		}
		return out[i].name < out[j].name
	})
	return out
}

// Begin marks a request in flight. It returns whether it did, to pass to Finish.
func (r *Recorder) Begin(a *App) bool {
	if !r.enabled.Load() {
		return false
	}
	v := a.inflight.Add(1)
	for {
		m := a.inflightMax.Load()
		if v <= m || a.inflightMax.CompareAndSwap(m, v) {
			break
		}
	}
	return true
}

// Finish records a finished request. It is safe to call from many goroutines and does not allocate at levels counts
// and latency.
func (r *Recorder) Finish(a *App, began bool, o Obs) {
	if began {
		a.inflight.Add(-1)
	}
	if !r.enabled.Load() {
		return
	}
	lvl := Level(r.level.Load())
	res := 0
	if !o.OK {
		res = 1
	}
	a.ops[cmdIdx(o.Command)][targetIdx(o.Role)][res].Add(1)
	cs := &a.cls[classIdx(o.Class)]
	cs.n.Add(1)
	if !o.OK {
		cs.err.Add(1)
		a.noteErr(o.ErrCode)
	}
	if o.Docs > 0 && o.OK {
		a.docs[cmdIdx(o.Command)].Add(int64(o.Docs))
	}
	a.bytesIn.Add(int64(o.BytesIn))
	a.bytesOut.Add(int64(o.BytesOut))
	if lvl >= LevelLatency {
		cs.observe(serTotal, o.Total)
		if o.Role != "local" {
			cs.observe(serUpstream, o.Upstream)
			cs.observe(serWait, o.Wait)
		}
	}
	if lvl >= LevelRequests {
		r.maybeRequest(a, o)
	}
}

type requestEvent struct {
	Kind       string  `json:"kind"`
	TS         string  `json:"ts"`
	Cluster    string  `json:"cluster"`
	App        string  `json:"app"`
	DB         string  `json:"db,omitempty"`
	Collection string  `json:"collection,omitempty"`
	Command    string  `json:"command"`
	Class      string  `json:"class"`
	Target     string  `json:"target"`
	OK         bool    `json:"ok"`
	ErrCode    int32   `json:"err_code,omitempty"`
	TotalMs    float64 `json:"total_ms"`
	UpstreamMs float64 `json:"upstream_ms"`
	WaitMs     float64 `json:"wait_ms"`
	BytesIn    int     `json:"bytes_in"`
	BytesOut   int     `json:"bytes_out"`
}

// maybeRequest records errors, slow requests and a sample. It never records filters, documents or other payload values.
func (r *Recorder) maybeRequest(a *App, o Obs) {
	pick := !o.OK || int64(o.Total) > r.slowNs.Load()
	if !pick {
		if n := r.sample.Load(); n > 0 && r.seq.Add(1)%n == 0 {
			pick = true
		}
	}
	if !pick {
		return
	}
	ev := requestEvent{Kind: "request", TS: time.Now().UTC().Format(time.RFC3339Nano), Cluster: a.cluster, App: a.name,
		DB: o.DB, Collection: o.Collection, Command: o.Command, Class: o.Class, Target: o.Role, OK: o.OK, ErrCode: o.ErrCode,
		TotalMs: ms(o.Total), UpstreamMs: ms(o.Upstream), WaitMs: ms(o.Wait), BytesIn: o.BytesIn, BytesOut: o.BytesOut}
	b, err := json.Marshal(ev)
	if err != nil {
		return
	}
	select {
	case r.events <- b:
	default:
		r.Dropped.Add(1)
	}
}

func ms(d time.Duration) float64 { return math.Round(float64(d)/1e3) / 1e3 }

// Start launches the flusher and the request event writer.
func (r *Recorder) Start() {
	r.done.Add(2)
	go func() {
		defer r.done.Done()
		t := time.NewTicker(r.window)
		defer t.Stop()
		last := time.Now()
		for {
			select {
			case now := <-t.C:
				r.flush(now, now.Sub(last))
				last = now
			case <-r.stop:
				now := time.Now()
				r.flush(now, now.Sub(last))
				return
			}
		}
	}()
	go func() {
		defer r.done.Done()
		for {
			select {
			case b := <-r.events:
				r.write("request", b)
			case <-r.stop:
				for {
					select {
					case b := <-r.events:
						r.write("request", b)
					default:
						return
					}
				}
			}
		}
	}()
}

// Close flushes the last window and closes the sinks.
func (r *Recorder) Close() {
	select {
	case <-r.stop:
		return
	default:
	}
	close(r.stop)
	r.done.Wait()
	for _, s := range r.sinks {
		s.Close()
	}
}

func (r *Recorder) write(kind string, line []byte) {
	for _, s := range r.sinks {
		if err := s.Write(kind, line); err != nil {
			r.Dropped.Add(1)
			r.log.Warn("Telemetry sink error", zap.String("sink", s.Name()), zap.Error(err))
		}
	}
	r.hub.Publish(line)
}

// Record is one application's activity in one window.
type Record struct {
	Kind        string               `json:"kind"`
	TS          string               `json:"ts"`
	WindowS     float64              `json:"window_s"`
	Cluster     string               `json:"cluster"`
	App         string               `json:"app"`
	Operations  int64                `json:"operations"` // requests of the app: all except the class handshake (what a driver sends by itself)
	Ops         map[string]int64     `json:"ops"`
	Target      map[string]int64     `json:"target"`
	Classes     map[string]*ClassRec `json:"classes"`
	Docs        map[string]int64     `json:"docs,omitempty"` // documents / statements in successful write batches, by command
	Errors      map[string]int64     `json:"errors,omitempty"`
	Throttle    map[string]int64     `json:"throttle,omitempty"`          // what the limiter decided in the window
	ThrottleMs  float64              `json:"throttle_delay_ms,omitempty"` // time requests were held back by the limiter
	BytesIn     int64                `json:"bytes_in"`
	BytesOut    int64                `json:"bytes_out"`
	Conns       int64                `json:"conns"`
	InflightMax int64                `json:"inflight_max"`
}

type ClassRec struct {
	N          int64  `json:"n"`
	Err        int64  `json:"err"`
	Ms         *Quant `json:"ms,omitempty"`          // client-facing total
	UpstreamMs *Quant `json:"upstream_ms,omitempty"` // pooled connection round trip
	WaitMs     *Quant `json:"wait_ms,omitempty"`     // server selection and checkout
}

type Quant struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
	Avg float64 `json:"avg"`
}

func r3(v float64) float64 { return math.Round(v*1000) / 1000 }

func (r *Recorder) flush(now time.Time, dt time.Duration) {
	level := Level(r.level.Load())
	for _, a := range r.listApps() {
		var cur snap
		a.load(&cur)
		var maxes [nClass][nSeries]int64
		for i := range a.cls {
			for j := 0; j < nSeries; j++ {
				maxes[i][j] = a.cls[i].max[j].Swap(0)
			}
		}
		inflightMax := a.inflightMax.Swap(a.inflight.Load())
		rec := buildRecord(a, &cur, &a.prev, maxes, level >= LevelLatency, now, dt)
		a.prev = cur
		if rec == nil {
			continue
		}
		rec.Conns = a.conns.Load()
		rec.InflightMax = inflightMax
		b, err := json.Marshal(rec)
		if err != nil {
			continue
		}
		r.write("window", b)
	}
}

func buildRecord(a *App, cur, prev *snap, maxes [nClass][nSeries]int64, latency bool, now time.Time, dt time.Duration) *Record {
	rec := &Record{Kind: "window", TS: now.UTC().Format(time.RFC3339), WindowS: r3(dt.Seconds()), Cluster: a.cluster, App: a.name,
		Ops: map[string]int64{}, Target: map[string]int64{}, Classes: map[string]*ClassRec{}}
	var total int64
	for c := range cur.ops {
		for t := range cur.ops[c] {
			for res := 0; res < 2; res++ {
				d := cur.ops[c][t][res] - prev.ops[c][t][res]
				if d <= 0 {
					continue
				}
				total += d
				rec.Ops[commandNames[c]] += d
				rec.Target[targetNames[t]] += d
			}
		}
	}
	if total == 0 {
		return nil
	}
	for i := 0; i < nClass; i++ {
		n := cur.cls[i].n - prev.cls[i].n
		if n <= 0 {
			continue
		}
		if i != classHandshake {
			rec.Operations += n
		}
		cr := &ClassRec{N: n, Err: cur.cls[i].err - prev.cls[i].err}
		if latency {
			cr.Ms = quant(&cur.cls[i], &prev.cls[i], serTotal, maxes[i][serTotal])
			cr.UpstreamMs = quant(&cur.cls[i], &prev.cls[i], serUpstream, maxes[i][serUpstream])
			cr.WaitMs = quant(&cur.cls[i], &prev.cls[i], serWait, maxes[i][serWait])
		}
		rec.Classes[classNames[i]] = cr
	}
	for code, n := range cur.errs {
		if d := n - prev.errs[code]; d > 0 {
			if rec.Errors == nil {
				rec.Errors = map[string]int64{}
			}
			rec.Errors[fmt.Sprint(code)] = d
		}
	}
	for i := range cur.thr {
		if d := cur.thr[i] - prev.thr[i]; d > 0 {
			if rec.Throttle == nil {
				rec.Throttle = map[string]int64{}
			}
			rec.Throttle[throttleNames[i]] = d
		}
	}
	rec.ThrottleMs = ms(time.Duration(cur.thrDelay - prev.thrDelay))
	for c := range cur.docs {
		if d := cur.docs[c] - prev.docs[c]; d > 0 {
			if rec.Docs == nil {
				rec.Docs = map[string]int64{}
			}
			rec.Docs[commandNames[c]] += d
		}
	}
	rec.BytesIn = cur.bytesIn - prev.bytesIn
	rec.BytesOut = cur.bytesOut - prev.bytesOut
	return rec
}

func quant(cur, prev *clsSnap, series int, maxNs int64) *Quant {
	var d [nBuckets]uint64
	for b := 0; b < nBuckets; b++ {
		d[b] = cur.h[series][b] - prev.h[series][b]
	}
	n := histCount(&d)
	if n == 0 {
		return nil
	}
	return &Quant{
		P50: r3(quantileMs(&d, 0.50)), P95: r3(quantileMs(&d, 0.95)), P99: r3(quantileMs(&d, 0.99)),
		Max: r3(float64(maxNs) / 1e6), Avg: r3(float64(cur.sum[series]-prev.sum[series]) / float64(n) / 1e6),
	}
}
