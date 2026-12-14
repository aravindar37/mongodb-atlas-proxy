// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
)

type memSink struct {
	mu    sync.Mutex
	lines map[string][][]byte
}

func newMemSink() *memSink      { return &memSink{lines: map[string][][]byte{}} }
func (m *memSink) Name() string { return "mem" }
func (m *memSink) Close()       {}
func (m *memSink) Write(kind string, line []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lines[kind] = append(m.lines[kind], append([]byte(nil), line...))
	return nil
}
func (m *memSink) records(kind string) []Record {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Record
	for _, l := range m.lines[kind] {
		var r Record
		if err := json.Unmarshal(l, &r); err == nil {
			out = append(out, r)
		}
	}
	return out
}

func newRec(level Level) (*Recorder, *memSink) {
	r := New(zap.NewNop(), Options{Enabled: true, Level: level, Window: time.Hour, SlowMs: 100, SampleRate: 0})
	s := newMemSink()
	r.AddSink(s)
	return r, s
}

func obs(cmd, class, role string, ok bool, total time.Duration) Obs {
	return Obs{Command: cmd, Class: class, Role: role, OK: ok, Total: total, Upstream: total / 2, Wait: total / 10, BytesIn: 100, BytesOut: 400}
}

func TestBucketsAreMonotonicAndQuantilesAccurate(t *testing.T) {
	assert.Equal(t, 0, bucketOf(50_000))
	assert.Equal(t, 0, bucketOf(histMinNs))
	assert.Equal(t, nBuckets-1, bucketOf(int64(10*time.Minute)))
	prev := 0
	for ns := int64(1_000); ns < int64(2*time.Minute); ns = ns * 11 / 10 {
		b := bucketOf(ns)
		assert.GreaterOrEqual(t, b, prev)
		prev = b
	}

	var h [nBuckets]uint64
	for i := 1; i <= 1000; i++ { // 1ms .. 1000ms, uniform
		h[bucketOf(int64(i)*int64(time.Millisecond))]++
	}
	p50, p99 := quantileMs(&h, 0.5), quantileMs(&h, 0.99)
	assert.InDelta(t, 500, p50, 500*0.13, "p50 within one bucket (12%)")
	assert.InDelta(t, 990, p99, 990*0.13, "p99 within one bucket")
	assert.Equal(t, 0.0, quantileMs(&[nBuckets]uint64{}, 0.5))
}

func TestWindowRecordCountsAndLatency(t *testing.T) {
	r, sink := newRec(LevelLatency)
	a := r.App("atlas-1", "app-0007")

	for i := 0; i < 90; i++ {
		r.Finish(a, false, obs("find", "read", "primary", true, 5*time.Millisecond))
	}
	for i := 0; i < 10; i++ {
		r.Finish(a, false, obs("find", "read", "secondary", true, 50*time.Millisecond))
	}
	for i := 0; i < 20; i++ {
		r.Finish(a, false, obs("insert", "write", "primary", true, 8*time.Millisecond))
	}
	failed := obs("update", "write", "primary", false, 20*time.Millisecond)
	failed.ErrCode = 11000
	r.Finish(a, false, failed)
	r.Finish(a, false, obs("isMaster", "handshake", "local", true, 100*time.Microsecond))

	r.flush(time.Now(), 10*time.Second)
	recs := sink.records("window")
	if !assert.Len(t, recs, 1) {
		return
	}
	rec := recs[0]
	assert.Equal(t, "app-0007", rec.App)
	assert.Equal(t, "atlas-1", rec.Cluster)
	assert.Equal(t, 10.0, rec.WindowS)
	assert.Equal(t, map[string]int64{"find": 100, "insert": 20, "update": 1, "isMaster": 1}, rec.Ops)
	assert.Equal(t, map[string]int64{"primary": 111, "secondary": 10, "local": 1}, rec.Target)
	assert.Equal(t, int64(100), rec.Classes["read"].N)
	assert.Equal(t, int64(21), rec.Classes["write"].N)
	assert.Equal(t, int64(1), rec.Classes["write"].Err)
	assert.Equal(t, map[string]int64{"11000": 1}, rec.Errors)
	assert.Equal(t, int64(122*100), rec.BytesIn)
	assert.Equal(t, int64(122*400), rec.BytesOut)
	read := rec.Classes["read"]
	assert.InDelta(t, 5, read.Ms.P50, 5*0.13)
	assert.InDelta(t, 50, read.Ms.P99, 50*0.13)
	assert.InDelta(t, 50, read.Ms.Max, 0.01) // exact maximum
	assert.NotNil(t, read.UpstreamMs)
	assert.NotNil(t, read.WaitMs)
	// the proxy-answered handshake has a total time but no upstream or wait time
	hs := rec.Classes["handshake"]
	assert.NotNil(t, hs.Ms)
	assert.Nil(t, hs.UpstreamMs)
}

func TestWriteBatchDocumentsAreCounted(t *testing.T) {
	r, sink := newRec(LevelCounts)
	a := r.App("atlas-1", "app-0007")
	ins := obs("insert", "write", "primary", true, time.Millisecond)
	ins.Docs = 25
	r.Finish(a, false, ins)
	r.Finish(a, false, ins)
	upd := obs("update", "write", "primary", true, time.Millisecond)
	upd.Docs = 4
	r.Finish(a, false, upd)
	failed := obs("insert", "write", "primary", false, time.Millisecond)
	failed.Docs = 100 // a failed batch applied nothing
	r.Finish(a, false, failed)
	r.Finish(a, false, obs("find", "read", "primary", true, time.Millisecond))

	r.flush(time.Now(), 10*time.Second)
	recs := sink.records("window")
	if !assert.Len(t, recs, 1) {
		return
	}
	assert.Equal(t, map[string]int64{"insert": 3, "update": 1, "find": 1}, recs[0].Ops)
	assert.Equal(t, map[string]int64{"insert": 50, "update": 4}, recs[0].Docs)

	// the next window only carries what happened in it
	r.Finish(a, false, ins)
	r.flush(time.Now(), 10*time.Second)
	recs = sink.records("window")
	assert.Equal(t, map[string]int64{"insert": 25}, recs[len(recs)-1].Docs)

	var buf strings.Builder
	r.WritePrometheus(&buf)
	assert.Contains(t, buf.String(), `atlasproxy_app_docs_total{cluster="atlas-1",app="app-0007",cmd="insert"} 75`)
	assert.Contains(t, buf.String(), `atlasproxy_app_docs_total{cluster="atlas-1",app="app-0007",cmd="update"} 4`)
	status := r.Status()["apps"].([]map[string]any)[0]
	assert.Equal(t, map[string]int64{"insert": 75, "update": 4}, status["docs"])
}

func TestWindowsAreDeltasAndQuietAppsAreSkipped(t *testing.T) {
	r, sink := newRec(LevelLatency)
	a := r.App("c", "app-1")
	b := r.App("c", "app-2")
	for i := 0; i < 10; i++ {
		r.Finish(a, false, obs("find", "read", "primary", true, 5*time.Millisecond))
	}
	r.Finish(b, false, obs("find", "read", "primary", true, 5*time.Millisecond))
	r.flush(time.Now(), time.Second)
	assert.Len(t, sink.records("window"), 2)

	// second window: only app-1 had traffic, and only the new requests are counted
	for i := 0; i < 3; i++ {
		r.Finish(a, false, obs("find", "read", "primary", true, 200*time.Millisecond))
	}
	r.flush(time.Now(), time.Second)
	recs := sink.records("window")
	if assert.Len(t, recs, 3) {
		assert.Equal(t, "app-1", recs[2].App)
		assert.Equal(t, int64(3), recs[2].Ops["find"])
		assert.InDelta(t, 200, recs[2].Classes["read"].Ms.P50, 200*0.13, "latency is only from this window")
	}

	// third window: nothing happened, nothing is written
	r.flush(time.Now(), time.Second)
	assert.Len(t, sink.records("window"), 3)
}

func TestLevelsAndSwitch(t *testing.T) {
	r, sink := newRec(LevelCounts)
	a := r.App("c", "app-1")
	r.Finish(a, false, obs("find", "read", "primary", true, 5*time.Millisecond))
	r.flush(time.Now(), time.Second)
	rec := sink.records("window")[0]
	assert.Equal(t, int64(1), rec.Ops["find"])
	assert.Nil(t, rec.Classes["read"].Ms, "level counts has no latency")

	r.SetLevel(LevelLatency)
	r.Finish(a, false, obs("find", "read", "primary", true, 5*time.Millisecond))
	r.flush(time.Now(), time.Second)
	assert.NotNil(t, sink.records("window")[1].Classes["read"].Ms)

	r.SetEnabled(false)
	began := r.Begin(a)
	assert.False(t, began)
	r.Finish(a, began, obs("find", "read", "primary", true, 5*time.Millisecond))
	r.flush(time.Now(), time.Second)
	assert.Len(t, sink.records("window"), 2, "nothing recorded while switched off")

	r.SetEnabled(true)
	r.Finish(a, false, obs("find", "read", "primary", true, 5*time.Millisecond))
	r.flush(time.Now(), time.Second)
	assert.Len(t, sink.records("window"), 3)
}

func TestInflightConnsAndUnknownCommands(t *testing.T) {
	r, sink := newRec(LevelLatency)
	a := r.App("c", "app-1")
	a.ConnOpen()
	a.ConnOpen()
	a.ConnClose()
	began1 := r.Begin(a)
	began2 := r.Begin(a)
	assert.True(t, began1 && began2)
	assert.Equal(t, int64(2), a.inflight.Load())
	r.Finish(a, began1, obs("someFutureCommand", "other", "other", true, time.Millisecond))
	r.Finish(a, began2, obs("find", "read", "primary", true, time.Millisecond))
	assert.Equal(t, int64(0), a.inflight.Load())
	r.flush(time.Now(), time.Second)
	rec := sink.records("window")[0]
	assert.Equal(t, int64(1), rec.Conns)
	assert.Equal(t, int64(2), rec.InflightMax)
	assert.Equal(t, int64(1), rec.Ops["other"], "unknown commands are counted as other")
}

func TestRequestEventsAtLevelRequests(t *testing.T) {
	r, sink := newRec(LevelRequests)
	r.Start()
	a := r.App("c", "app-1")
	r.Finish(a, false, obs("find", "read", "primary", true, 5*time.Millisecond)) // fast and fine: not recorded (no sampling)
	slow := obs("find", "read", "primary", true, 300*time.Millisecond)
	slow.DB, slow.Collection = "app_0001", "users"
	r.Finish(a, false, slow)
	bad := obs("insert", "write", "primary", false, time.Millisecond)
	bad.ErrCode = 11000
	r.Finish(a, false, bad)
	r.Close()

	sink.mu.Lock()
	lines := sink.lines["request"]
	sink.mu.Unlock()
	if assert.Len(t, lines, 2) {
		var ev requestEvent
		assert.Nil(t, json.Unmarshal(lines[0], &ev))
		assert.Equal(t, "request", ev.Kind)
		assert.Equal(t, "app-1", ev.App)
		assert.Equal(t, "users", ev.Collection)
		assert.Equal(t, "app_0001", ev.DB)
		assert.InDelta(t, 300, ev.TotalMs, 0.01)
		assert.False(t, strings.Contains(string(lines[0]), "filter"), "no payload values are recorded")
		assert.Nil(t, json.Unmarshal(lines[1], &ev))
		assert.False(t, ev.OK)
		assert.Equal(t, int32(11000), ev.ErrCode)
	}
}

func TestSampling(t *testing.T) {
	r := New(zap.NewNop(), Options{Enabled: true, Level: LevelRequests, Window: time.Hour, SlowMs: 1000, SampleRate: 0.1})
	sink := newMemSink()
	r.AddSink(sink)
	r.Start()
	a := r.App("c", "app-1")
	for i := 0; i < 1000; i++ {
		r.Finish(a, false, obs("find", "read", "primary", true, time.Millisecond))
	}
	r.Close()
	sink.mu.Lock()
	n := len(sink.lines["request"])
	sink.mu.Unlock()
	assert.Equal(t, 100, n)
}

func TestPrometheusOutput(t *testing.T) {
	r, _ := newRec(LevelLatency)
	a := r.App("atlas-1", "app-0007")
	for i := 0; i < 5; i++ {
		r.Finish(a, false, obs("find", "read", "primary", true, 3*time.Millisecond))
	}
	r.Finish(a, false, obs("insert", "write", "primary", false, 700*time.Millisecond))
	a.ConnOpen()

	var buf bytes.Buffer
	r.WritePrometheus(&buf)
	out := buf.String()
	assert.Contains(t, out, `atlasproxy_app_ops_total{cluster="atlas-1",app="app-0007",cmd="find",target="primary",result="ok"} 5`)
	assert.Contains(t, out, `atlasproxy_app_ops_total{cluster="atlas-1",app="app-0007",cmd="insert",target="primary",result="error"} 1`)
	assert.Contains(t, out, `atlasproxy_app_request_seconds_count{cluster="atlas-1",app="app-0007",class="read"} 5`)
	assert.Contains(t, out, `atlasproxy_app_request_seconds_bucket{cluster="atlas-1",app="app-0007",class="read",le="+Inf"} 5`)
	assert.Contains(t, out, `atlasproxy_app_connections{cluster="atlas-1",app="app-0007"} 1`)
	assert.Contains(t, out, `atlasproxy_app_errors_total{cluster="atlas-1",app="app-0007",code="0"} 1`)
	assert.Contains(t, out, "atlasproxy_telemetry_enabled 1")

	// buckets are cumulative: 5 requests of 3ms are all inside le=0.005
	assert.Contains(t, out, `atlasproxy_app_request_seconds_bucket{cluster="atlas-1",app="app-0007",class="read",le="0.005"} 5`)
	assert.Contains(t, out, `atlasproxy_app_request_seconds_bucket{cluster="atlas-1",app="app-0007",class="read",le="0.001"} 0`)
	// the 700ms write is above 0.5 and below 1
	assert.Contains(t, out, `atlasproxy_app_request_seconds_bucket{cluster="atlas-1",app="app-0007",class="write",le="0.5"} 0`)
	assert.Contains(t, out, `atlasproxy_app_request_seconds_bucket{cluster="atlas-1",app="app-0007",class="write",le="1"} 1`)
}

func TestAdminHandler(t *testing.T) {
	r, _ := newRec(LevelLatency)
	a := r.App("c", "app-1")
	r.Finish(a, false, obs("find", "read", "primary", true, time.Millisecond))

	healthy := true
	h := r.AdminHandler("secret", func() bool { return healthy })

	get := func(path, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	assert.Equal(t, 200, get("/healthz", "").Code, "healthz needs no token")
	healthy = false
	assert.Equal(t, 503, get("/healthz", "").Code)
	assert.Equal(t, 401, get("/metrics", "").Code)
	assert.Equal(t, 401, get("/status", "wrong").Code)
	assert.Equal(t, 200, get("/metrics", "secret").Code)

	w := get("/status", "secret")
	assert.Equal(t, 200, w.Code)
	var st struct {
		Enabled bool `json:"enabled"`
		Apps    []struct {
			App      string `json:"app"`
			Requests int64  `json:"requests"`
		} `json:"apps"`
	}
	assert.Nil(t, json.Unmarshal(w.Body.Bytes(), &st))
	assert.True(t, st.Enabled)
	if assert.Len(t, st.Apps, 1) {
		assert.Equal(t, "app-1", st.Apps[0].App)
		assert.Equal(t, int64(1), st.Apps[0].Requests)
	}
}

func TestNDJSONSinkRotates(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "t.ndjson")
	s, err := NewNDJSONSink(path, 1, 1)
	assert.Nil(t, err)
	s.maxBytes = 200 // small, to force a rotation
	line := []byte(strings.Repeat("x", 90))
	for i := 0; i < 5; i++ {
		assert.Nil(t, s.Write("window", line))
	}
	s.Close()
	cur, _ := os.ReadFile(path)
	old, _ := os.ReadFile(path + ".1")
	// 5 lines of 91 bytes with a 200 byte limit: rotations after lines 2 and 4, one backup file is kept
	assert.Equal(t, 1, strings.Count(string(cur), "\n"))
	assert.Equal(t, 2, strings.Count(string(old), "\n"))
}

func TestNDJSONSinkKeepsTheConfiguredNumberOfFiles(t *testing.T) {
	for _, keep := range []int{0, 1, 3} {
		dir := t.TempDir()
		path := filepath.Join(dir, "t.ndjson")
		s, err := NewNDJSONSink(path, 1, keep)
		assert.Nil(t, err)
		s.maxBytes = 200 // two lines of 91 bytes per file
		for i := 0; i < 20; i++ {
			assert.Nil(t, s.Write("window", []byte(fmt.Sprintf("%090d", i))))
		}
		s.Close()
		entries, _ := os.ReadDir(dir)
		assert.Equal(t, keep+1, len(entries), "keep %d: the current file and %d older ones", keep, keep)
		// the newest data is in the current file, the oldest kept in the highest number
		cur, _ := os.ReadFile(path)
		assert.Contains(t, string(cur), fmt.Sprintf("%090d", 19))
		for n := 1; n <= keep; n++ {
			b, err := os.ReadFile(fmt.Sprintf("%s.%d", path, n))
			assert.Nil(t, err)
			prev := ""
			if n == 1 {
				prev = string(cur)
			} else {
				pb, _ := os.ReadFile(fmt.Sprintf("%s.%d", path, n-1))
				prev = string(pb)
			}
			assert.True(t, string(b) < prev, "file %d is older than file %d", n, n-1)
		}
	}
}

func TestNDJSONSinkNeverRotatesWithSizeZero(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "t.ndjson")
	s, err := NewNDJSONSink(path, 0, 1)
	assert.Nil(t, err)
	for i := 0; i < 50; i++ {
		assert.Nil(t, s.Write("window", []byte(strings.Repeat("x", 100))))
	}
	s.Close()
	entries, _ := os.ReadDir(dir)
	assert.Equal(t, 1, len(entries))
}

func TestNDJSONSinkRejectsBadRetention(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range [][2]int{{-1, 1}, {MaxNDJSONMB + 1, 1}, {100, -1}, {100, MaxNDJSONKeep + 1}} {
		_, err := NewNDJSONSink(filepath.Join(dir, "x"), tc[0], tc[1])
		assert.NotNil(t, err, "%v", tc)
	}
}

func TestHubDoesNotBlockOnSlowSubscriber(t *testing.T) {
	h := NewHub()
	ch, cancel := h.Subscribe()
	defer cancel()
	for i := 0; i < 1000; i++ { // far more than the buffer; must not block
		h.Publish([]byte("x"))
	}
	assert.Equal(t, 256, len(ch))
	assert.Equal(t, 1, h.Subscribers())
}

func TestConcurrentUseUnderRace(t *testing.T) {
	r, sink := newRec(LevelRequests)
	r.Start()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			a := r.App("c", "app-"+string(rune('a'+g%4)))
			for i := 0; i < 2000; i++ {
				began := r.Begin(a)
				r.Finish(a, began, obs("find", "read", "primary", i%50 != 0, time.Duration(i)*time.Microsecond))
			}
		}(g)
	}
	// flush and render while requests are running
	for i := 0; i < 20; i++ {
		r.flush(time.Now(), time.Second)
		var buf bytes.Buffer
		r.WritePrometheus(&buf)
		_ = r.Status()
	}
	wg.Wait()
	r.Close()
	var total int64
	for _, rec := range sink.records("window") {
		total += rec.Ops["find"]
	}
	assert.Equal(t, int64(8*2000), total, "every request shows up in exactly one window")
}

func benchFinish(b *testing.B, level Level, parallel bool) {
	r := New(zap.NewNop(), Options{Enabled: true, Level: level, Window: time.Hour, SlowMs: 1 << 30})
	a := r.App("c", "app-1")
	o := obs("find", "read", "primary", true, 3*time.Millisecond)
	b.ReportAllocs()
	b.ResetTimer()
	if parallel {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				began := r.Begin(a)
				r.Finish(a, began, o)
			}
		})
		return
	}
	for i := 0; i < b.N; i++ {
		began := r.Begin(a)
		r.Finish(a, began, o)
	}
}

func BenchmarkFinishCounts(b *testing.B)          { benchFinish(b, LevelCounts, false) }
func BenchmarkFinishLatency(b *testing.B)         { benchFinish(b, LevelLatency, false) }
func BenchmarkFinishLatencyParallel(b *testing.B) { benchFinish(b, LevelLatency, true) }

func BenchmarkFinishDisabled(b *testing.B) {
	r := New(zap.NewNop(), Options{Enabled: false})
	a := r.App("c", "app-1")
	o := obs("find", "read", "primary", true, 3*time.Millisecond)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		r.Finish(a, r.Begin(a), o)
	}
}

func TestAppNamesAreCapped(t *testing.T) {
	r := New(zap.NewNop(), Options{Enabled: true, MaxApps: 3})
	for i := 0; i < 50; i++ {
		r.App("c1", fmt.Sprintf("app-%d", i)).ConnOpen()
	}
	r.App("c2", "other").ConnOpen() // the limit is per cluster
	var names []string
	for _, a := range r.listApps() {
		names = append(names, a.cluster+"/"+a.name)
	}
	assert.Len(t, names, 3+1+1, "three names, the overflow bucket, and the other cluster: %v", names)
	assert.Contains(t, names, "c1/"+OverflowApp)
	assert.Contains(t, names, "c2/other")
	// a name that is already known keeps working after the limit is reached, and unknown ones share one bucket
	assert.Same(t, r.App("c1", "app-0"), r.App("c1", "app-0"))
	assert.Same(t, r.App("c1", "never-seen"), r.App("c1", "another-new"))
	assert.Equal(t, OverflowApp, r.App("c1", "never-seen").Name())
	assert.GreaterOrEqual(t, r.Status()["rejected"].(map[string]int64)[RejectMaxApps], int64(47), "every lookup of an extra name is counted")

	// no limit when MaxApps is 0
	r2 := New(zap.NewNop(), Options{Enabled: true})
	for i := 0; i < 50; i++ {
		r2.App("c1", fmt.Sprintf("app-%d", i))
	}
	assert.Len(t, r2.listApps(), 50)
}

func TestRejectCountersAreExported(t *testing.T) {
	r := New(zap.NewNop(), Options{Enabled: true})
	r.Reject(RejectMessageSize)
	r.Reject(RejectMessageSize)
	r.Reject(RejectAuthFailed)
	r.Reject("not a known reason") // ignored
	var nilRec *Recorder
	nilRec.Reject(RejectTLS) // a proxy without telemetry has no recorder: no panic
	assert.EqualValues(t, map[string]int64{RejectMessageSize: 2, RejectAuthFailed: 1}, r.Status()["rejected"])
	var sb strings.Builder
	r.WritePrometheus(&sb)
	assert.Contains(t, sb.String(), `atlasproxy_rejected_total{reason="message_size"} 2`)
	assert.Contains(t, sb.String(), `atlasproxy_rejected_total{reason="auth_failed"} 1`)
	assert.Contains(t, sb.String(), `atlasproxy_rejected_total{reason="tls_handshake"} 0`)
}

func TestThrottleCountersAreExported(t *testing.T) {
	r := New(zap.NewNop(), Options{Enabled: true, Level: LevelCounts, Window: time.Hour})
	a := r.App("c1", "app-1")
	// one request so that the window has something to report
	began := r.Begin(a)
	r.Finish(a, began, Obs{Command: "find", Class: "read", OK: true, Total: time.Millisecond})
	a.Throttle(ThrottleRejected, 0)
	a.Throttle(ThrottleRejected, 0)
	a.Throttle(ThrottleDelayed, 30*time.Millisecond)
	a.Throttle(ThrottleDelayed, 20*time.Millisecond)
	a.Throttle(ThrottleWouldReject, 0)
	r.SetStatusExtra("throttle", func() interface{} { return map[string]interface{}{"enabled": true} })

	st := r.Status()
	app := st["apps"].([]map[string]any)[0]
	assert.Equal(t, map[string]int64{"rejected": 2, "delayed": 2, "would_reject": 1}, app["throttle"])
	assert.InDelta(t, 50.0, app["throttle_delay_ms"], 0.001)
	assert.Equal(t, map[string]interface{}{"enabled": true}, st["throttle"])

	var sb strings.Builder
	r.WritePrometheus(&sb)
	out := sb.String()
	assert.Contains(t, out, `atlasproxy_app_throttle_total{cluster="c1",app="app-1",outcome="rejected"} 2`)
	assert.Contains(t, out, `atlasproxy_app_throttle_total{cluster="c1",app="app-1",outcome="delayed"} 2`)
	assert.NotContains(t, out, `outcome="overrun"`, "an outcome that never happened is not exported")
	assert.Contains(t, out, `atlasproxy_app_throttle_delay_seconds_total{cluster="c1",app="app-1"} 0.05`)

	// the window record carries the difference since the last window
	cur, prev := snap{}, snap{}
	a.load(&cur)
	rec := buildRecord(a, &cur, &prev, [nClass][nSeries]int64{}, false, time.Now(), 10*time.Second)
	if assert.NotNil(t, rec) {
		assert.Equal(t, map[string]int64{"rejected": 2, "delayed": 2, "would_reject": 1}, rec.Throttle)
		assert.InDelta(t, 50.0, rec.ThrottleMs, 0.001)
	}
}

func TestReloadRouteOfTheAdminListener(t *testing.T) {
	r := New(zap.NewNop(), Options{Enabled: true, Level: LevelCounts, Window: time.Hour})
	h := r.AdminHandler("secret", nil)
	do := func(method, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "/reload", nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}

	// no reload function: the route does not exist (a proxy without a source of configuration)
	assert.Equal(t, http.StatusNotFound, do(http.MethodPost, "secret").Code)

	calls := 0
	var fail error
	r.SetReload(func(context.Context) (map[string]string, error) {
		calls++
		return map[string]string{"dynamic": "reloaded"}, fail
	})
	assert.Equal(t, http.StatusUnauthorized, do(http.MethodPost, "").Code, "the token is needed")
	assert.Equal(t, http.StatusUnauthorized, do(http.MethodPost, "wrong").Code)
	assert.Equal(t, http.StatusMethodNotAllowed, do(http.MethodGet, "secret").Code, "a reload changes state: POST only")
	assert.Equal(t, 0, calls, "nothing was reloaded by the refused requests")

	w := do(http.MethodPost, "secret")
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, 1, calls)
	var body map[string]any
	assert.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	assert.Equal(t, map[string]any{"dynamic": "reloaded"}, body["reloaded"])

	fail = errors.New("not reloaded: users")
	w = do(http.MethodPost, "secret")
	assert.Equal(t, http.StatusInternalServerError, w.Code)
	assert.Contains(t, w.Body.String(), "not reloaded: users")
}
