// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package throttle

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func f(v float64) *float64 { return &v }
func i(v int) *int         { return &v }
func b(v bool) *bool       { return &v }
func dur(v time.Duration) *Duration {
	d := Duration(v)
	return &d
}

// clock is a fake clock: the maths of the buckets is tested without any sleeping.
type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newMgr(t *testing.T, cfg Config) (*Manager, *clock) {
	t.Helper()
	m := NewManager()
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	m.Now = c.now
	assert.Nil(t, m.SetConfig(cfg))
	return m, c
}

func read() Request  { return Request{Command: "find", Class: "read"} }
func write() Request { return Request{Command: "insert", Class: "write", Docs: 1} }

func TestOffUntilConfigured(t *testing.T) {
	m := NewManager()
	assert.False(t, m.Enabled())
	assert.Equal(t, Allowed, m.Limiter("c", "app-1").Admit(read(), nil).Outcome)
	assert.Nil(t, m.SetConfig(Config{Enabled: false, Default: Rule{OpsPerSec: f(1)}}))
	assert.False(t, m.Enabled())
	assert.Equal(t, Allowed, m.Limiter("c", "app-1").Admit(read(), nil).Outcome, "a rule does nothing while throttling is disabled")
}

func TestAdmittedRateEqualsTheLimit(t *testing.T) {
	// plan 7.5: a limit of 100 ops/s and a client that sends 500 ops/s; the admitted rate over 60 s is 100 plus or minus 5
	for _, mode := range []string{ModeReject, ModeDelay} {
		m, c := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(100), Burst: i(100), Mode: mode, MaxDelay: dur(500 * time.Millisecond)}})
		l := m.Limiter("c", "app-1")
		admitted := 0
		for n := 0; n < 500*60; n++ {
			c.advance(2 * time.Millisecond) // 500 requests per second
			if l.Admit(read(), nil).Outcome != Rejected {
				admitted++
			}
		}
		perSec := float64(admitted) / 60
		assert.InDelta(t, 100, perSec, 5, "mode %s: %.1f admitted per second", mode, perSec)
	}
}

func TestBurstIsAbsorbedThenRefused(t *testing.T) {
	m, c := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(10), Burst: i(30), Mode: ModeReject}})
	l := m.Limiter("c", "app-1")
	for n := 0; n < 30; n++ {
		assert.Equal(t, Allowed, l.Admit(read(), nil).Outcome, "request %d", n)
	}
	d := l.Admit(read(), nil)
	assert.Equal(t, Rejected, d.Outcome)
	assert.Equal(t, "over 10 ops/s", d.Why)
	c.advance(time.Second) // 10 tokens come back
	got := 0
	for n := 0; n < 20; n++ {
		if l.Admit(read(), nil).Outcome == Allowed {
			got++
		}
	}
	assert.Equal(t, 10, got)
}

func TestDefaultBurstIsTwiceTheRate(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(20), Mode: ModeReject}})
	l := m.Limiter("c", "a")
	ok := 0
	for n := 0; n < 100; n++ {
		if l.Admit(read(), nil).Outcome == Allowed {
			ok++
		}
	}
	assert.Equal(t, 40, ok)
}

func TestDelayWaitsForTokensUpToMaxDelay(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(10), Burst: i(1), Mode: ModeDelay, MaxDelay: dur(250 * time.Millisecond)}})
	l := m.Limiter("c", "a")
	assert.Equal(t, Allowed, l.Admit(read(), nil).Outcome)
	d := l.Admit(read(), nil) // one token every 100 ms
	assert.Equal(t, Delayed, d.Outcome)
	assert.InDelta(t, 100, d.Delay.Milliseconds(), 1)
	d = l.Admit(read(), nil)
	assert.Equal(t, Delayed, d.Outcome)
	assert.InDelta(t, 200, d.Delay.Milliseconds(), 1)
	d = l.Admit(read(), nil) // 300 ms is more than max_delay
	assert.Equal(t, Rejected, d.Outcome)
	assert.Equal(t, time.Duration(0), d.Delay)
}

func TestObserveModeDecidesAndLetsEverythingThrough(t *testing.T) {
	cfg := Config{Enabled: true, Enforce: false, Default: Rule{OpsPerSec: f(100), Burst: i(100), Mode: ModeReject}}
	obs, c1 := newMgr(t, cfg)
	cfg.Enforce = true
	enf, c2 := newMgr(t, cfg)
	lo, le := obs.Limiter("c", "a"), enf.Limiter("c", "a")
	would, rejected, passed := 0, 0, 0
	for n := 0; n < 5000; n++ {
		c1.advance(2 * time.Millisecond)
		c2.advance(2 * time.Millisecond)
		do := lo.Admit(read(), nil)
		assert.Equal(t, time.Duration(0), do.Delay, "observe mode never asks the caller to wait")
		assert.NotEqual(t, Rejected, do.Outcome, "observe mode never refuses")
		if do.Outcome == WouldReject {
			would++
		} else {
			passed++
		}
		if le.Admit(read(), nil).Outcome == Rejected {
			rejected++
		}
	}
	assert.Equal(t, rejected, would, "it reports exactly what enforcing would have refused")
	assert.Equal(t, 5000, passed+would)
}

func TestObserveModeWithDelayReportsWouldDelay(t *testing.T) {
	m, c := newMgr(t, Config{Enabled: true, Enforce: false, Default: Rule{OpsPerSec: f(10), Burst: i(1), Mode: ModeDelay, MaxDelay: dur(300 * time.Millisecond)}})
	l := m.Limiter("c", "a")
	assert.Equal(t, Allowed, l.Admit(read(), nil).Outcome)
	assert.Equal(t, WouldDelay, l.Admit(read(), nil).Outcome)
	c.advance(10 * time.Second)
	assert.Equal(t, Allowed, l.Admit(read(), nil).Outcome)
}

func TestExemptCommands(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(1), Burst: i(1), Mode: ModeReject}})
	l := m.Limiter("c", "a")
	assert.Equal(t, Allowed, l.Admit(read(), nil).Outcome) // takes the only token
	assert.Equal(t, Rejected, l.Admit(read(), nil).Outcome)
	assert.Equal(t, Allowed, l.Admit(Request{Command: "hello", Class: "handshake"}, nil).Outcome, "the handshake is never limited and not counted")
	for _, cmd := range []string{"endSessions", "killCursors", "commitTransaction", "abortTransaction"} {
		assert.Equal(t, Exempt, l.Admit(Request{Command: cmd, Class: "other"}, nil).Outcome, cmd)
	}
	assert.Equal(t, Exempt, l.Admit(Request{Command: "find", Class: "read", InTxn: true}, nil).Outcome, "a statement of a transaction that has started")
	assert.Equal(t, Rejected, l.Admit(Request{Command: "find", Class: "read", InTxn: true, TxnStart: true}, nil).Outcome, "the first statement is counted and limited")
	assert.Equal(t, Exempt, l.Admit(Request{Command: "getMore", Class: "read"}, nil).Outcome, "getMore only continues a query that was admitted")
}

func TestGetMoreCanBeLimited(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true, Enforce: true, ThrottleGetMore: true, Default: Rule{OpsPerSec: f(1), Burst: i(1), Mode: ModeReject}})
	l := m.Limiter("c", "a")
	assert.Equal(t, Allowed, l.Admit(Request{Command: "getMore", Class: "read"}, nil).Outcome)
	assert.Equal(t, Rejected, l.Admit(Request{Command: "getMore", Class: "read"}, nil).Outcome)
}

func TestCostInItems(t *testing.T) {
	m, c := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(100), Burst: i(100), Mode: ModeReject, Cost: CostItems}})
	l := m.Limiter("c", "a")
	batch := func(n int) Request { return Request{Command: "insert", Class: "write", Docs: n} }
	assert.Equal(t, Allowed, l.Admit(batch(60), nil).Outcome)
	assert.Equal(t, Allowed, l.Admit(batch(40), nil).Outcome)
	assert.Equal(t, Rejected, l.Admit(batch(1), nil).Outcome, "100 documents used the whole bucket")
	c.advance(time.Second)
	assert.Equal(t, Allowed, l.Admit(batch(5000), nil).Outcome, "a batch above the burst takes the whole burst instead of being refused for ever")
	assert.Equal(t, Rejected, l.Admit(read(), nil).Outcome)

	m2, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(100), Burst: i(100), Mode: ModeReject}})
	l2 := m2.Limiter("c", "a")
	for n := 0; n < 100; n++ {
		assert.Equal(t, Allowed, l2.Admit(batch(500), nil).Outcome, "with cost ops a batch is one command")
	}
}

func TestSeparateBucketsForReadsAndWrites(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{WritesPerSec: f(5), ReadsPerSec: f(50), Mode: ModeReject}})
	l := m.Limiter("c", "a")
	w, r := 0, 0
	for n := 0; n < 200; n++ {
		if l.Admit(write(), nil).Outcome == Allowed {
			w++
		}
		if l.Admit(read(), nil).Outcome == Allowed {
			r++
		}
	}
	assert.Equal(t, 10, w, "burst of twice the write rate")
	assert.Equal(t, 100, r)
	d := l.Admit(write(), nil)
	assert.Equal(t, "over 5 writes/s", d.Why)
}

func TestRulesAreResolvedInOrder(t *testing.T) {
	cfg := Config{
		Enabled: true, Enforce: true,
		Default: Rule{OpsPerSec: f(50), Mode: ModeReject},
		Rules:   []PatternRule{{Match: "app-01[0-9][0-9]", Rule: Rule{OpsPerSec: f(25)}}, {Match: "app-0133", Rule: Rule{MaxInflight: i(3)}}},
		Apps:    map[string]Rule{"app-0007": {OpsPerSec: f(200), Burst: i(400)}, "app-0133": {Enabled: b(false)}},
		Unknown: &Rule{OpsPerSec: f(5)},
	}
	m, _ := newMgr(t, cfg)
	c := m.cfg.Load()
	assert.Equal(t, 50.0, c.resolve("app-0999").ops, "the default")
	assert.Equal(t, 25.0, c.resolve("app-0105").ops, "a pattern rule changes what the default set")
	assert.Equal(t, 50.0, c.resolve("app-1105").ops, "a pattern must match the whole name")
	e := c.resolve("app-0007")
	assert.Equal(t, 200.0, e.ops)
	assert.Equal(t, 400.0, e.burst)
	assert.True(t, c.resolve("app-0133").off, "an app can be taken out of throttling")
	assert.Equal(t, 3, c.resolve("app-0133").maxInflight, "other rules still apply to the fields the entry did not set")
	assert.Equal(t, 5.0, c.resolve(UnknownApp).ops)
	assert.Equal(t, 5.0, c.resolve(OverflowApp).ops)
	assert.Equal(t, 10.0, c.resolve(UnknownApp).burst, "the default burst follows the rate that finally applies")
	assert.Equal(t, 50.0, c.resolve("app-0999").ops)

	l := m.Limiter("c", "app-0133")
	for n := 0; n < 1000; n++ {
		assert.Equal(t, Allowed, l.Admit(read(), nil).Outcome, "enabled: false means no limit")
	}
}

func TestAZeroLimitSwitchesThatLimitOff(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(1), Burst: i(1), Mode: ModeReject}, Apps: map[string]Rule{"free": {OpsPerSec: f(0)}}})
	l := m.Limiter("c", "free")
	for n := 0; n < 100; n++ {
		assert.Equal(t, Allowed, l.Admit(read(), nil).Outcome)
	}
	assert.Equal(t, Allowed, m.Limiter("c", "other").Admit(read(), nil).Outcome)
	assert.Equal(t, Rejected, m.Limiter("c", "other").Admit(read(), nil).Outcome)
}

func TestLiveConfigChangeKeepsTheTokensAndTakesEffect(t *testing.T) {
	m, c := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(10), Burst: i(10), Mode: ModeReject}})
	l := m.Limiter("c", "a")
	for n := 0; n < 6; n++ {
		assert.Equal(t, Allowed, l.Admit(read(), nil).Outcome)
	}
	// raise the limit: the 4 tokens that are left are kept, plus time passing at the new rate
	assert.Nil(t, m.SetConfig(Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(100), Burst: i(100), Mode: ModeReject}}))
	ok := 0
	for n := 0; n < 50; n++ {
		if l.Admit(read(), nil).Outcome == Allowed {
			ok++
		}
	}
	assert.Equal(t, 4, ok, "the tokens already earned are kept, not refilled to the new burst")
	c.advance(200 * time.Millisecond)
	ok = 0
	for n := 0; n < 50; n++ {
		if l.Admit(read(), nil).Outcome == Allowed {
			ok++
		}
	}
	assert.Equal(t, 20, ok, "200 ms at 100 per second")

	// switch from enforcing to observing, and throttling off
	assert.Nil(t, m.SetConfig(Config{Enabled: true, Enforce: false, Default: Rule{OpsPerSec: f(1), Burst: i(1), Mode: ModeReject}}))
	l.Admit(read(), nil)
	assert.Equal(t, WouldReject, l.Admit(read(), nil).Outcome)
	assert.Nil(t, m.SetConfig(Config{Enabled: false}))
	assert.Equal(t, Allowed, l.Admit(read(), nil).Outcome)
}

func TestAnInvalidConfigIsRefusedAndTheOldOneStays(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(1), Burst: i(1), Mode: ModeReject}})
	for name, bad := range map[string]Config{
		"negative rate":  {Enabled: true, Default: Rule{OpsPerSec: f(-1)}},
		"unknown mode":   {Enabled: true, Default: Rule{Mode: "wait"}},
		"unknown cost":   {Enabled: true, Default: Rule{Cost: "bytes"}},
		"bad pattern":    {Enabled: true, Rules: []PatternRule{{Match: "app-("}}},
		"empty pattern":  {Enabled: true, Rules: []PatternRule{{Match: ""}}},
		"negative delay": {Enabled: true, Apps: map[string]Rule{"a": {MaxDelay: dur(-time.Second)}}},
		"negative code":  {Enabled: true, Reject: Reject{Code: -1}},
	} {
		assert.NotNil(t, m.SetConfig(bad), name)
	}
	l := m.Limiter("c", "a")
	assert.Equal(t, Allowed, l.Admit(read(), nil).Outcome)
	assert.Equal(t, Rejected, l.Admit(read(), nil).Outcome, "the first configuration is still in force")
}

func TestParseConfigFromTheDynamicFile(t *testing.T) {
	c, err := ParseConfig([]byte(`{
	  "enabled": true, "enforce": true,
	  "default": {"ops_per_sec": 50, "burst": 100, "mode": "delay", "max_delay": "500ms", "max_inflight": 20, "cost": "ops"},
	  "rules": [{"match": "app-01[0-9][0-9]", "ops_per_sec": 25}],
	  "apps": {"app-0007": {"ops_per_sec": 200, "burst": 400, "max_delay": 250}, "app-0133": {"enabled": false}},
	  "_unknown": {"ops_per_sec": 5, "mode": "reject"},
	  "reject": {"code": 463, "message": "slow down"}
	}`))
	assert.Nil(t, err)
	assert.True(t, c.Enabled && c.Enforce)
	assert.Equal(t, 50.0, *c.Default.OpsPerSec)
	assert.Equal(t, 500*time.Millisecond, time.Duration(*c.Default.MaxDelay))
	assert.Equal(t, 250*time.Millisecond, time.Duration(*c.Apps["app-0007"].MaxDelay), "a number is a number of milliseconds")
	assert.False(t, *c.Apps["app-0133"].Enabled)
	assert.Equal(t, ModeReject, c.Unknown.Mode)
	_, err = ParseConfig([]byte(`{"default": {"mode": "sometimes"}}`))
	assert.NotNil(t, err)
	_, err = ParseConfig([]byte(`{"default": {"max_delay": true}}`))
	assert.NotNil(t, err)
	_, err = ParseConfig([]byte(`{`))
	assert.NotNil(t, err)
	out, _ := json.Marshal(c)
	assert.Contains(t, string(out), `"max_delay":"500ms"`)
}

func TestTheRefusalIsTheAtlasOverloadError(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true})
	r := m.Reject("app-0007", "over 50 ops/s")
	assert.EqualValues(t, 463, r.Code)
	assert.Equal(t, "IngressOperationRateLimitExceeded", r.CodeName)
	assert.Equal(t, []string{"SystemOverloadedError", "RetryableError"}, r.Labels, "NoWritesPerformed is not sent by default: see DefaultRejectLabels")
	assert.True(t, strings.HasPrefix(r.Message, "Request rejected: ingress operation rate limit exceeded"))
	assert.Contains(t, r.Message, "app app-0007 over 50 ops/s")
	assert.Nil(t, m.SetConfig(Config{Enabled: true, Reject: Reject{Code: 462, CodeName: "Busy", Labels: []string{"SystemOverloadedError"}, Message: "slow down"}}))
	r = m.Reject("a", "over 1 ops/s")
	assert.EqualValues(t, 462, r.Code)
	assert.Equal(t, []string{"SystemOverloadedError"}, r.Labels)
	assert.True(t, strings.HasPrefix(r.Message, "slow down"))
}

func TestInflightLimitInModeReject(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{MaxInflight: i(2), Mode: ModeReject}})
	l := m.Limiter("c", "a")
	d1, d2 := l.Admit(read(), nil), l.Admit(read(), nil)
	assert.Equal(t, Allowed, d1.Outcome)
	assert.Equal(t, Allowed, d2.Outcome)
	assert.Equal(t, 2, l.Inflight())
	d3 := l.Admit(read(), nil)
	assert.Equal(t, Rejected, d3.Outcome)
	assert.Equal(t, "over 2 operations in flight", d3.Why)
	assert.Equal(t, 2, l.Inflight(), "a refused request holds no slot")
	l.Done(d1)
	assert.Equal(t, 1, l.Inflight())
	d4 := l.Admit(read(), nil)
	assert.Equal(t, Allowed, d4.Outcome)
	l.Done(d2)
	l.Done(d4)
	assert.Equal(t, 0, l.Inflight())
	l.Done(d3) // a refused request has nothing to release
	assert.Equal(t, 0, l.Inflight())
}

func TestInflightLimitInModeDelayWaitsForASlot(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{MaxInflight: i(1), Mode: ModeDelay, MaxDelay: dur(2 * time.Second)}})
	l := m.Limiter("c", "a")
	first := l.Admit(read(), nil)
	assert.Equal(t, Allowed, first.Outcome)
	go func() { time.Sleep(100 * time.Millisecond); l.Done(first) }()
	start := time.Now()
	second := l.Admit(read(), nil)
	assert.Equal(t, Delayed, second.Outcome)
	assert.True(t, second.Waited >= 80*time.Millisecond && time.Since(start) < time.Second, "waited %v", second.Waited)
	assert.Equal(t, 1, l.Inflight())
	l.Done(second)

	// the wait is limited by max_delay, and by the quit channel
	m2, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{MaxInflight: i(1), Mode: ModeDelay, MaxDelay: dur(100 * time.Millisecond)}})
	l2 := m2.Limiter("c", "a")
	l2.Admit(read(), nil)
	start = time.Now()
	d := l2.Admit(read(), nil)
	assert.Equal(t, Rejected, d.Outcome)
	assert.True(t, time.Since(start) >= 90*time.Millisecond && time.Since(start) < time.Second)
	assert.Equal(t, 1, l2.Inflight())
	quit := make(chan interface{})
	m3, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{MaxInflight: i(1), Mode: ModeDelay, MaxDelay: dur(time.Hour)}})
	l3 := m3.Limiter("c", "a")
	l3.Admit(read(), nil)
	go func() { time.Sleep(50 * time.Millisecond); close(quit) }()
	start = time.Now()
	assert.Equal(t, Rejected, l3.Admit(read(), quit).Outcome)
	assert.True(t, time.Since(start) < time.Second, "shutdown does not wait for a slot")
}

func TestInflightInObserveModeOnlyCounts(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true, Enforce: false, Default: Rule{MaxInflight: i(1), Mode: ModeReject}})
	l := m.Limiter("c", "a")
	a := l.Admit(read(), nil)
	bb := l.Admit(read(), nil)
	assert.Equal(t, Allowed, a.Outcome)
	assert.Equal(t, WouldReject, bb.Outcome)
	assert.Equal(t, 2, l.Inflight(), "it keeps the count, so the numbers are what enforcing would see")
	l.Done(a)
	l.Done(bb)
	assert.Equal(t, 0, l.Inflight())
}

func TestARequestThatCannotBeAnsweredIsNeverRefused(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(10), Burst: i(1), Mode: ModeReject, MaxDelay: dur(150 * time.Millisecond)}})
	l := m.Limiter("c", "a")
	un := write()
	un.Unacknowledged = true
	assert.Equal(t, Allowed, l.Admit(un, nil).Outcome)
	d := l.Admit(un, nil) // 100 ms to wait: inside max_delay
	assert.Equal(t, Delayed, d.Outcome)
	assert.InDelta(t, 100, d.Delay.Milliseconds(), 1)
	d = l.Admit(un, nil) // 200 ms: beyond max_delay, so it is delayed by max_delay and counted as an overrun
	assert.Equal(t, Overrun, d.Outcome)
	assert.Equal(t, 150*time.Millisecond, d.Delay)
	assert.Equal(t, Rejected, l.Admit(write(), nil).Outcome, "the same limit refuses a request that can be answered")
}

func TestLimitersAreSeparatePerAppAndPerCluster(t *testing.T) {
	m, _ := newMgr(t, Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(1), Burst: i(1), Mode: ModeReject}})
	assert.Equal(t, Allowed, m.Limiter("c1", "a").Admit(read(), nil).Outcome)
	assert.Equal(t, Rejected, m.Limiter("c1", "a").Admit(read(), nil).Outcome)
	assert.Equal(t, Allowed, m.Limiter("c1", "b").Admit(read(), nil).Outcome, "another app is not affected")
	assert.Equal(t, Allowed, m.Limiter("c2", "a").Admit(read(), nil).Outcome, "nor the same app on another cluster")
	assert.Same(t, m.Limiter("c1", "a"), m.Limiter("c1", "a"))
	assert.EqualValues(t, 3, m.Status()["limiters"])
}

func TestConcurrentUse(t *testing.T) {
	m := NewManager()
	assert.Nil(t, m.SetConfig(Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(100000), Burst: i(1000), MaxInflight: i(8), Mode: ModeDelay, MaxDelay: dur(20 * time.Millisecond)}}))
	var wg sync.WaitGroup
	quit := make(chan interface{})
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			l := m.Limiter("c", []string{"a", "b"}[g%2])
			for n := 0; n < 2000; n++ {
				d := l.Admit(read(), quit)
				if d.Delay > 0 {
					time.Sleep(d.Delay)
				}
				l.Done(d)
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for n := 0; n < 200; n++ {
			rate := float64(1000 + 100*(n%7))
			_ = m.SetConfig(Config{Enabled: true, Enforce: n%3 != 0, Default: Rule{OpsPerSec: f(rate * 100), MaxInflight: i(4 + n%5), Mode: ModeDelay, MaxDelay: dur(20 * time.Millisecond)}})
		}
	}()
	wg.Wait()
	for _, app := range []string{"a", "b"} {
		assert.Equal(t, 0, m.Limiter("c", app).Inflight(), "every slot is given back")
	}
}

func BenchmarkAdmit(bm *testing.B) {
	for _, c := range []struct {
		name string
		cfg  Config
	}{
		{"disabled", Config{}},
		{"under the limit", Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(1e12), Burst: i(1 << 30), Mode: ModeReject}}},
		{"with an in-flight limit", Config{Enabled: true, Enforce: true, Default: Rule{OpsPerSec: f(1e12), Burst: i(1 << 30), MaxInflight: i(1 << 20), Mode: ModeReject}}},
		{"observe mode", Config{Enabled: true, Enforce: false, Default: Rule{OpsPerSec: f(1e12), Burst: i(1 << 30), Mode: ModeReject}}},
	} {
		bm.Run(c.name, func(bm *testing.B) {
			m := NewManager()
			_ = m.SetConfig(c.cfg)
			l := m.Limiter("c", "app")
			r := read()
			bm.ReportAllocs()
			bm.ResetTimer()
			for n := 0; n < bm.N; n++ {
				d := l.Admit(r, nil)
				l.Done(d)
			}
		})
	}
}
