// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package throttle

import (
	"fmt"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Outcome says what the limiter decided for one request.
type Outcome int

const (
	Allowed     Outcome = iota // within the limits (or not limited): nothing to report
	Delayed                    // admitted after a wait
	Rejected                   // refused
	WouldDelay                 // observe mode: it would have waited
	WouldReject                // observe mode: it would have been refused
	Overrun                    // a request that cannot be answered (no reply wanted) went over its limit: it was delayed, then let through
	Exempt                     // a command that is never limited (counted, not limited)
)

var outcomeNames = [...]string{"allowed", "delayed", "rejected", "would_delay", "would_reject", "overrun", "exempt"}

func (o Outcome) String() string { return outcomeNames[o] }

// Request is what the limiter needs to know about a command.
type Request struct {
	Command        string
	Class          string // read, write, txn, handshake or other
	Docs           int    // documents or statements of a write batch (0 for a command that is not a batch)
	InTxn          bool   // a statement of a multi-document transaction
	TxnStart       bool   // the first statement of one
	Unacknowledged bool   // the client asked for no reply, so an error cannot be sent
}

// Decision is the answer to Admit.
type Decision struct {
	Outcome Outcome
	// Delay is how long the caller must wait before it sends the request on. Waited is time that Admit has already spent
	// waiting for a free slot. Together they are what the app lost.
	Delay  time.Duration
	Waited time.Duration
	// Why completes the text of a refusal: "over 50 ops/s".
	Why string

	held bool // an in-flight slot is held: call Done
}

// Held reports whether the request holds an in-flight slot: if so, call Limiter.Done when Atlas has answered.
func (d Decision) Held() bool { return d.held }

// Lost is the time the request was held back, in total.
func (d Decision) Lost() time.Duration { return d.Delay + d.Waited }

// bucket is a token bucket. A request that does not find enough tokens reserves them anyway, and the balance goes
// negative: the caller then waits until the balance is back at zero.
type bucket struct {
	name   string // "ops", "reads" or "writes", for the text of a refusal
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func (b *bucket) advance(now time.Time) {
	if b.last.IsZero() {
		b.last, b.tokens = now, b.burst
		return
	}
	if d := now.Sub(b.last); d > 0 {
		b.tokens = math.Min(b.burst, b.tokens+d.Seconds()*b.rate)
		b.last = now
	}
}

// wait is how long a request of this cost would have to wait. A cost above the burst is treated as a full burst, so that
// a large batch is not refused for ever.
func (b *bucket) wait(now time.Time, cost float64) time.Duration {
	b.advance(now)
	cost = math.Min(cost, b.burst)
	if b.tokens >= cost {
		return 0
	}
	return time.Duration((cost - b.tokens) / b.rate * float64(time.Second))
}

func (b *bucket) take(cost float64) { b.tokens -= math.Min(cost, b.burst) }

// set changes the rate and the burst and keeps the tokens already earned (up to the new burst).
func (b *bucket) set(now time.Time, rate, burst float64) {
	if b.last.IsZero() { // a new bucket starts full
		b.rate, b.burst, b.tokens, b.last = rate, burst, burst, now
		return
	}
	b.advance(now)
	b.rate, b.burst = rate, burst
	b.tokens = math.Min(b.tokens, burst)
}

// Manager holds the configuration and one Limiter per app.
type Manager struct {
	cfg atomic.Pointer[compiled]
	ver atomic.Uint64

	setMu    sync.Mutex // one SetConfig at a time
	mu       sync.Mutex
	limiters map[string]*Limiter

	// Now is the clock; tests replace it.
	Now func() time.Time
}

// NewManager returns a manager with throttling off until SetConfig is called.
func NewManager() *Manager {
	return &Manager{limiters: map[string]*Limiter{}, Now: time.Now}
}

// Validate checks a configuration without putting it in force.
func Validate(c Config) error {
	_, err := compile(c, 0)
	return err
}

// SetConfig checks a configuration and puts it in force. Limiters keep the tokens they have earned. An invalid
// configuration is refused and the previous one stays.
func (m *Manager) SetConfig(c Config) error {
	m.setMu.Lock()
	defer m.setMu.Unlock()
	next, err := compile(c, m.ver.Load()+1)
	if err != nil {
		return err
	}
	m.cfg.Store(next)
	m.ver.Store(next.version)
	return nil
}

// Enabled reports whether requests are decided at all.
func (m *Manager) Enabled() bool {
	c := m.cfg.Load()
	return c != nil && c.enabled
}

// Enforcing reports whether limits are applied (false: observe mode).
func (m *Manager) Enforcing() bool {
	c := m.cfg.Load()
	return c != nil && c.enabled && c.enforce
}

// RejectReply is what an app that is refused is told.
type RejectReply struct {
	Code     int32
	CodeName string
	Labels   []string
	Message  string
}

// Reject returns the error to send for a refusal; why completes the message ("over 50 ops/s").
func (m *Manager) Reject(app, why string) RejectReply {
	c := m.cfg.Load()
	r := Reject{Code: DefaultRejectCode, CodeName: DefaultRejectCodeName, Labels: DefaultRejectLabels, Message: DefaultRejectMessage}
	if c != nil {
		r = c.reject
	}
	return RejectReply{Code: r.Code, CodeName: r.CodeName, Labels: r.Labels, Message: fmt.Sprintf("%s (mongodb-atlas-proxy: app %s %s)", r.Message, app, why)}
}

// Limiter returns the limiter of an app on a cluster, created on first use. Keep the result for the life of the
// connection: asking for it takes a lock.
func (m *Manager) Limiter(cluster, app string) *Limiter {
	key := cluster + "\x00" + app
	m.mu.Lock()
	defer m.mu.Unlock()
	l := m.limiters[key]
	if l == nil {
		l = &Limiter{m: m, app: app}
		m.limiters[key] = l
	}
	return l
}

// Status summarises the configuration and the limiters, for /status.
func (m *Manager) Status() map[string]interface{} {
	c := m.cfg.Load()
	m.mu.Lock()
	n := len(m.limiters)
	m.mu.Unlock()
	st := map[string]interface{}{"enabled": false, "enforce": false, "limiters": n}
	if c != nil {
		st["enabled"], st["enforce"], st["config_version"] = c.enabled, c.enforce, c.version
	}
	return st
}

// Limiter limits one app on one cluster.
type Limiter struct {
	m   *Manager
	app string

	ver atomic.Uint64 // version of the configuration that eff comes from

	mu       sync.Mutex
	eff      effective
	ops      *bucket
	reads    *bucket
	writes   *bucket
	inflight int
	waiting  int
	freed    chan struct{} // closed when a slot is released while someone waits
}

func setBucket(b **bucket, name string, now time.Time, r, burst float64) {
	if r <= 0 {
		*b = nil
		return
	}
	if *b == nil {
		*b = &bucket{name: name}
	}
	(*b).set(now, r, burst)
}

func (l *Limiter) refresh(c *compiled) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ver.Load() == c.version {
		return
	}
	now := l.m.Now()
	l.eff = c.resolve(l.app)
	e := l.eff
	setBucket(&l.ops, "ops", now, e.ops, e.burst)
	setBucket(&l.reads, "reads", now, e.reads, math.Max(1, 2*e.reads))
	setBucket(&l.writes, "writes", now, e.writes, math.Max(1, 2*e.writes))
	l.ver.Store(c.version)
}

var exemptCommands = map[string]bool{"endSessions": true, "killCursors": true, "commitTransaction": true, "abortTransaction": true}

// exempt reports whether a command is never limited: the handshake, the commands that close things (a transaction must
// not be left half open), and the statements of a transaction that has started, which was counted when it began.
// getMore only continues a query that was admitted.
func exempt(r Request, getmore bool) bool {
	if r.Class == "handshake" || exemptCommands[r.Command] {
		return true
	}
	if r.InTxn && !r.TxnStart {
		return true
	}
	return r.Command == "getMore" && !getmore
}

func cost(e effective, r Request) float64 {
	if e.items && r.Docs > 1 {
		return float64(r.Docs)
	}
	return 1
}

// Admit decides one request. It returns at once, except when the app is over its in-flight limit in mode delay: then it
// waits for a free slot for up to max_delay (or until quit is closed, which a closing proxy does). If the decision has to wait for a token, it says
// how long in Delay and the caller waits. A request that was admitted while an in-flight limit is set holds a slot until
// Done is called, whatever the outcome.
func (l *Limiter) Admit(r Request, quit <-chan interface{}) Decision {
	c := l.m.cfg.Load()
	if c == nil || !c.enabled {
		return Decision{}
	}
	if exempt(r, c.getmore) {
		if r.Class == "handshake" {
			return Decision{}
		}
		return Decision{Outcome: Exempt}
	}
	if l.ver.Load() != c.version {
		l.refresh(c)
	}
	l.mu.Lock()
	e := l.eff
	l.mu.Unlock()
	if e.off || (e.ops <= 0 && e.reads <= 0 && e.writes <= 0 && e.maxInflight <= 0) {
		return Decision{}
	}

	enforce := c.enforce
	refuse := e.mode == ModeReject
	budget := e.maxDelay
	var d Decision

	// 1. operations of the app that are running now
	if e.maxInflight > 0 {
		l.mu.Lock()
		switch {
		case l.inflight < e.maxInflight:
			l.inflight++
			d.held = true
			l.mu.Unlock()
		case !enforce:
			l.inflight++ // observe: keep counting, do not wait
			d.held = true
			l.mu.Unlock()
			d.Outcome, d.Why = wouldFor(refuse), fmt.Sprintf("over %d operations in flight", e.maxInflight)
		case refuse && !r.Unacknowledged, budget <= 0 && !r.Unacknowledged:
			l.mu.Unlock()
			return Decision{Outcome: Rejected, Why: fmt.Sprintf("over %d operations in flight", e.maxInflight)}
		default:
			l.mu.Unlock()
			waited, ok := l.acquire(e.maxInflight, budget, quit)
			d.Waited = waited
			budget -= waited
			if ok {
				d.held = true
				d.Outcome = Delayed
			} else if r.Unacknowledged {
				d.Outcome = Overrun // no reply is possible: let it through without a slot
			} else {
				return Decision{Outcome: Rejected, Waited: waited, Why: fmt.Sprintf("over %d operations in flight", e.maxInflight)}
			}
		}
	}

	// 2. the rate
	if e.ops > 0 || e.reads > 0 || e.writes > 0 {
		out := l.rate(e, r, c.enforce, refuse, budget)
		if out.Outcome == Rejected {
			if d.held {
				l.Done(d)
			}
			out.Waited = d.Waited
			return out
		}
		if out.Outcome != Allowed {
			d.Delay = out.Delay
			if severity[out.Outcome] >= severity[d.Outcome] {
				d.Outcome, d.Why = out.Outcome, out.Why
			}
		}
	}
	return d
}

// severity orders the outcomes of the two checks (in-flight and rate): the worse one is reported.
var severity = map[Outcome]int{Allowed: 0, Delayed: 1, WouldDelay: 2, Overrun: 3, WouldReject: 4, Rejected: 5}

func wouldFor(refuse bool) Outcome {
	if refuse {
		return WouldReject
	}
	return WouldDelay
}

// rate looks at the buckets that apply to the request, under the lock, and takes the tokens if the request goes on.
func (l *Limiter) rate(e effective, r Request, enforce, refuse bool, budget time.Duration) Decision {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.m.Now()
	n := cost(e, r)
	var worst time.Duration
	var which *bucket
	var applied [3]*bucket
	k := 0
	check := func(b *bucket) {
		if b == nil {
			return
		}
		applied[k] = b
		k++
		if w := b.wait(now, n); w > worst {
			worst, which = w, b
		}
	}
	check(l.ops)
	switch r.Class {
	case "read":
		check(l.reads)
	case "write":
		check(l.writes)
	}
	take := func() {
		for i := 0; i < k; i++ {
			applied[i].take(n)
		}
	}
	if worst <= 0 {
		take()
		return Decision{}
	}
	why := fmt.Sprintf("over %s", limitText(which))
	switch {
	case !enforce:
		// observe: say what would have happened. A request that would have waited takes its tokens, as it would have; a
		// request that would have been refused does not.
		if !refuse && worst <= budget {
			take()
			return Decision{Outcome: WouldDelay, Why: why}
		}
		return Decision{Outcome: WouldReject, Why: why}
	case r.Unacknowledged:
		take()
		if worst <= budget {
			return Decision{Outcome: Delayed, Delay: worst, Why: why}
		}
		return Decision{Outcome: Overrun, Delay: budget, Why: why}
	case refuse || worst > budget:
		return Decision{Outcome: Rejected, Why: why}
	}
	take()
	return Decision{Outcome: Delayed, Delay: worst, Why: why}
}

func limitText(b *bucket) string {
	if b.rate == math.Trunc(b.rate) {
		return fmt.Sprintf("%d %s/s", int64(b.rate), b.name)
	}
	return fmt.Sprintf("%s %s/s", strconv.FormatFloat(b.rate, 'g', 3, 64), b.name)
}

// acquire waits for an in-flight slot for up to budget and returns the time spent waiting.
func (l *Limiter) acquire(max int, budget time.Duration, quit <-chan interface{}) (time.Duration, bool) {
	start := time.Now()
	deadline := start.Add(budget)
	for {
		l.mu.Lock()
		if l.inflight < max {
			l.inflight++
			l.mu.Unlock()
			return time.Since(start), true
		}
		left := time.Until(deadline)
		if left <= 0 {
			l.mu.Unlock()
			return time.Since(start), false
		}
		if l.freed == nil {
			l.freed = make(chan struct{})
		}
		ch := l.freed
		l.waiting++
		l.mu.Unlock()

		t := time.NewTimer(left)
		var stop bool
		select {
		case <-ch:
		case <-t.C:
		case <-quit:
			stop = true
		}
		t.Stop()
		l.mu.Lock()
		l.waiting--
		l.mu.Unlock()
		if stop {
			return time.Since(start), false
		}
	}
}

// Done releases the in-flight slot of an admitted request. Call it when the request has been answered by Atlas.
func (l *Limiter) Done(d Decision) {
	if !d.held {
		return
	}
	l.mu.Lock()
	l.inflight--
	if l.waiting > 0 && l.freed != nil {
		close(l.freed)
		l.freed = nil
	}
	l.mu.Unlock()
}

// Inflight is the number of operations of the app running now.
func (l *Limiter) Inflight() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inflight
}
