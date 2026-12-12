// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package telemetry

import (
	"sync"
	"sync/atomic"
	"time"
)

// Commands with their own counter. Everything else is counted as "other".
var commandNames = []string{
	"find", "aggregate", "count", "distinct", "getMore", "listCollections", "listIndexes", "listDatabases", "explain",
	"insert", "update", "delete", "findAndModify", "createIndexes", "drop", "dropIndexes", "dropDatabase", "create", "mapReduce",
	"commitTransaction", "abortTransaction", "isMaster", "hello", "ping", "buildInfo", "saslStart", "saslContinue",
	"endSessions", "killCursors", "other",
}

const nCmd = 32

var (
	commandIndex = func() map[string]int {
		m := make(map[string]int, len(commandNames)+2)
		for i, n := range commandNames {
			m[n] = i
		}
		m["ismaster"] = m["isMaster"]
		m["buildinfo"] = m["buildInfo"]
		return m
	}()
	otherCommand = len(commandNames) - 1
)

func cmdIdx(command string) int {
	if i, ok := commandIndex[command]; ok {
		return i
	}
	return otherCommand
}

var classNames = []string{"read", "write", "txn", "handshake", "other"}

const nClass = 5

// classHandshake is the class of what a driver sends by itself (heartbeats, logins, ping, session clean-up); the other
// classes are the operations of the app.
const classHandshake = 3

func classIdx(class string) int {
	switch class {
	case "read":
		return 0
	case "write":
		return 1
	case "txn":
		return 2
	case "handshake":
		return 3
	}
	return 4
}

var targetNames = []string{"primary", "secondary", "other", "local"}

const nTarget = 4

func targetIdx(role string) int {
	switch role {
	case "primary":
		return 0
	case "secondary":
		return 1
	case "local":
		return 3
	}
	return 2
}

// Latency series kept per class.
const (
	serTotal    = 0 // request fully read to reply written
	serUpstream = 1 // upstream round trip on a pooled connection
	serWait     = 2 // server selection and connection checkout
	nSeries     = 3
)

type classStats struct {
	n, err atomic.Int64
	sum    [nSeries]atomic.Int64
	max    [nSeries]atomic.Int64 // reset every window
	h      [nSeries][nBuckets]atomic.Uint64
}

func (c *classStats) observe(series int, d time.Duration) {
	ns := int64(d)
	c.sum[series].Add(ns)
	for {
		m := c.max[series].Load()
		if ns <= m || c.max[series].CompareAndSwap(m, ns) {
			break
		}
	}
	c.h[series][bucketOf(ns)].Add(1)
}

// What the limiter decided, counted per app. A request that was let through unchanged is not counted.
var throttleNames = []string{"delayed", "rejected", "would_delay", "would_reject", "overrun", "exempt"}

const nThrottle = 6

// Throttle outcomes, for App.Throttle.
const (
	ThrottleDelayed = iota
	ThrottleRejected
	ThrottleWouldDelay
	ThrottleWouldReject
	ThrottleOverrun
	ThrottleExempt
)

// App holds the lock-free statistics of one application on one cluster. All fields are updated with atomics on the
// request path; only the flusher goroutine touches prev.
type App struct {
	cluster, name string

	ops  [nCmd][nTarget][2]atomic.Int64 // [command][target][0 ok, 1 error]
	cls  [nClass]classStats
	docs [nCmd]atomic.Int64 // documents / statements carried by successful insert, update and delete batches

	thr        [nThrottle]atomic.Int64 // decisions of the limiter
	thrDelayNs atomic.Int64            // time requests were held back by the limiter (delayed and overrun)

	bytesIn, bytesOut atomic.Int64
	conns             atomic.Int64
	inflight          atomic.Int64
	inflightMax       atomic.Int64 // reset every window

	errMu    sync.Mutex
	errCodes map[int32]int64

	prev snap // flusher only
}

func (a *App) ConnOpen()  { a.conns.Add(1) }
func (a *App) ConnClose() { a.conns.Add(-1) }
func (a *App) Name() string {
	return a.name
}

// Throttle counts one decision of the limiter (one of the Throttle constants) and the time the request was held back.
func (a *App) Throttle(outcome int, delay time.Duration) {
	a.thr[outcome].Add(1)
	if delay > 0 {
		a.thrDelayNs.Add(int64(delay))
	}
}

func (a *App) noteErr(code int32) {
	a.errMu.Lock()
	if a.errCodes == nil {
		a.errCodes = make(map[int32]int64)
	}
	a.errCodes[code]++
	a.errMu.Unlock()
}

// snap is a plain copy of the counters at one moment.
type snap struct {
	ops      [nCmd][nTarget][2]int64
	cls      [nClass]clsSnap
	docs     [nCmd]int64
	bytesIn  int64
	bytesOut int64
	errs     map[int32]int64
	thr      [nThrottle]int64
	thrDelay int64
}

type clsSnap struct {
	n, err int64
	sum    [nSeries]int64
	h      [nSeries][nBuckets]uint64
}

func (a *App) load(s *snap) {
	for c := range a.ops {
		for t := range a.ops[c] {
			for r := 0; r < 2; r++ {
				s.ops[c][t][r] = a.ops[c][t][r].Load()
			}
		}
	}
	for c := range a.docs {
		s.docs[c] = a.docs[c].Load()
	}
	for i := range a.cls {
		cs := &a.cls[i]
		s.cls[i].n = cs.n.Load()
		s.cls[i].err = cs.err.Load()
		for j := 0; j < nSeries; j++ {
			s.cls[i].sum[j] = cs.sum[j].Load()
			for b := 0; b < nBuckets; b++ {
				s.cls[i].h[j][b] = cs.h[j][b].Load()
			}
		}
	}
	s.bytesIn = a.bytesIn.Load()
	s.bytesOut = a.bytesOut.Load()
	for i := range a.thr {
		s.thr[i] = a.thr[i].Load()
	}
	s.thrDelay = a.thrDelayNs.Load()
	a.errMu.Lock()
	s.errs = make(map[int32]int64, len(a.errCodes))
	for k, v := range a.errCodes {
		s.errs[k] = v
	}
	a.errMu.Unlock()
}
