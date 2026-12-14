// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

// writeload is a small app that writes to MongoDB at a fixed rate with high concurrency, to load a proxy or a cluster
// without the simulation engine. It sends a mix of insertOne and updateOne (by _id), 100% writes, one request per
// operation, on a schedule whether or not the previous request has finished (open loop), so a slow target shows up as
// latency, errors and dropped operations and not as a lower offered rate.
//
//	writeload -uri 'mongodb://proxy-host:27016/' -app writer-c1 -tps 1500 -duration 2m -out results/c1
//
// It stops by itself (exit code 3) when the error rate or the shortfall against the target stays over a limit, so that a
// test does not keep pushing a target that has failed. Exit codes: 0 done, 1 setup error, 3 stopped by the guard,
// 4 stopped on request (SIGINT or the stop file).
package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// ---- latency histogram: log buckets (12% steps) from 10 microseconds, lock free

const (
	histBuckets = 160
	histMinNs   = 10_000
)

var histBounds = func() [histBuckets]float64 {
	var b [histBuckets]float64
	v := float64(histMinNs)
	for i := range b {
		b[i] = v
		v *= 1.12
	}
	return b
}()

type hist struct {
	c   [histBuckets + 1]atomic.Uint64
	n   atomic.Uint64
	max atomic.Int64
}

func (h *hist) add(d time.Duration) {
	ns := float64(d)
	i := sort.SearchFloat64s(histBounds[:], ns)
	h.c[i].Add(1)
	h.n.Add(1)
	for {
		m := h.max.Load()
		if int64(d) <= m || h.max.CompareAndSwap(m, int64(d)) {
			break
		}
	}
}

func (h *hist) snapshot() (c [histBuckets + 1]uint64, n uint64) {
	for i := range h.c {
		c[i] = h.c[i].Load()
	}
	return c, h.n.Load()
}

// quantile in milliseconds of a snapshot (or of the difference of two)
func quantile(c [histBuckets + 1]uint64, n uint64, q float64) float64 {
	if n == 0 {
		return 0
	}
	target := uint64(math.Ceil(q * float64(n)))
	var cum uint64
	for i, k := range c {
		cum += k
		if cum >= target {
			if i >= histBuckets {
				return histBounds[histBuckets-1] / 1e6
			}
			return histBounds[i] / 1e6
		}
	}
	return 0
}

func diff(a, b [histBuckets + 1]uint64) (d [histBuckets + 1]uint64, n uint64) {
	for i := range a {
		d[i] = a[i] - b[i]
		n += d[i]
	}
	return
}

// ---- state

type stats struct {
	attempted, ok, errs, dropped atomic.Uint64
	inserts, updates, reads      atomic.Uint64
	svc, lag                     hist // service time (send to reply) and queue lag (scheduled to sent)
	errMu                        sync.Mutex
	errKinds                     map[string]uint64
}

func (s *stats) note(err error) {
	k := errKind(err)
	s.errMu.Lock()
	if s.errKinds == nil {
		s.errKinds = map[string]uint64{}
	}
	if len(s.errKinds) < 20 || s.errKinds[k] > 0 {
		s.errKinds[k]++
	} else {
		s.errKinds["other"]++
	}
	s.errMu.Unlock()
}

func errKind(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case mongo.IsTimeout(err):
		return "timeout"
	case mongo.IsNetworkError(err):
		return "network"
	}
	var ce mongo.CommandError
	if errors.As(err, &ce) {
		return fmt.Sprintf("command %d %s", ce.Code, ce.Name)
	}
	var we mongo.WriteException
	if errors.As(err, &we) {
		if len(we.WriteErrors) > 0 {
			return fmt.Sprintf("write %d", we.WriteErrors[0].Code)
		}
		return "write concern"
	}
	s := err.Error()
	if len(s) > 60 {
		s = s[:60]
	}
	return s
}

func main() {
	var (
		uri         = flag.String("uri", os.Getenv("WRITELOAD_URI"), "connection string (or $WRITELOAD_URI)")
		app         = flag.String("app", "writeload", "appName of the connections (what the proxy names the app)")
		dbName      = flag.String("db", "writeload", "database to write to")
		collName    = flag.String("coll", "events", "collection to write to")
		tps         = flag.Float64("tps", 1000, "target operations per second")
		duration    = flag.Duration("duration", 2*time.Minute, "measured time at the target rate")
		ramp        = flag.Duration("ramp", 15*time.Second, "time to rise from 20% to 100% of the target before the measured time")
		workers     = flag.Int("workers", 400, "concurrent workers (and size of the client's connection pool)")
		updateShare = flag.Float64("update-share", 0.15, "share of the operations that are updateOne by _id (the rest are insertOne)")
		readShare   = flag.Float64("read-share", 0, "share of all operations that are findOne by _id of a document this worker wrote (put readPreference=... in the URI to read from secondaries; a document not yet replicated counts as a success)")
		docBytes    = flag.Int("doc-bytes", 300, "approximate size of an inserted document")
		opTimeout   = flag.Duration("op-timeout", 5*time.Second, "timeout of one operation")
		out         = flag.String("out", "writeload-out", "directory for the result files")
		stopErr     = flag.Float64("stop-error-rate", 0.05, "stop when this share of the operations fail ...")
		stopRatio   = flag.Float64("stop-min-ratio", 0.5, "... or when fewer than this share of the target is achieved ...")
		stopWins    = flag.Int("stop-windows", 5, "... for this many 1-second windows in a row")
		stopFile    = flag.String("stop-file", "", "stop when this file exists")
		monitor     = flag.Bool("monitor", true, "sample serverStatus of the target every 5 seconds")
		cleanup     = flag.Bool("cleanup", false, "only drop the collection -db/-coll and exit")
		retry       = flag.Bool("retry-writes", false, "retryable writes (off: one request is one operation, and failures are visible)")
		seed        = flag.Int64("seed", 1, "random seed")
	)
	flag.Parse()
	if *uri == "" {
		fatal(errors.New("-uri or $WRITELOAD_URI is required"))
	}
	if *tps <= 0 || *workers <= 0 || *duration <= 0 {
		fatal(errors.New("-tps, -workers and -duration must be positive"))
	}

	opts := options.Client().ApplyURI(*uri).SetAppName(*app).SetMaxPoolSize(uint64(*workers)).SetMinPoolSize(uint64(min(*workers, 100))). // #nosec G115 -- positive, checked above
																		SetRetryWrites(*retry).SetServerSelectionTimeout(10 * time.Second).SetConnectTimeout(10 * time.Second)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client, err := mongo.Connect(ctx, opts)
	fatal(err)
	defer func() { _ = client.Disconnect(context.Background()) }()
	pctx, pcancel := context.WithTimeout(ctx, 20*time.Second)
	fatal(client.Ping(pctx, nil))
	pcancel()
	coll := client.Database(*dbName).Collection(*collName)

	if *cleanup {
		fatal(coll.Drop(ctx))
		fmt.Printf("dropped %s.%s\n", *dbName, *collName)
		return
	}
	fatal(os.MkdirAll(*out, 0o750))

	var st stats
	var inflight atomic.Int64
	abort := &atomic.Bool{}
	jobs := make(chan time.Time, int(*tps)*2+1000) // the scheduled time of each operation; a full queue means the target cannot keep up
	var wg sync.WaitGroup
	payload := strings.Repeat("x", max(0, *docBytes-150))
	kinds := []string{"click", "view", "buy", "share", "login", "logout"}

	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(*seed*1000003 + int64(id))) // #nosec G404 -- load shape, not security
			var last primitive.ObjectID
			for sched := range jobs {
				if abort.Load() {
					continue // the run was stopped: do not send what is still queued
				}
				start := time.Now()
				st.lag.add(start.Sub(sched))
				inflight.Add(1)
				octx, cancel := context.WithTimeout(context.Background(), *opTimeout)
				var err error
				if *readShare > 0 && !last.IsZero() && r.Float64() < *readShare {
					err = coll.FindOne(octx, bson.D{{Key: "_id", Value: last}}).Err()
					if errors.Is(err, mongo.ErrNoDocuments) {
						err = nil
					}
					st.reads.Add(1)
				} else if r.Float64() < *updateShare && !last.IsZero() {
					_, err = coll.UpdateOne(octx, bson.D{{Key: "_id", Value: last}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: 1}}}, {Key: "$set", Value: bson.D{{Key: "upd", Value: start}}}})
					st.updates.Add(1)
				} else {
					doc := bson.D{{Key: "_id", Value: primitive.NewObjectID()}, {Key: "app", Value: *app}, {Key: "worker", Value: id}, {Key: "user", Value: r.Intn(100000)},
						{Key: "kind", Value: kinds[r.Intn(len(kinds))]}, {Key: "n", Value: 0}, {Key: "ts", Value: start}, {Key: "payload", Value: payload}}
					_, err = coll.InsertOne(octx, doc)
					if err == nil {
						last = doc[0].Value.(primitive.ObjectID)
					}
					st.inserts.Add(1)
				}
				cancel()
				st.svc.add(time.Since(start))
				inflight.Add(-1)
				st.attempted.Add(1)
				if err != nil {
					st.errs.Add(1)
					st.note(err)
				} else {
					st.ok.Add(1)
				}
			}
		}(w)
	}

	if *monitor {
		go monitorTarget(ctx, *uri, *app+"-monitor", filepath.Join(*out, "target_samples.csv"))
	}

	// ---- the scheduler and the 1-second windows
	wf, err := os.Create(filepath.Join(*out, "windows.csv"))
	fatal(err)
	cw := csv.NewWriter(wf)
	_ = cw.Write([]string{"ts", "t", "phase", "target_tps", "sent", "ok", "err", "dropped", "svc_p50_ms", "svc_p95_ms", "svc_p99_ms", "svc_max_ms", "lag_p99_ms", "inflight"})

	total := *ramp + *duration
	t0 := time.Now()
	var issued float64
	rate := func(el time.Duration) float64 {
		if el < *ramp {
			return *tps * (0.2 + 0.8*float64(el)/float64(*ramp))
		}
		return *tps
	}
	var prevSvc, prevLag [histBuckets + 1]uint64
	var prevAtt, prevOK, prevErr, prevDrop uint64
	badRun := 0
	reason := ""
	exit := 0
	lastTick := t0
	sec := 0
	nextWin := t0.Add(time.Second)
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	var measured struct{ svcStart, lagStart [histBuckets + 1]uint64 }
	measuredFrom := time.Time{}
	var attM, okM, errM, dropM uint64
loop:
	for {
		select {
		case <-ctx.Done():
			exit, reason = 4, "interrupted"
			break loop
		case now := <-tick.C:
			el := now.Sub(t0)
			issued += rate(el) * now.Sub(lastTick).Seconds()
			lastTick = now
			for issued >= 1 {
				issued--
				select {
				case jobs <- now:
				default:
					st.dropped.Add(1)
				}
			}
			if now.Before(nextWin) {
				continue
			}
			nextWin = nextWin.Add(time.Second)
			sec++
			phase := "ramp"
			if el >= *ramp {
				phase = "steady"
				if measuredFrom.IsZero() {
					measuredFrom = now
					measured.svcStart, _ = st.svc.snapshot()
					measured.lagStart, _ = st.lag.snapshot()
					attM, okM, errM, dropM = st.attempted.Load(), st.ok.Load(), st.errs.Load(), st.dropped.Load()
				}
			}
			cs, _ := st.svc.snapshot()
			cl, _ := st.lag.snapshot()
			ds, ns := diff(cs, prevSvc)
			dl, nl := diff(cl, prevLag)
			att, okc, errc, drop := st.attempted.Load(), st.ok.Load(), st.errs.Load(), st.dropped.Load()
			dAtt, dOK, dErr, dDrop := att-prevAtt, okc-prevOK, errc-prevErr, drop-prevDrop
			prevSvc, prevLag, prevAtt, prevOK, prevErr, prevDrop = cs, cl, att, okc, errc, drop
			target := rate(el)
			_ = cw.Write([]string{now.UTC().Format(time.RFC3339), fmt.Sprint(sec), phase, fmt.Sprintf("%.0f", target), fmt.Sprint(dAtt + dDrop), fmt.Sprint(dOK), fmt.Sprint(dErr), fmt.Sprint(dDrop),
				fmt.Sprintf("%.2f", quantile(ds, ns, 0.5)), fmt.Sprintf("%.2f", quantile(ds, ns, 0.95)), fmt.Sprintf("%.2f", quantile(ds, ns, 0.99)), fmt.Sprintf("%.1f", float64(st.svc.max.Load())/1e6),
				fmt.Sprintf("%.2f", quantile(dl, nl, 0.99)), fmt.Sprint(inflight.Load())})
			cw.Flush()
			if sec%10 == 0 {
				fmt.Printf("%s t=%ds %s target %.0f: done %d ok %d err %d dropped %d  svc p50 %.1f p99 %.1f ms  lag p99 %.1f ms  in flight %d\n", time.Now().UTC().Format("15:04:05"), sec, phase, target, dAtt, dOK, dErr, dDrop,
					quantile(ds, ns, 0.5), quantile(ds, ns, 0.99), quantile(dl, nl, 0.99), inflight.Load())
			}
			// the guard: only in the steady phase, over whole windows
			if phase == "steady" {
				bad := false
				if dAtt > 0 && float64(dErr)/float64(dAtt) > *stopErr {
					bad = true
					reason = fmt.Sprintf("error rate above %.0f%% for %d seconds", 100**stopErr, *stopWins)
				}
				if float64(dOK) < *stopRatio**tps {
					bad = true
					if reason == "" || !strings.HasPrefix(reason, "error") {
						reason = fmt.Sprintf("under %.0f%% of the target achieved for %d seconds", 100**stopRatio, *stopWins)
					}
				}
				if bad {
					badRun++
				} else {
					badRun, reason = 0, ""
				}
				if badRun >= *stopWins {
					exit = 3
					break loop
				}
			}
			if *stopFile != "" {
				if _, err := os.Stat(*stopFile); err == nil {
					exit, reason = 4, "stop file"
					break loop
				}
			}
			if el >= total {
				break loop
			}
		}
	}
	if exit != 0 {
		abort.Store(true)
	}
	close(jobs)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(*opTimeout + 2*time.Second):
	}
	end := time.Now()
	cw.Flush()
	_ = wf.Close()

	// ---- the summary, over the steady phase
	cs, _ := st.svc.snapshot()
	cl, _ := st.lag.snapshot()
	ds, ns := diff(cs, measured.svcStart)
	dl, nl := diff(cl, measured.lagStart)
	secs := end.Sub(measuredFrom).Seconds()
	if measuredFrom.IsZero() {
		secs = 0
	}
	attS, okS, errS, dropS := st.attempted.Load()-attM, st.ok.Load()-okM, st.errs.Load()-errM, st.dropped.Load()-dropM
	st.errMu.Lock()
	kindsOut := st.errKinds
	st.errMu.Unlock()
	sum := map[string]any{
		"app": *app, "target_tps": *tps, "workers": *workers, "duration_s": duration.Seconds(), "ramp_s": ramp.Seconds(), "measured_s": secs,
		"exit": exit, "stopped_reason": reason,
		"operations": attS, "ok": okS, "errors": errS, "dropped": dropS, "offered": attS + dropS,
		"achieved_ok_tps": safeDiv(float64(okS), secs), "achieved_attempted_tps": safeDiv(float64(attS), secs),
		"error_rate": safeDiv(float64(errS), float64(attS)), "dropped_share": safeDiv(float64(dropS), float64(attS+dropS)),
		"svc_ms":        map[string]float64{"p50": quantile(ds, ns, 0.5), "p95": quantile(ds, ns, 0.95), "p99": quantile(ds, ns, 0.99), "p999": quantile(ds, ns, 0.999), "max": float64(st.svc.max.Load()) / 1e6},
		"lag_ms":        map[string]float64{"p99": quantile(dl, nl, 0.99), "max": float64(st.lag.max.Load()) / 1e6},
		"inserts_total": st.inserts.Load(), "updates_total": st.updates.Load(), "reads_total": st.reads.Load(), "error_kinds": kindsOut,
		"started": t0.UTC().Format(time.RFC3339), "ended": end.UTC().Format(time.RFC3339),
	}
	b, _ := json.MarshalIndent(sum, "", " ")
	fatal(os.WriteFile(filepath.Join(*out, "summary.json"), b, 0o640))
	fmt.Printf("\n%s: %d operations, %d errors (%.2f%%), %d dropped, %.0f ok/s of %.0f target; svc p50 %.1f p95 %.1f p99 %.1f max %.0f ms; lag p99 %.1f ms. exit %d %s\n",
		*app, attS, errS, 100*safeDiv(float64(errS), float64(attS)), dropS, safeDiv(float64(okS), secs), *tps,
		quantile(ds, ns, 0.5), quantile(ds, ns, 0.95), quantile(ds, ns, 0.99), float64(st.svc.max.Load())/1e6, quantile(dl, nl, 0.99), exit, reason)
	os.Exit(exit)
}

func safeDiv(a, b float64) float64 {
	if b == 0 {
		return 0
	}
	return a / b
}

func fatal(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// monitorTarget samples serverStatus every 5 seconds with a small client of its own and writes what shows how the target
// copes: write rates, connections, queues and the cache.
func monitorTarget(ctx context.Context, uri, app, path string) {
	c, err := mongo.Connect(ctx, options.Client().ApplyURI(uri).SetAppName(app).SetMaxPoolSize(2).SetServerSelectionTimeout(10*time.Second))
	if err != nil {
		return
	}
	defer func() { _ = c.Disconnect(context.Background()) }()
	f, err := os.Create(path) // #nosec G304 -- a path given on the command line
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	w := csv.NewWriter(f)
	_ = w.Write([]string{"ts", "insert_s", "update_s", "command_s", "conns_current", "conns_available", "queue_readers", "queue_writers", "cache_used_MB", "cache_dirty_MB", "ok"})
	var prev map[string]int64
	var prevT time.Time
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		var ss bson.M
		cctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		err := c.Database("admin").RunCommand(cctx, bson.D{{Key: "serverStatus", Value: 1}}).Decode(&ss)
		cancel()
		now := time.Now()
		if err != nil {
			_ = w.Write([]string{now.UTC().Format(time.RFC3339), "", "", "", "", "", "", "", "", "", "false"})
			w.Flush()
			continue
		}
		oc, _ := ss["opcounters"].(bson.M)
		cur := map[string]int64{"insert": num(oc["insert"]), "update": num(oc["update"]), "command": num(oc["command"])}
		rate := func(k string) string {
			if prev == nil {
				return ""
			}
			return fmt.Sprintf("%.0f", float64(cur[k]-prev[k])/now.Sub(prevT).Seconds())
		}
		conns, _ := ss["connections"].(bson.M)
		gl, _ := ss["globalLock"].(bson.M)
		q, _ := gl["currentQueue"].(bson.M)
		wt, _ := ss["wiredTiger"].(bson.M)
		cache, _ := wt["cache"].(bson.M)
		_ = w.Write([]string{now.UTC().Format(time.RFC3339), rate("insert"), rate("update"), rate("command"), fmt.Sprint(num(conns["current"])), fmt.Sprint(num(conns["available"])),
			fmt.Sprint(num(q["readers"])), fmt.Sprint(num(q["writers"])), fmt.Sprintf("%.0f", float64(num(cache["bytes currently in the cache"]))/1e6),
			fmt.Sprintf("%.0f", float64(num(cache["tracked dirty bytes in the cache"]))/1e6), "true"})
		w.Flush()
		prev, prevT = cur, now
	}
}

func num(v any) int64 {
	switch x := v.(type) {
	case int32:
		return int64(x)
	case int64:
		return x
	case float64:
		return int64(x)
	}
	return 0
}
