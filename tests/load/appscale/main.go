// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

// appscale tests a proxy with very many apps: each app has its own user (scale-00001 ..), its own database (scale_00001 ..)
// with one small collection, and its own driver client, and the apps are split in two halves over two clusters (the first
// half on the first listener, the second half on the second). It has three commands:
//
//	appscale seed -total 20000                  fill the databases on the clusters directly (ATLAS_URI_1, ATLAS_URI_2)
//	appscale run  -seeds h1,h2 -ports 27016,27026 -apps 5000 -rate 1500 -duration 3m -out dir
//	appscale drop -total 20000                  drop the databases again
//
// The users are written to the metadata store with proxy/cmd/metaseed (-user-prefix scale- -db-prefix scale_ -digits 5).
// The password of every user is APPSCALE_PASSWORD. run opens one client per active app, with every proxy in the seed
// list (the driver picks the instance for each operation), logs in as the app, sends a find of one document so that the
// connection and the login are done, and then sends operations at a Poisson rate spread over the active apps (open
// loop: latency is counted from the scheduled time as well as from the send).
package main

import (
	"context"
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

const (
	histBuckets = 170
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
	i := sort.SearchFloat64s(histBounds[:], float64(d))
	h.c[i].Add(1)
	h.n.Add(1)
	for {
		m := h.max.Load()
		if int64(d) <= m || h.max.CompareAndSwap(m, int64(d)) {
			break
		}
	}
}

type snap [histBuckets + 1]uint64

func (h *hist) snap() (s snap) {
	for i := range h.c {
		s[i] = h.c[i].Load()
	}
	return
}

func (a snap) minus(b snap) (d snap) {
	for i := range a {
		d[i] = a[i] - b[i]
	}
	return
}

func (s snap) count() (n uint64) {
	for _, k := range s {
		n += k
	}
	return
}

func (s snap) q(q float64) float64 { // milliseconds
	n := s.count()
	if n == 0 {
		return 0
	}
	target := uint64(math.Ceil(q * float64(n)))
	var cum uint64
	for i, k := range s {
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

func (s snap) mean() float64 {
	n := s.count()
	if n == 0 {
		return 0
	}
	var sum float64
	for i, k := range s {
		if i < histBuckets {
			sum += float64(k) * histBounds[i] / 1e6
		}
	}
	return sum / float64(n)
}

func pcts(s snap) map[string]float64 {
	return map[string]float64{"mean": round(s.mean()), "p50": round(s.q(0.5)), "p90": round(s.q(0.9)), "p95": round(s.q(0.95)), "p99": round(s.q(0.99)), "p999": round(s.q(0.999))}
}

func round(v float64) float64 { return math.Round(v*100) / 100 }

func errKind(err error) string {
	var ce mongo.CommandError
	switch {
	case errors.Is(err, context.DeadlineExceeded) || mongo.IsTimeout(err):
		return "timeout"
	case errors.As(err, &ce):
		return fmt.Sprintf("command %d %s", ce.Code, ce.Name)
	}
	s := err.Error()
	if len(s) > 110 {
		s = s[:110]
	}
	return s
}

type errs struct {
	mu sync.Mutex
	m  map[string]uint64
}

func (e *errs) note(err error) {
	k := errKind(err)
	e.mu.Lock()
	if e.m == nil {
		e.m = map[string]uint64{}
	}
	if len(e.m) < 15 || e.m[k] > 0 {
		e.m[k]++
	} else {
		e.m["other"]++
	}
	e.mu.Unlock()
}

func (e *errs) get() map[string]uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	o := map[string]uint64{}
	for k, v := range e.m {
		o[k] = v
	}
	return o
}

func name(prefix string, i int) string { return fmt.Sprintf("%s%05d", prefix, i) }

// half: the cluster an app belongs to (0 for the first half of the numbers)
func half(i, total int) int {
	if i <= total/2 {
		return 0
	}
	return 1
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: appscale seed|run|drop [flags]")
		os.Exit(2)
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	total := fs.Int("total", 20000, "apps in all; the first half lives on cluster 1, the second half on cluster 2")
	workers := fs.Int("workers", 64, "seed, drop: parallel workers")
	docs := fs.Int("docs", 20, "seed: documents in the collection of every app")
	seeds := fs.String("seeds", "", "run: proxy hosts, all of them in the seed list of every client")
	ports := fs.String("ports", "27016,27026", "run: listener port of cluster 1 and of cluster 2 on every proxy")
	apps := fs.Int("apps", 500, "run: active apps (half on each cluster: the first apps of each half)")
	rate := fs.Float64("rate", 1000, "run: operations per second over all active apps")
	dur := fs.Duration("duration", 3*time.Minute, "run: measured time after the bring-up")
	connRate := fs.Int("connect-rate", 150, "run: apps brought up per second")
	maxInflight := fs.Int("max-inflight", 3000, "run: operations in flight at once; more are dropped")
	readShare := fs.Float64("read-share", 0.7, "run: share of finds; the rest is 2/3 inserts and 1/3 updates")
	poolMax := fs.Uint64("pool-max", 2, "run: maxPoolSize of every client")
	opTimeout := fs.Duration("op-timeout", 15*time.Second, "run: timeout of one operation")
	out := fs.String("out", "appscale-out", "run: directory for summary.json and timeline.csv")
	from := fs.Int("from", 1, "drop, seed: first app number")
	to := fs.Int("to", 0, "drop, seed: last app number (default: -total)")
	quiet := fs.Bool("quiet", false, "less output")
	_ = fs.Parse(os.Args[2:])
	if *to == 0 {
		*to = *total
	}
	switch cmd {
	case "seed", "drop":
		seedOrDrop(cmd, *total, *from, *to, *workers, *docs, *quiet)
	case "run":
		run(runCfg{total: *total, seeds: strings.Split(*seeds, ","), ports: strings.Split(*ports, ","), apps: *apps, rate: *rate, dur: *dur, connRate: *connRate,
			maxInflight: *maxInflight, readShare: *readShare, poolMax: *poolMax, opTimeout: *opTimeout, out: *out})
	default:
		fmt.Fprintln(os.Stderr, "unknown command", cmd)
		os.Exit(2)
	}
}

func seedOrDrop(cmd string, total, from, to, workers, docs int, quiet bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Hour)
	defer cancel()
	var cl [2]*mongo.Client
	for k := range cl {
		u := os.Getenv(fmt.Sprintf("ATLAS_URI_%d", k+1))
		if u == "" {
			must(fmt.Errorf("ATLAS_URI_%d is not set", k+1))
		}
		c, err := mongo.Connect(ctx, options.Client().ApplyURI(u).SetMaxPoolSize(uint64(workers)).SetAppName("appscale-"+cmd))
		must(err)
		cl[k] = c
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	var done, failed atomic.Int64
	payload := strings.Repeat("x", 100)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				db := cl[half(i, total)].Database(name("scale_", i))
				var err error
				if cmd == "drop" {
					err = db.Drop(ctx)
				} else {
					batch := make([]any, docs)
					for d := range batch {
						batch[d] = bson.M{"_id": int32(d + 1), "n": int32(0), "payload": payload}
					}
					_, err = db.Collection("items").InsertMany(ctx, batch, options.InsertMany().SetOrdered(false))
					if mongo.IsDuplicateKeyError(err) {
						err = nil
					}
				}
				if err != nil {
					if failed.Add(1) <= 5 {
						fmt.Fprintln(os.Stderr, "app", i, err)
					}
				}
				if n := done.Add(1); !quiet && n%1000 == 0 {
					fmt.Printf("%s: %d apps, %d failed\n", cmd, n, failed.Load())
				}
			}
		}()
	}
	for i := from; i <= to; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	fmt.Printf("%s: %d apps (%d..%d), %d failed\n", cmd, to-from+1, from, to, failed.Load())
	for _, c := range cl {
		_ = c.Disconnect(ctx)
	}
}

type runCfg struct {
	total       int
	seeds       []string
	ports       []string
	apps        int
	rate        float64
	dur         time.Duration
	connRate    int
	maxInflight int
	readShare   float64
	poolMax     uint64
	opTimeout   time.Duration
	out         string
}

type app struct {
	n       int
	cluster int
	coll    *mongo.Collection
	client  *mongo.Client
}

// activeApps picks n apps, half from each cluster: the first ones of each half (so that a store with only the first users
// of each half serves them)
func activeApps(total, n int) []int {
	var list []int
	h := total / 2
	for c := 0; c < 2; c++ {
		k := n / 2
		if c == 0 {
			k = n - n/2
		}
		for j := 0; j < k; j++ {
			list = append(list, c*h+1+j)
		}
	}
	return list
}

func cpuTicks() (ticks int64, rssKB int64, threads int64) {
	b, err := os.ReadFile("/proc/self/stat")
	if err == nil {
		f := strings.Fields(string(b[strings.LastIndex(string(b), ")")+2:]))
		var u, s int64
		_, _ = fmt.Sscan(f[11], &u)
		_, _ = fmt.Sscan(f[12], &s)
		ticks = u + s
	}
	if b, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, l := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(l, "VmHWM:") {
				_, _ = fmt.Sscan(strings.Fields(l)[1], &rssKB)
			}
			if strings.HasPrefix(l, "Threads:") {
				_, _ = fmt.Sscan(strings.Fields(l)[1], &threads)
			}
		}
	}
	return
}

func run(c runCfg) {
	pw := os.Getenv("APPSCALE_PASSWORD")
	if pw == "" || len(c.seeds) == 0 || c.seeds[0] == "" {
		must(errors.New("APPSCALE_PASSWORD and -seeds are required"))
	}
	must(os.MkdirAll(c.out, 0o755))
	list := activeApps(c.total, c.apps)
	rand.Shuffle(len(list), func(i, j int) { list[i], list[j] = list[j], list[i] })

	stop := make(chan struct{})
	var stopOnce sync.Once
	stopNow := func() { stopOnce.Do(func() { close(stop) }) }
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() { <-sig; stopNow() }()
	go func() {
		for {
			time.Sleep(time.Second)
			if _, err := os.Stat(filepath.Join(c.out, "STOP")); err == nil {
				stopNow()
				return
			}
		}
	}()

	// ---- bring-up: one client per app, login and first request
	fmt.Printf("bring-up of %d apps at %d per second ...\n", len(list), c.connRate)
	var ready []*app
	var readyMu sync.Mutex
	var bringErrs errs
	var bringFailed atomic.Int64
	var bringHist hist
	t0 := time.Now()
	tick := time.NewTicker(time.Second / time.Duration(c.connRate))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 400)
bringUp:
	for k, n := range list {
		select {
		case <-stop:
			break bringUp
		case <-tick.C:
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(n int) {
			defer wg.Done()
			defer func() { <-sem }()
			cl := half(n, c.total)
			var hosts []string
			for _, s := range c.seeds {
				hosts = append(hosts, s+":"+c.ports[cl])
			}
			uri := fmt.Sprintf("mongodb://%s:%s@%s/%s?authSource=admin&authMechanism=SCRAM-SHA-256&appName=%s", name("scale-", n), pw, strings.Join(hosts, ","), name("scale_", n), name("scale-", n))
			client, err := mongo.Connect(context.Background(), options.Client().ApplyURI(uri).SetMaxPoolSize(c.poolMax).SetMinPoolSize(0).
				SetServerSelectionTimeout(45*time.Second).SetConnectTimeout(20*time.Second))
			if err != nil {
				bringFailed.Add(1)
				bringErrs.note(err)
				return
			}
			coll := client.Database(name("scale_", n)).Collection("items")
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			start := time.Now()
			err = coll.FindOne(ctx, bson.M{"_id": 1}).Err()
			cancel()
			if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
				bringFailed.Add(1)
				bringErrs.note(err)
				_ = client.Disconnect(context.Background())
				return
			}
			bringHist.add(time.Since(start))
			readyMu.Lock()
			ready = append(ready, &app{n: n, cluster: cl, coll: coll, client: client})
			readyMu.Unlock()
		}(n)
		if (k+1)%2000 == 0 {
			fmt.Printf("  %d started, %d ready, %d failed, %s\n", k+1, len(ready), bringFailed.Load(), time.Since(t0).Round(time.Second))
		}
	}
	tick.Stop()
	wg.Wait()
	bringTime := time.Since(t0)
	fmt.Printf("bring-up: %d ready, %d failed in %s\n", len(ready), bringFailed.Load(), bringTime.Round(time.Second))
	bring := map[string]any{"requested": len(list), "ready": len(ready), "failed": bringFailed.Load(), "seconds": round(bringTime.Seconds()), "errors": bringErrs.get(),
		"first_request_ms": pcts(bringHist.snap()), "start_unix": t0.Unix(), "end_unix": t0.Add(bringTime).Unix()}
	if len(ready) == 0 {
		writeSummary(c, bring, nil)
		os.Exit(3)
	}

	// ---- measured phase
	var svc, total hist
	var perCl [2]hist
	var okN, errN, dropped, inflight atomic.Int64
	var opErrs errs
	var reads, ins, upd atomic.Int64
	ticks0, _, _ := cpuTicks()
	startWall := time.Now()
	deadline := startWall.Add(c.dur)
	tlf, err := os.Create(filepath.Join(c.out, "timeline.csv"))
	must(err)
	fmt.Fprintln(tlf, "t,ok,errors,dropped,inflight,p50_ms,p95_ms,p99_ms")
	var wgOps sync.WaitGroup
	done := make(chan struct{})
	var guardBad int
	go func() { // one line per second, and the guard
		defer close(done)
		var prevSnap snap
		var prevOK, prevErr, prevDrop int64
		for t := 1; ; t++ {
			time.Sleep(time.Second)
			s := total.snap()
			d := s.minus(prevSnap)
			ok, er, dr := okN.Load(), errN.Load(), dropped.Load()
			fmt.Fprintf(tlf, "%d,%d,%d,%d,%d,%.2f,%.2f,%.2f\n", t, ok-prevOK, er-prevErr, dr-prevDrop, inflight.Load(), d.q(0.5), d.q(0.95), d.q(0.99))
			if x := (ok - prevOK) + (er - prevErr); x > 20 && float64(er-prevErr)/float64(x) > 0.25 {
				guardBad++
			} else {
				guardBad = 0
			}
			prevSnap, prevOK, prevErr, prevDrop = s, ok, er, dr
			if guardBad >= 10 {
				fmt.Println("guard: more than 25% errors for 10 seconds, stopping")
				stopNow()
			}
			if time.Now().After(deadline) {
				return
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	next := time.Now()
	payload := strings.Repeat("y", 100)
loop:
	for {
		next = next.Add(time.Duration(rng.ExpFloat64() / c.rate * float64(time.Second)))
		if next.After(deadline) {
			break
		}
		if d := time.Until(next); d > 200*time.Microsecond {
			select {
			case <-time.After(d):
			case <-stop:
				break loop
			}
		}
		if inflight.Load() >= int64(c.maxInflight) {
			dropped.Add(1)
			continue
		}
		a := ready[rng.Intn(len(ready))]
		r := rng.Float64()
		sched := next
		kind := 0
		switch {
		case r < c.readShare:
			kind = 0
		case r < c.readShare+(1-c.readShare)*2/3:
			kind = 1
		default:
			kind = 2
		}
		id := int32(rng.Intn(20) + 1)
		inflight.Add(1)
		wgOps.Add(1)
		go func() {
			defer wgOps.Done()
			defer inflight.Add(-1)
			ctx, cancel := context.WithTimeout(context.Background(), c.opTimeout)
			defer cancel()
			start := time.Now()
			var err error
			switch kind {
			case 0:
				err = a.coll.FindOne(ctx, bson.M{"_id": id}).Err()
				if errors.Is(err, mongo.ErrNoDocuments) {
					err = nil
				}
				reads.Add(1)
			case 1:
				_, err = a.coll.InsertOne(ctx, bson.M{"_id": primitive.NewObjectID(), "n": id, "payload": payload})
				ins.Add(1)
			default:
				_, err = a.coll.UpdateOne(ctx, bson.M{"_id": id}, bson.M{"$inc": bson.M{"n": 1}})
				upd.Add(1)
			}
			end := time.Now()
			if err != nil {
				errN.Add(1)
				opErrs.note(err)
				return
			}
			okN.Add(1)
			svc.add(end.Sub(start))
			total.add(end.Sub(sched))
			perCl[a.cluster].add(end.Sub(start))
		}()
	}
	wgOps.Wait()
	<-done
	_ = tlf.Close()
	el := time.Since(startWall)
	ticks1, rssKB, threads := cpuTicks()
	res := map[string]any{
		"start_unix": startWall.Unix(), "end_unix": startWall.Add(el).Unix(), "seconds": round(el.Seconds()), "target_rate": c.rate, "ok": okN.Load(), "errors": errN.Load(), "dropped": dropped.Load(),
		"achieved_ok_per_sec": round(float64(okN.Load()) / el.Seconds()), "error_kinds": opErrs.get(),
		"reads": reads.Load(), "inserts": ins.Load(), "updates": upd.Load(),
		"service_ms": pcts(svc.snap()), "from_schedule_ms": pcts(total.snap()), "max_service_ms": round(float64(svc.max.Load()) / 1e6),
		"cluster1_service_ms": pcts(perCl[0].snap()), "cluster2_service_ms": pcts(perCl[1].snap()),
		"loadgen_cpu_percent_of_one_core": round(float64(ticks1-ticks0) / 100.0 / el.Seconds() * 100), "loadgen_rss_peak_mb": rssKB / 1024, "loadgen_threads": threads,
	}
	writeSummary(c, bring, res)
	fmt.Println(mustJSON(res))
	for _, a := range ready {
		_ = a.client.Disconnect(context.Background())
	}
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func writeSummary(c runCfg, bring map[string]any, res map[string]any) {
	sum := map[string]any{"apps": c.apps, "total": c.total, "seeds": c.seeds, "rate": c.rate, "duration": c.dur.String(), "bring_up": bring, "measured": res}
	b, _ := json.MarshalIndent(sum, "", "  ")
	_ = os.WriteFile(filepath.Join(c.out, "summary.json"), b, 0o644)
}
