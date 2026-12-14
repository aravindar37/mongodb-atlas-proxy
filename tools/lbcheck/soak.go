package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/readpref"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

// category counters for one reporting interval and for the whole run
type counters struct {
	ok, failed, retried atomic.Int64
	maxMs               atomic.Int64
}

func (c *counters) observe(d time.Duration) {
	ms := d.Milliseconds()
	for {
		cur := c.maxMs.Load()
		if ms <= cur || c.maxMs.CompareAndSwap(cur, ms) {
			return
		}
	}
}

// classify turns an error into a short name for the failure log
func classify(err error) string {
	var cmd mongo.CommandError
	msg := err.Error()
	switch {
	case err == nil:
		return ""
	case strings.Contains(msg, "server selection"):
		return "ServerSelectionTimeout"
	case strings.Contains(msg, "unexpectedly closed") || strings.Contains(msg, "was cleared") || strings.Contains(msg, "connection reset") || strings.Contains(msg, "broken pipe"):
		return "ConnectionLost"
	case errors.As(err, &cmd):
		switch cmd.Code {
		case 43:
			return "CursorNotFound(43)"
		case 463:
			return "Throttled(463)"
		case 251:
			return "NoSuchTransaction(251)"
		}
		return fmt.Sprintf("command code %d", cmd.Code)
	case strings.Contains(err.Error(), "server selection"):
		return "ServerSelectionTimeout"
	case errors.Is(err, context.DeadlineExceeded):
		return "OperationTimeout"
	case mongo.IsNetworkError(err):
		return "NetworkError"
	}
	return "other"
}

// soak runs one transaction worker and two cursor workers (primary and secondaryPreferred) for the duration, each at
// its own pace, prints a line every 10 s and one line for every failure.
func soak(ctx context.Context, client *mongo.Client, dbName string, docs, batch int, d, txnEvery, cursorEvery time.Duration) bool {
	db := client.Database(dbName)
	items := db.Collection("items")
	secItems := db.Collection("items", options.Collection().SetReadPreference(readpref.SecondaryPreferred()))
	txnColl := db.Collection("txn", options.Collection().SetWriteConcern(writeconcern.Majority()).SetReadConcern(readconcern.Majority()))
	_ = items.Drop(ctx)
	_ = txnColl.Drop(ctx)
	pad := strings.Repeat("x", 200)
	seed := make([]any, 0, docs)
	for i := 0; i < docs; i++ {
		seed = append(seed, bson.D{{Key: "i", Value: i}, {Key: "pad", Value: pad}})
	}
	if _, err := db.Collection("items", options.Collection().SetWriteConcern(writeconcern.Majority())).InsertMany(ctx, seed); err != nil {
		fmt.Println("setup insert:", err)
		return false
	}
	// secondaries replicate a moment later: start the clock when a secondary read sees every document
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(500 * time.Millisecond) {
		if n, err := secItems.CountDocuments(ctx, bson.D{}); err == nil && int(n) == docs {
			break
		} else if time.Now().After(deadline) {
			fmt.Println("setup: secondaries did not catch up:", n, err)
			return false
		}
	}

	names := []string{"transactions", "getMore primary", "getMore secondaryPreferred"}
	total := [3]*counters{{}, {}, {}}
	win := [3]*counters{{}, {}, {}}
	start := time.Now()
	runCtx, stop := context.WithTimeout(ctx, d)
	defer stop()
	var logMu sync.Mutex
	fail := func(cat int, err error, took time.Duration) {
		total[cat].failed.Add(1)
		win[cat].failed.Add(1)
		logMu.Lock()
		fmt.Printf("  FAIL %s  +%5.1fs  %-26s %-22s took %5dms  %.110s\n", time.Now().UTC().Format("15:04:05.000"), time.Since(start).Seconds(), names[cat], classify(err), took.Milliseconds(), strings.ReplaceAll(err.Error(), "\n", " "))
		logMu.Unlock()
	}
	success := func(cat int, took time.Duration) {
		total[cat].ok.Add(1)
		win[cat].ok.Add(1)
		total[cat].observe(took)
		win[cat].observe(took)
	}

	var wg sync.WaitGroup
	loop := func(every time.Duration, fn func(i int)) {
		defer wg.Done()
		for i := 0; runCtx.Err() == nil; i++ {
			t0 := time.Now()
			fn(i)
			if rest := every - time.Since(t0); rest > 0 {
				select {
				case <-time.After(rest):
				case <-runCtx.Done():
				}
			}
		}
	}
	wg.Add(3)
	go loop(txnEvery, func(i int) {
		t0 := time.Now()
		opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		sess, err := client.StartSession()
		if err != nil {
			fail(0, err, time.Since(t0))
			return
		}
		defer sess.EndSession(ctx)
		id := fmt.Sprintf("t%d-%d", start.UnixNano(), i)
		attempts := 0
		_, err = sess.WithTransaction(opCtx, func(sc mongo.SessionContext) (any, error) {
			attempts++
			if _, err := txnColl.InsertOne(sc, bson.D{{Key: "_id", Value: id}, {Key: "v", Value: 1}}); err != nil {
				return nil, err
			}
			if _, err := txnColl.UpdateOne(sc, bson.D{{Key: "_id", Value: id}}, bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: 2}}}}); err != nil {
				return nil, err
			}
			var got bson.M
			if err := txnColl.FindOne(sc, bson.D{{Key: "_id", Value: id}}).Decode(&got); err != nil {
				return nil, err
			}
			if got["v"] != int32(2) {
				return nil, fmt.Errorf("read your own write: v=%v", got["v"])
			}
			return nil, nil
		}, options.Transaction().SetWriteConcern(writeconcern.Majority()).SetReadConcern(readconcern.Majority()))
		if err == nil {
			var after bson.M
			err = txnColl.FindOne(opCtx, bson.D{{Key: "_id", Value: id}}).Decode(&after)
			if err == nil && after["v"] != int32(2) {
				err = fmt.Errorf("committed value v=%v", after["v"])
			}
		}
		if attempts > 1 {
			total[0].retried.Add(1)
			win[0].retried.Add(1)
		}
		if err != nil {
			fail(0, err, time.Since(t0))
			return
		}
		success(0, time.Since(t0))
	})
	cursor := func(cat int, coll *mongo.Collection) func(int) {
		return func(int) {
			t0 := time.Now()
			opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			cur, err := coll.Find(opCtx, bson.D{}, options.Find().SetBatchSize(int32(batch)).SetSort(bson.D{{Key: "i", Value: 1}}))
			if err != nil {
				fail(cat, err, time.Since(t0))
				return
			}
			defer cur.Close(ctx)
			n := 0
			for cur.Next(opCtx) {
				n++
			}
			if err := cur.Err(); err != nil {
				fail(cat, fmt.Errorf("after %d of %d documents: %w", n, docs, err), time.Since(t0))
				return
			}
			if n != docs {
				fail(cat, fmt.Errorf("got %d documents, want %d", n, docs), time.Since(t0))
				return
			}
			success(cat, time.Since(t0))
		}
	}
	go loop(cursorEvery, cursor(1, items))
	go loop(cursorEvery, cursor(2, secItems))

	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	line := func(label string, c [3]*counters, reset bool) {
		fmt.Printf("%s  ", label)
		for i := range c {
			ok, bad, re, mx := c[i].ok.Load(), c[i].failed.Load(), c[i].retried.Load(), c[i].maxMs.Load()
			fmt.Printf("| %-5s ok %3d fail %3d retried %2d max %5dms ", [3]string{"txn", "getM", "getM-sec"}[i], ok, bad, re, mx)
			if reset {
				c[i].ok.Store(0)
				c[i].failed.Store(0)
				c[i].retried.Store(0)
				c[i].maxMs.Store(0)
			}
		}
		fmt.Println()
	}
	fmt.Printf("soak started %s UTC, duration %s\n", start.UTC().Format("15:04:05"), d)
	for running := true; running; {
		select {
		case <-tick.C:
			line(fmt.Sprintf("%s +%3ds", time.Now().UTC().Format("15:04:05"), int(time.Since(start).Seconds())), win, true)
		case <-done:
			running = false
		}
	}
	fmt.Printf("\nTOTAL over %s\n", time.Since(start).Round(time.Second))
	pass := true
	for i := range names {
		ok, bad := total[i].ok.Load(), total[i].failed.Load()
		fmt.Printf("  %-28s ok %4d  failed %3d  (%.2f%% successful)  succeeded after a retry %d  slowest %d ms\n", names[i], ok, bad, 100*float64(ok)/float64(max(ok+bad, 1)), total[i].retried.Load(), total[i].maxMs.Load())
		if bad > 0 {
			pass = false
		}
	}
	_ = items.Drop(ctx)
	_ = txnColl.Drop(ctx)
	return pass
}
