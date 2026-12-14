package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

// outcome of one long operation
type outcome struct {
	kind     string // "cursor", "txn (callback API)", "txn (manual)", "short"
	ok       bool
	attempts int    // callback API: how often the callback ran
	class    string // failure class
	label    string // transient or retryable label the driver put on the error
	at       time.Duration
	progress string // how far it got
	detail   string
}

func labelOf(err error) string {
	var l interface{ HasErrorLabel(string) bool }
	if errors.As(err, &l) {
		for _, name := range []string{"TransientTransactionError", "RetryableWriteError", "UnknownTransactionCommitResult"} {
			if l.HasErrorLabel(name) {
				return name
			}
		}
	}
	return "-"
}

// chaos opens many long cursors and long transactions at once, then keeps running short operations, so that a proxy
// can be killed while all of them are open. It reports what each kind of operation did.
func chaos(ctx context.Context, client *mongo.Client, dbName string, docs, batch, cursors, txnsCB, txnsManual, statements int, cursorPause, txnPause time.Duration) bool {
	db := client.Database(dbName)
	items := db.Collection("items")
	txnColl := db.Collection("txn", options.Collection().SetWriteConcern(writeconcern.Majority()).SetReadConcern(readconcern.Majority()))
	short := db.Collection("short")
	for _, c := range []*mongo.Collection{items, txnColl, short} {
		_ = c.Drop(ctx)
	}
	// a transaction that creates a collection conflicts with other transactions that do the same (WriteConflict, code
	// 112): create it first, so that the test measures the proxy and not this server rule
	if err := db.CreateCollection(ctx, "txn"); err != nil {
		fmt.Println("setup create:", err)
		return false
	}
	pad := strings.Repeat("x", 200)
	seed := make([]any, 0, docs)
	for i := 0; i < docs; i++ {
		seed = append(seed, bson.D{{Key: "i", Value: i}, {Key: "pad", Value: pad}})
	}
	if _, err := db.Collection("items", options.Collection().SetWriteConcern(writeconcern.Majority())).InsertMany(ctx, seed); err != nil {
		fmt.Println("setup insert:", err)
		return false
	}
	start := time.Now()
	fmt.Printf("chaos started %s UTC: %d cursors (%d docs, %d per batch, %v between batches), %d callback transactions and %d manual transactions (%d statements, %v apart)\n",
		start.UTC().Format("15:04:05"), cursors, docs, batch, cursorPause, txnsCB, txnsManual, statements, txnPause)

	var mu sync.Mutex
	var results []outcome
	add := func(o outcome) {
		o.at = time.Since(start)
		mu.Lock()
		results = append(results, o)
		mu.Unlock()
		if !o.ok {
			fmt.Printf("  FAIL %s +%5.1fs %-20s %-24s label %-26s %s %s\n", time.Now().UTC().Format("15:04:05.000"), o.at.Seconds(), o.kind, o.class, o.label, o.progress, o.detail)
		}
	}
	var wg sync.WaitGroup
	stagger := func(i, n int) { time.Sleep(time.Duration(i) * 4 * time.Second / time.Duration(max(n, 1))) }

	for i := 0; i < cursors; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			stagger(i, cursors)
			opCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
			defer cancel()
			cur, err := items.Find(opCtx, bson.D{}, options.Find().SetBatchSize(int32(batch)).SetSort(bson.D{{Key: "i", Value: 1}}))
			if err != nil {
				add(outcome{kind: "cursor", class: classify(err), label: labelOf(err), detail: short80(err)})
				return
			}
			defer cur.Close(ctx)
			n := 0
			for {
				if cur.RemainingBatchLength() == 0 {
					time.Sleep(cursorPause) // the next Next sends a getMore
				}
				if !cur.Next(opCtx) {
					break
				}
				n++
			}
			if err := cur.Err(); err != nil {
				add(outcome{kind: "cursor", class: classify(err), label: labelOf(err), progress: fmt.Sprintf("after %d/%d docs", n, docs), detail: short80(err)})
				return
			}
			if n != docs {
				add(outcome{kind: "cursor", class: "wrong count", progress: fmt.Sprintf("%d/%d docs", n, docs)})
				return
			}
			add(outcome{kind: "cursor", ok: true})
		}(i)
	}
	for i := 0; i < txnsCB; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			stagger(i, txnsCB)
			opCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
			defer cancel()
			sess, err := client.StartSession()
			if err != nil {
				add(outcome{kind: "txn (callback API)", class: classify(err), detail: short80(err)})
				return
			}
			defer sess.EndSession(ctx)
			id := fmt.Sprintf("cb%d-%d", start.UnixNano(), i)
			attempts := 0
			_, err = sess.WithTransaction(opCtx, func(sc mongo.SessionContext) (any, error) {
				attempts++
				if _, err := txnColl.InsertOne(sc, bson.D{{Key: "_id", Value: fmt.Sprintf("%s-%d", id, attempts)}, {Key: "n", Value: 0}}); err != nil {
					return nil, err
				}
				for s := 1; s < statements; s++ {
					time.Sleep(txnPause)
					if _, err := txnColl.UpdateOne(sc, bson.D{{Key: "_id", Value: fmt.Sprintf("%s-%d", id, attempts)}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: 1}}}}); err != nil {
						return nil, err
					}
				}
				return nil, nil
			}, options.Transaction().SetWriteConcern(writeconcern.Majority()).SetReadConcern(readconcern.Majority()))
			if err != nil {
				add(outcome{kind: "txn (callback API)", attempts: attempts, class: classify(err), label: labelOf(err), detail: short80(err)})
				return
			}
			add(outcome{kind: "txn (callback API)", ok: true, attempts: attempts})
		}(i)
	}
	for i := 0; i < txnsManual; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			stagger(i, txnsManual)
			opCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
			defer cancel()
			sess, err := client.StartSession()
			if err != nil {
				add(outcome{kind: "txn (manual)", class: classify(err), detail: short80(err)})
				return
			}
			defer sess.EndSession(ctx)
			id := fmt.Sprintf("m%d-%d", start.UnixNano(), i)
			err = mongo.WithSession(opCtx, sess, func(sc mongo.SessionContext) error {
				if err := sess.StartTransaction(options.Transaction().SetWriteConcern(writeconcern.Majority()).SetReadConcern(readconcern.Majority())); err != nil {
					return err
				}
				if _, err := txnColl.InsertOne(sc, bson.D{{Key: "_id", Value: id}, {Key: "n", Value: 0}}); err != nil {
					return fmt.Errorf("statement 1: %w", err)
				}
				for s := 1; s < statements; s++ {
					time.Sleep(txnPause)
					if _, err := txnColl.UpdateOne(sc, bson.D{{Key: "_id", Value: id}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: 1}}}}); err != nil {
						return fmt.Errorf("statement %d of %d: %w", s+1, statements, err)
					}
				}
				if err := sess.CommitTransaction(sc); err != nil {
					return fmt.Errorf("commit: %w", err)
				}
				return nil
			})
			if err != nil {
				add(outcome{kind: "txn (manual)", class: classify(err), label: labelOf(err), detail: short80(err)})
				return
			}
			add(outcome{kind: "txn (manual)", ok: true})
		}(i)
	}
	// short operations all the time: they show what new work sees while a proxy is down
	stopShort := make(chan struct{})
	var shortWG sync.WaitGroup
	var shortOK, shortFail atomic.Int64
	shortWG.Add(1)
	go func() {
		defer shortWG.Done()
		for i := 0; ; i++ {
			select {
			case <-stopShort:
				return
			case <-time.After(250 * time.Millisecond):
			}
			opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			t0 := time.Now()
			_, err := short.InsertOne(opCtx, bson.D{{Key: "i", Value: i}})
			if err == nil {
				err = short.FindOne(opCtx, bson.D{{Key: "i", Value: i}}).Err()
			}
			cancel()
			if err != nil {
				shortFail.Add(1)
				add(outcome{kind: "short", class: classify(err), label: labelOf(err), detail: fmt.Sprintf("took %dms %s", time.Since(t0).Milliseconds(), short80(err))})
			} else {
				shortOK.Add(1)
			}
		}
	}()
	wg.Wait()
	close(stopShort)
	shortWG.Wait()

	fmt.Printf("\nRESULT after %s\n", time.Since(start).Round(time.Second))
	pass := true
	for _, kind := range []string{"cursor", "txn (callback API)", "txn (manual)"} {
		ok, bad, retried := 0, 0, 0
		classes := map[string]int{}
		labels := map[string]int{}
		for _, r := range results {
			if r.kind != kind {
				continue
			}
			if r.ok {
				ok++
				if r.attempts > 1 {
					retried++
				}
			} else {
				bad++
				classes[r.class]++
				labels[r.label]++
			}
		}
		if bad > 0 {
			pass = false
		}
		fmt.Printf("  %-20s completed %2d  failed %2d", kind, ok, bad)
		if kind == "txn (callback API)" {
			fmt.Printf("  (completed after a driver retry: %d)", retried)
		}
		fmt.Println()
		if bad > 0 {
			fmt.Printf("      failures by class: %s\n      by error label:    %s\n", mapStr(classes), mapStr(labels))
		}
	}
	fmt.Printf("  %-20s completed %2d  failed %2d  (insert + read, every 250 ms, all the time)\n", "short operations", shortOK.Load(), shortFail.Load())
	for _, c := range []*mongo.Collection{items, txnColl, short} {
		_ = c.Drop(ctx)
	}
	return pass
}

func short80(err error) string {
	s := strings.ReplaceAll(err.Error(), "\n", " ")
	if len(s) > 90 {
		s = s[:90]
	}
	return s
}

func mapStr(m map[string]int) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return strings.Join(parts, ", ")
}
