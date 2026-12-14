// lbcheck runs transactions and multi-batch cursors (getMore) through a proxy address, typically a load balancer in
// front of several proxy instances, and reports how many of each succeeded. It writes only to its own database.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/readpref"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

type result struct {
	n   int
	err error
}

func main() {
	uri := flag.String("uri", "", "connection string of the proxy or load balancer (no credentials needed when the proxy has no auth)")
	app := flag.String("app", "lb-e2e", "appName")
	db := flag.String("db", "lbcheck", "database to use")
	n := flag.Int("n", 25, "operations per category")
	docs := flag.Int("docs", 500, "documents in the cursor collection")
	batch := flag.Int("batch", 10, "cursor batch size (docs/batch-1 getMore calls per cursor)")
	workers := flag.Int("workers", 5, "concurrent operations (more connections, so more spread over the instances)")
	duration := flag.Duration("duration", 0, "soak mode: run transactions and cursors for this long instead of -n operations")
	txnEvery := flag.Duration("txn-every", time.Second, "soak mode: one transaction this often")
	cursorEvery := flag.Duration("cursor-every", 3*time.Second, "soak mode: one cursor (primary, and one secondaryPreferred) this often")
	chaosMode := flag.Bool("chaos", false, "open many long cursors and transactions at once and keep running short operations (kill a proxy meanwhile)")
	cursors := flag.Int("cursors", 40, "chaos mode: long cursors")
	txnsCB := flag.Int("txn-callback", 20, "chaos mode: long transactions through the callback API (WithTransaction)")
	txnsManual := flag.Int("txn-manual", 20, "chaos mode: long transactions with manual commit")
	statements := flag.Int("statements", 12, "chaos mode: statements per transaction")
	cursorPause := flag.Duration("cursor-pause", 500*time.Millisecond, "chaos mode: pause before each getMore")
	txnPause := flag.Duration("txn-pause", 4*time.Second, "chaos mode: pause between statements of a transaction")
	flag.Parse()
	if *uri == "" {
		fmt.Fprintln(os.Stderr, "-uri is required")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *duration+10*time.Minute)
	defer cancel()

	opts := options.Client().ApplyURI(*uri).SetAppName(*app).SetMaxPoolSize(uint64(*workers) * 2).SetMinPoolSize(uint64(*workers) * 2).
		SetServerSelectionTimeout(15 * time.Second)
	client, err := mongo.Connect(ctx, opts)
	if err != nil {
		fmt.Println("connect:", err)
		os.Exit(1)
	}
	defer func() { _ = client.Disconnect(ctx) }()
	if err := client.Ping(ctx, nil); err != nil {
		fmt.Println("ping:", err)
		os.Exit(1)
	}
	if *chaosMode {
		if !chaos(ctx, client, *db, *docs, *batch, *cursors, *txnsCB, *txnsManual, *statements, *cursorPause, *txnPause) {
			os.Exit(1)
		}
		return
	}
	if *duration > 0 {
		if !soak(ctx, client, *db, *docs, *batch, *duration, *txnEvery, *cursorEvery) {
			os.Exit(1)
		}
		return
	}
	d := client.Database(*db)
	items := d.Collection("items")
	txnColl := d.Collection("txn", options.Collection().SetWriteConcern(writeconcern.Majority()).SetReadConcern(readconcern.Majority()))
	_ = items.Drop(ctx)
	_ = txnColl.Drop(ctx)

	// setup: the cursor collection
	pad := strings.Repeat("x", 200)
	batchDocs := make([]any, 0, *docs)
	for i := 0; i < *docs; i++ {
		batchDocs = append(batchDocs, bson.D{{Key: "i", Value: i}, {Key: "pad", Value: pad}})
	}
	if _, err := items.InsertMany(ctx, batchDocs); err != nil {
		fmt.Println("setup insert:", err)
		os.Exit(1)
	}

	failed := 0
	report := func(name string, results []result, want int) {
		ok := 0
		var firstErr error
		for _, r := range results {
			if r.err == nil && r.n == want {
				ok++
			} else if firstErr == nil {
				if r.err != nil {
					firstErr = r.err
				} else {
					firstErr = fmt.Errorf("got %d, want %d", r.n, want)
				}
			}
		}
		status := "PASS"
		if ok != len(results) {
			status = "FAIL"
			failed++
		}
		fmt.Printf("%-52s %2d/%2d successful  %s\n", name, ok, len(results), status)
		if firstErr != nil {
			fmt.Printf("    first failure: %v\n", firstErr)
		}
	}
	run := func(count int, fn func(i int) result) []result {
		out := make([]result, count)
		var wg sync.WaitGroup
		sem := make(chan struct{}, *workers)
		for i := 0; i < count; i++ {
			wg.Add(1)
			sem <- struct{}{}
			go func(i int) {
				defer wg.Done()
				defer func() { <-sem }()
				out[i] = fn(i)
			}(i)
		}
		wg.Wait()
		return out
	}

	// 1. transactions: three statements (insert, update, read-your-write) and a commit, then a check from outside
	txnResults := run(*n, func(i int) result {
		sess, err := client.StartSession()
		if err != nil {
			return result{err: err}
		}
		defer sess.EndSession(ctx)
		id := fmt.Sprintf("t%d", i)
		_, err = sess.WithTransaction(ctx, func(sc mongo.SessionContext) (any, error) {
			if _, err := txnColl.InsertOne(sc, bson.D{{Key: "_id", Value: id}, {Key: "v", Value: 1}}); err != nil {
				return nil, fmt.Errorf("insert: %w", err)
			}
			if _, err := txnColl.UpdateOne(sc, bson.D{{Key: "_id", Value: id}}, bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: 2}}}}); err != nil {
				return nil, fmt.Errorf("update: %w", err)
			}
			var got bson.M
			if err := txnColl.FindOne(sc, bson.D{{Key: "_id", Value: id}}).Decode(&got); err != nil {
				return nil, fmt.Errorf("find in transaction: %w", err)
			}
			if got["v"] != int32(2) {
				return nil, fmt.Errorf("read your own write: v=%v", got["v"])
			}
			return nil, nil
		}, options.Transaction().SetWriteConcern(writeconcern.Majority()).SetReadConcern(readconcern.Majority()))
		if err != nil {
			return result{err: err}
		}
		var after bson.M
		if err := txnColl.FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&after); err != nil {
			return result{err: fmt.Errorf("committed document not found: %w", err)}
		}
		if after["v"] != int32(2) {
			return result{err: fmt.Errorf("committed value v=%v", after["v"])}
		}
		return result{n: 1}
	})
	report("transactions (insert, update, read, commit)", txnResults, 1)

	cursorRun := func(coll *mongo.Collection) []result {
		return run(*n, func(i int) result {
			cur, err := coll.Find(ctx, bson.D{}, options.Find().SetBatchSize(int32(*batch)).SetSort(bson.D{{Key: "i", Value: 1}}))
			if err != nil {
				return result{err: err}
			}
			defer cur.Close(ctx)
			count := 0
			for cur.Next(ctx) {
				count++
			}
			return result{n: count, err: cur.Err()}
		})
	}
	getMores := (*docs+*batch-1) / *batch - 1
	report(fmt.Sprintf("getMore: %d-doc cursors, %d getMore each, primary", *docs, getMores), cursorRun(items), *docs)
	// the case where the second proxy has no cache entry for the cursor: a secondary read
	sec := d.Collection("items", options.Collection().SetReadPreference(readpref.SecondaryPreferred()))
	report("getMore: same cursors, secondaryPreferred (extra)", cursorRun(sec), *docs)

	_ = items.Drop(ctx)
	_ = txnColl.Drop(ctx)
	if failed > 0 {
		os.Exit(1)
	}
}
