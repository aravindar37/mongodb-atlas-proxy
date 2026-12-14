// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

// connchurn opens and closes client connections at a fixed rate, to measure what a new connection costs the proxy (a
// SCRAM login, a TLS handshake, a client certificate). Each cycle creates a client with a pool of one connection, pings
// and disconnects: the proxy sees two new connections per cycle (the driver's monitoring connection and the pooled one).
//
//	connchurn -uri 'mongodb://10.0.17.165:28016/?appName=fcost' -rate 100 -duration 40s
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func main() {
	uri := flag.String("uri", os.Getenv("CONNCHURN_URI"), "connection string (or $CONNCHURN_URI)")
	rate := flag.Float64("rate", 100, "client connect cycles per second")
	duration := flag.Duration("duration", 40*time.Second, "time to run")
	workers := flag.Int("workers", 32, "concurrent cycles")
	flag.Parse()
	if *uri == "" {
		fmt.Fprintln(os.Stderr, "-uri is required")
		os.Exit(2)
	}
	var ok, bad atomic.Int64
	var firstErr atomic.Value
	jobs := make(chan struct{}, 1024)
	var wg sync.WaitGroup
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				c, err := mongo.Connect(ctx, options.Client().ApplyURI(*uri).SetMaxPoolSize(1).SetServerSelectionTimeout(10*time.Second))
				if err == nil {
					err = c.Ping(ctx, nil)
					_ = c.Disconnect(context.Background())
				}
				cancel()
				if err != nil {
					bad.Add(1)
					firstErr.CompareAndSwap(nil, err.Error())
				} else {
					ok.Add(1)
				}
			}
		}()
	}
	start := time.Now()
	tick := time.NewTicker(time.Second / time.Duration(*rate))
	defer tick.Stop()
	for time.Since(start) < *duration {
		<-tick.C
		select {
		case jobs <- struct{}{}:
		default:
		}
	}
	close(jobs)
	wg.Wait()
	secs := time.Since(start).Seconds()
	out := map[string]any{"ok": ok.Load(), "failed": bad.Load(), "seconds": secs, "cycles_per_second": float64(ok.Load()) / secs}
	if e := firstErr.Load(); e != nil {
		out["first_error"] = e
	}
	b, _ := json.Marshal(out)
	fmt.Println(string(b))
}
