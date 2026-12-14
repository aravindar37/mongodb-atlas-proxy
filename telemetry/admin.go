// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package telemetry

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// promBounds are the histogram upper bounds in seconds exposed on /metrics.
var promBounds = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// promCut[i] is how many fine buckets (from 0) have an upper bound of at most promBounds[i].
var promCut = func() []int {
	cut := make([]int, len(promBounds))
	for i, b := range promBounds {
		n := 0
		for n < nBuckets && bucketUpperNs(n)/1e9 <= b {
			n++
		}
		cut[i] = n
	}
	return cut
}()

func esc(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	return strings.ReplaceAll(s, "\n", `\n`)
}

// WritePrometheus renders the live counters in the Prometheus text format.
func (r *Recorder) WritePrometheus(w io.Writer) {
	enabled := 0
	if r.enabled.Load() {
		enabled = 1
	}
	fmt.Fprintf(w, "# HELP atlasproxy_telemetry_enabled 1 when per-app telemetry is collecting.\n# TYPE atlasproxy_telemetry_enabled gauge\natlasproxy_telemetry_enabled %d\n", enabled)
	fmt.Fprintf(w, "# HELP atlasproxy_telemetry_dropped_total Telemetry records that could not be written.\n# TYPE atlasproxy_telemetry_dropped_total counter\natlasproxy_telemetry_dropped_total %d\n", r.Dropped.Load())

	apps := r.listApps()
	fmt.Fprint(w, "# HELP atlasproxy_app_ops_total Operations handled, by app, command, upstream role and result.\n# TYPE atlasproxy_app_ops_total counter\n")
	for _, a := range apps {
		for c := range a.ops {
			for t := range a.ops[c] {
				for res := 0; res < 2; res++ {
					if n := a.ops[c][t][res].Load(); n > 0 {
						result := "ok"
						if res == 1 {
							result = "error"
						}
						fmt.Fprintf(w, "atlasproxy_app_ops_total{cluster=\"%s\",app=\"%s\",cmd=\"%s\",target=\"%s\",result=\"%s\"} %d\n",
							esc(a.cluster), esc(a.name), commandNames[c], targetNames[t], result, n)
					}
				}
			}
		}
	}

	hist := func(metric, help string, series int) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s histogram\n", metric, help, metric)
		for _, a := range apps {
			for i := range a.cls {
				cs := &a.cls[i]
				var counts [nBuckets]uint64
				for b := 0; b < nBuckets; b++ {
					counts[b] = cs.h[series][b].Load()
				}
				total := histCount(&counts)
				if total == 0 {
					continue
				}
				labels := fmt.Sprintf("cluster=\"%s\",app=\"%s\",class=\"%s\"", esc(a.cluster), esc(a.name), classNames[i])
				var cum uint64
				idx := 0
				for k, bound := range promBounds {
					for idx < promCut[k] {
						cum += counts[idx]
						idx++
					}
					fmt.Fprintf(w, "%s_bucket{%s,le=\"%g\"} %d\n", metric, labels, bound, cum)
				}
				fmt.Fprintf(w, "%s_bucket{%s,le=\"+Inf\"} %d\n", metric, labels, total)
				fmt.Fprintf(w, "%s_sum{%s} %g\n%s_count{%s} %d\n", metric, labels, float64(cs.sum[series].Load())/1e9, metric, labels, total)
			}
		}
	}
	hist("atlasproxy_app_request_seconds", "Time from the request arriving to the reply being written, by app and class.", serTotal)
	hist("atlasproxy_app_upstream_seconds", "Time on the pooled connection to MongoDB, by app and class.", serUpstream)
	hist("atlasproxy_app_wait_seconds", "Time spent selecting a server and checking out a connection, by app and class.", serWait)

	fmt.Fprint(w, "# HELP atlasproxy_app_operations_total Requests of the app, not counting what a driver sends by itself (heartbeats, logins, ping, session clean-up). This is the number to compare with the app's own count.\n# TYPE atlasproxy_app_operations_total counter\n")
	for _, a := range apps {
		var n int64
		for i := range a.cls {
			if i != classHandshake {
				n += a.cls[i].n.Load()
			}
		}
		fmt.Fprintf(w, "atlasproxy_app_operations_total{cluster=\"%s\",app=\"%s\"} %d\n", esc(a.cluster), esc(a.name), n)
	}
	fmt.Fprint(w, "# HELP atlasproxy_app_docs_total Documents (insert) or statements (update, delete) carried by successful write batches, by app and command.\n# TYPE atlasproxy_app_docs_total counter\n")
	for _, a := range apps {
		for c := range a.docs {
			if n := a.docs[c].Load(); n > 0 {
				fmt.Fprintf(w, "atlasproxy_app_docs_total{cluster=\"%s\",app=\"%s\",cmd=\"%s\"} %d\n", esc(a.cluster), esc(a.name), commandNames[c], n)
			}
		}
	}
	fmt.Fprint(w, "# HELP atlasproxy_app_bytes_total Request and response bytes, by app and direction.\n# TYPE atlasproxy_app_bytes_total counter\n")
	for _, a := range apps {
		fmt.Fprintf(w, "atlasproxy_app_bytes_total{cluster=\"%s\",app=\"%s\",dir=\"in\"} %d\n", esc(a.cluster), esc(a.name), a.bytesIn.Load())
		fmt.Fprintf(w, "atlasproxy_app_bytes_total{cluster=\"%s\",app=\"%s\",dir=\"out\"} %d\n", esc(a.cluster), esc(a.name), a.bytesOut.Load())
	}
	fmt.Fprint(w, "# HELP atlasproxy_app_connections Open client connections, by app.\n# TYPE atlasproxy_app_connections gauge\n")
	for _, a := range apps {
		fmt.Fprintf(w, "atlasproxy_app_connections{cluster=\"%s\",app=\"%s\"} %d\n", esc(a.cluster), esc(a.name), a.conns.Load())
	}
	fmt.Fprint(w, "# HELP atlasproxy_app_inflight Requests in flight, by app.\n# TYPE atlasproxy_app_inflight gauge\n")
	for _, a := range apps {
		fmt.Fprintf(w, "atlasproxy_app_inflight{cluster=\"%s\",app=\"%s\"} %d\n", esc(a.cluster), esc(a.name), a.inflight.Load())
	}
	fmt.Fprint(w, "# HELP atlasproxy_rejected_total Connections and requests the proxy refused, by reason.\n# TYPE atlasproxy_rejected_total counter\n")
	for i, name := range rejectReasons {
		fmt.Fprintf(w, "atlasproxy_rejected_total{reason=\"%s\"} %d\n", name, r.rejected[i].Load())
	}
	fmt.Fprint(w, "# HELP atlasproxy_app_throttle_total What the limiter decided, by app and outcome (delayed, rejected, would_delay, would_reject, overrun, exempt).\n# TYPE atlasproxy_app_throttle_total counter\n")
	for _, a := range apps {
		for i := range a.thr {
			if n := a.thr[i].Load(); n > 0 {
				fmt.Fprintf(w, "atlasproxy_app_throttle_total{cluster=\"%s\",app=\"%s\",outcome=\"%s\"} %d\n", esc(a.cluster), esc(a.name), throttleNames[i], n)
			}
		}
	}
	fmt.Fprint(w, "# HELP atlasproxy_app_throttle_delay_seconds_total Time that requests were held back by the limiter, by app.\n# TYPE atlasproxy_app_throttle_delay_seconds_total counter\n")
	for _, a := range apps {
		if n := a.thrDelayNs.Load(); n > 0 {
			fmt.Fprintf(w, "atlasproxy_app_throttle_delay_seconds_total{cluster=\"%s\",app=\"%s\"} %g\n", esc(a.cluster), esc(a.name), float64(n)/1e9)
		}
	}
	fmt.Fprint(w, "# HELP atlasproxy_app_errors_total Failed operations, by app and MongoDB error code (-1 is a transport failure).\n# TYPE atlasproxy_app_errors_total counter\n")
	for _, a := range apps {
		a.errMu.Lock()
		for code, n := range a.errCodes {
			fmt.Fprintf(w, "atlasproxy_app_errors_total{cluster=\"%s\",app=\"%s\",code=\"%d\"} %d\n", esc(a.cluster), esc(a.name), code, n)
		}
		a.errMu.Unlock()
	}
}

// Status is the data behind /status: lifetime totals per app.
func (r *Recorder) Status() map[string]any {
	var apps []map[string]any
	for _, a := range r.listApps() {
		ops := map[string]int64{}
		target := map[string]int64{}
		var total, errs int64
		for c := range a.ops {
			for t := range a.ops[c] {
				for res := 0; res < 2; res++ {
					n := a.ops[c][t][res].Load()
					if n == 0 {
						continue
					}
					ops[commandNames[c]] += n
					target[targetNames[t]] += n
					total += n
					if res == 1 {
						errs += n
					}
				}
			}
		}
		docs := map[string]int64{}
		for c := range a.docs {
			if n := a.docs[c].Load(); n > 0 {
				docs[commandNames[c]] = n
			}
		}
		classes := map[string]int64{}
		var operations int64
		for i := range a.cls {
			if n := a.cls[i].n.Load(); n > 0 {
				classes[classNames[i]] = n
				if i != classHandshake {
					operations += n
				}
			}
		}
		thr := map[string]int64{}
		for i := range a.thr {
			if n := a.thr[i].Load(); n > 0 {
				thr[throttleNames[i]] = n
			}
		}
		apps = append(apps, map[string]any{"throttle": thr, "throttle_delay_ms": float64(a.thrDelayNs.Load()) / 1e6, "cluster": a.cluster, "app": a.name, "requests": total, "operations": operations, "errors": errs,
			"ops": ops, "docs": docs, "target": target, "classes": classes, "conns": a.conns.Load(), "inflight": a.inflight.Load(),
			"bytes_in": a.bytesIn.Load(), "bytes_out": a.bytesOut.Load()})
	}
	rejected := map[string]int64{}
	for i, name := range rejectReasons {
		if n := r.rejected[i].Load(); n > 0 {
			rejected[name] = n
		}
	}
	out := map[string]any{"rejected": rejected, "enabled": r.enabled.Load(), "level": r.CurrentLevel().String(), "window_s": r.window.Seconds(),
		"dropped": r.Dropped.Load(), "stream_subscribers": r.hub.Subscribers(), "apps": apps}
	for name, f := range r.extras {
		out[name] = f()
	}
	return out
}

// AdminHandler serves /healthz, /metrics, /status, /telemetry/stream and POST /reload. If token is not empty, everything except
// /healthz needs "Authorization: Bearer <token>". healthy may be nil.
func (r *Recorder) AdminHandler(token string, healthy func() bool) http.Handler {
	mux := http.NewServeMux()
	auth := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, req *http.Request) {
			if token != "" {
				got := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ")
				if subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1 {
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
			}
			next(w, req)
		}
	}
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, req *http.Request) {
		if healthy != nil && !healthy() {
			http.Error(w, "no primary", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("/metrics", auth(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		r.WritePrometheus(w)
	}))
	mux.HandleFunc("/status", auth(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(r.Status())
	}))
	mux.HandleFunc("/reload", auth(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "use POST", http.StatusMethodNotAllowed)
			return
		}
		if r.reload == nil {
			http.NotFound(w, req)
			return
		}
		ctx, cancel := context.WithTimeout(req.Context(), 30*time.Second)
		defer cancel()
		res, err := r.reload(ctx)
		w.Header().Set("Content-Type", "application/json")
		status := http.StatusOK
		out := map[string]any{"reloaded": res}
		if err != nil {
			status = http.StatusInternalServerError
			out["error"] = err.Error()
		}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(out)
	}))
	mux.HandleFunc("/telemetry/stream", auth(func(w http.ResponseWriter, req *http.Request) {
		fl, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		ch, cancel := r.hub.Subscribe()
		defer cancel()
		fmt.Fprint(w, ": connected\n\n")
		fl.Flush()
		keep := time.NewTicker(15 * time.Second)
		defer keep.Stop()
		for {
			select {
			case line := <-ch:
				fmt.Fprintf(w, "data: %s\n\n", line)
				fl.Flush()
			case <-keep.C:
				fmt.Fprint(w, ": keepalive\n\n")
				fl.Flush()
			case <-req.Context().Done():
				return
			}
		}
	}))
	return mux
}
