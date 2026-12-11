// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

// mongo-api-compatibility-test runs the same MongoDB API calls directly against the server and through mongodb-atlas-proxy, and checks
// that what the caller sees, and what is left in the database, is identical.
//
//	COMPAT_DIRECT_URI='mongodb+srv://user:pass@cluster/' go run . -proxy mongodb://127.0.0.1:27016/
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type sideResult struct {
	Result  any
	Err     string
	Elapsed time.Duration
}

type outcome struct {
	ID, Area, Name string
	Status         string // PASS, FAIL, WARN, KNOWN, ERROR, SKIP
	Detail         string
	DirectMs       int64
	ProxyMs        int64
}

func main() {
	directURI := flag.String("direct", os.Getenv("COMPAT_DIRECT_URI"), "server URI without the proxy (or set COMPAT_DIRECT_URI; keeps credentials out of the process list)")
	proxyURI := flag.String("proxy", "mongodb://127.0.0.1:27016/", "URI of the proxy")
	only := flag.String("only", "", "regexp: run cases whose ID, area or name matches")
	skip := flag.String("skip", "", "regexp: skip cases whose ID or area matches")
	report := flag.String("report", "", "write a JSON report to this file")
	list := flag.Bool("list", false, "list the cases and exit")
	catalog := flag.String("catalog", "", "write the case catalogue (id, area, name, requirements, known difference) as JSON to this file and exit")
	keep := flag.Bool("keep", false, "do not drop the test databases afterwards")
	verbose := flag.Bool("v", false, "print the normalized results of failing cases")
	selftest := flag.Bool("selftest", false, "also run the control cases that must fail")
	flag.Parse()

	sort.SliceStable(cases, func(i, j int) bool { return cases[i].ID < cases[j].ID })
	if *catalog != "" {
		type entry struct {
			ID, Area, Name string
			MinVer         float64 `json:",omitempty"`
			ReplSet        bool    `json:",omitempty"`
			MinNodes       int     `json:",omitempty"`
			Known          string  `json:",omitempty"`
			NoSnap         bool    `json:",omitempty"`
			TimeoutSeconds int     `json:",omitempty"`
		}
		var out []entry
		for _, c := range cases {
			if c.Area != "selftest" {
				out = append(out, entry{c.ID, c.Area, c.Name, c.MinVer, c.ReplSet, c.MinNodes, c.Known, c.NoSnap, int(c.Timeout / time.Second)})
			}
		}
		b, _ := json.MarshalIndent(out, "", " ")
		if err := os.WriteFile(*catalog, b, 0o644); err != nil {
			fmt.Println(err)
			os.Exit(2)
		}
		fmt.Printf("%d cases written to %s\n", len(out), *catalog)
		return
	}
	if *list {
		for _, c := range cases {
			if c.Area == "selftest" {
				continue
			}
			fmt.Printf("%-6s %-20s %s\n", c.ID, c.Area, c.Name)
		}
		fmt.Printf("%d cases\n", len(cases))
		return
	}
	if *directURI == "" {
		fmt.Println("no direct URI: set COMPAT_DIRECT_URI or -direct")
		os.Exit(2)
	}
	onlyRe, skipRe := compileOpt(*only), compileOpt(*skip)

	ctx := context.Background()
	mk := func(uri, app string) (*mongo.Client, func(mod func(*options.ClientOptions)) (*mongo.Client, error), error) {
		newClient := func(mod func(*options.ClientOptions)) (*mongo.Client, error) {
			o := options.Client().ApplyURI(uri).SetAppName(app).SetServerSelectionTimeout(20 * time.Second)
			if mod != nil {
				mod(o)
			}
			return mongo.Connect(ctx, o)
		}
		c, err := newClient(nil)
		return c, newClient, err
	}
	dc, dNew, err := mk(*directURI, "compat-direct")
	must(err, "connect direct")
	pc, pNew, err := mk(*proxyURI, "compat-proxy")
	must(err, "connect proxy")
	defer dc.Disconnect(ctx)
	defer pc.Disconnect(ctx)
	pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	must(dc.Ping(pctx, nil), "ping direct")
	must(pc.Ping(pctx, nil), "ping through the proxy")
	cancel()

	caps := detect(ctx, dc)
	fmt.Printf("server %s  replica set: %v  sharded: %v\n\n", caps.Version, caps.ReplSet, caps.Sharded)

	runID := fmt.Sprintf("%x", time.Now().Unix()%0xfffff)
	var outcomes []outcome
	counts := map[string]int{}
	for _, c := range cases {
		if c.Area == "selftest" && !*selftest {
			continue
		}
		if onlyRe != nil && !(onlyRe.MatchString(c.ID) || onlyRe.MatchString(c.Area) || onlyRe.MatchString(c.Name)) {
			continue
		}
		if skipRe != nil && (skipRe.MatchString(c.ID) || skipRe.MatchString(c.Area)) {
			continue
		}
		o := outcome{ID: c.ID, Area: c.Area, Name: c.Name}
		switch {
		case c.MinVer > caps.Major:
			o.Status, o.Detail = "SKIP", fmt.Sprintf("needs server %.1f or newer", c.MinVer)
		case c.MinNodes > caps.Nodes:
			o.Status, o.Detail = "SKIP", fmt.Sprintf("needs %d replica set members, the server has %d", c.MinNodes, caps.Nodes)
		case c.ReplSet && !caps.ReplSet:
			o.Status, o.Detail = "SKIP", "needs a replica set"
		default:
			dbBase := fmt.Sprintf("pc%s_%s", runID, strings.ToLower(c.ID))
			dRes, dRaw := runSide(ctx, c, "direct", dc, dNew, dbBase+"_d", caps, dc, *keep)
			pRes, pRaw := runSide(ctx, c, "proxy", pc, pNew, dbBase+"_p", caps, dc, *keep)
			o.DirectMs, o.ProxyMs = dRes.Elapsed.Milliseconds(), pRes.Elapsed.Milliseconds()
			o.Status, o.Detail = compare(c, dRes, pRes, dRaw, pRaw, dbBase+"_d", dbBase+"_p", *verbose)
		}
		counts[o.Status]++
		outcomes = append(outcomes, o)
		line := fmt.Sprintf("%-6s %-5s %-13s %s", o.ID, o.Status, c.Area, c.Name)
		if o.Status != "PASS" && o.Detail != "" {
			line += "\n         " + strings.ReplaceAll(o.Detail, "\n", "\n         ")
		}
		fmt.Println(line)
	}

	fmt.Println()
	var keys []string
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s %d", k, counts[k]))
	}
	fmt.Printf("%d cases: %s\n", len(outcomes), strings.Join(parts, ", "))

	if !*keep {
		if names, err := dc.ListDatabaseNames(ctx, bson.D{{Key: "name", Value: bson.D{{Key: "$regex", Value: `^pc[0-9a-f]+_[a-z]+[0-9]+_[dp]$`}}}}); err == nil {
			fmt.Printf("leftover test databases: %d\n", len(names))
			for _, n := range names {
				_ = dc.Database(n).Drop(ctx)
			}
		}
	}
	if *report != "" {
		b, _ := json.MarshalIndent(map[string]any{"server": caps.Version, "replicaSet": caps.ReplSet, "counts": counts, "cases": outcomes}, "", " ")
		_ = os.WriteFile(*report, b, 0o644)
	}
	if counts["FAIL"] > 0 || counts["ERROR"] > 0 {
		os.Exit(1)
	}
}

type raw struct{ res, snap any }

// runSide executes one case on one side and returns its normalized-ready result.
func runSide(ctx context.Context, c Case, side string, cl *mongo.Client, newClient func(func(*options.ClientOptions)) (*mongo.Client, error), db string, caps Caps, admin *mongo.Client, keep bool) (sideResult, raw) {
	timeout := c.Timeout
	if timeout == 0 {
		timeout = 90 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_ = admin.Database(db).Drop(ctx) // clean start, always through the direct connection
	if !keep {
		defer func() { _ = admin.Database(db).Drop(context.Background()) }()
	}
	e := &Env{Side: side, C: cl, DB: cl.Database(db), Ctx: cctx, Caps: caps, NewClient: newClient}
	start := time.Now()
	var res any
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("panic: %v", r)
			}
		}()
		res, err = c.Run(e)
	}()
	out := sideResult{Elapsed: time.Since(start)}
	if err != nil {
		out.Err = err.Error()
		return out, raw{}
	}
	var snap any
	if !c.NoSnap {
		time.Sleep(150 * time.Millisecond) // let unacknowledged writes land
		s, serr := Snapshot(e)
		if serr != nil {
			out.Err = "snapshot: " + serr.Error()
			return out, raw{}
		}
		snap = s
	}
	return out, raw{res: res, snap: snap}
}

func compare(c Case, d, p sideResult, dr, pr raw, dDB, pDB string, verbose bool) (string, string) {
	if d.Err != "" || p.Err != "" {
		switch {
		case d.Err != "" && p.Err != "":
			return "ERROR", fmt.Sprintf("the case itself failed on both sides (a problem with the test, or the server): %s", d.Err)
		case d.Err != "":
			return "ERROR", "failed directly but not through the proxy: " + d.Err
		default:
			st := "FAIL"
			if c.Known != "" {
				st = "KNOWN"
			}
			return st, "works directly but fails through the proxy: " + p.Err + knownNote(c)
		}
	}
	tree := func(r raw, noMsg bool, dbs ...string) (any, error) {
		cr, err := canon(r.res)
		if err != nil {
			return nil, err
		}
		cs, err := canon(r.snap)
		if err != nil {
			return nil, err
		}
		st := newNorm(dbs...)
		st.noMsg = noMsg
		return bson.D{{Key: "result", Value: st.norm(cr, "")}, {Key: "state", Value: st.norm(cs, "")}}, nil
	}
	build := func(strict bool) (any, any, error) {
		dt, err1 := tree(dr, strict, dDB, pDB)
		pt, err2 := tree(pr, strict, dDB, pDB)
		if err1 != nil || err2 != nil {
			return nil, nil, fmt.Errorf("%v %v", err1, err2)
		}
		return dt, pt, nil
	}
	dt, pt, err := build(true)
	if err != nil {
		return "ERROR", "cannot normalize results: " + err.Error()
	}
	if df := diff(dt, pt, ""); df != "" {
		st := "FAIL"
		if c.Known != "" {
			st = "KNOWN"
		}
		if full1, full2, err := build(false); err == nil {
			if dm := diff(full1, full2, ""); dm != "" && dm != df {
				df += "\nwith error texts: " + dm
			}
		}
		if verbose {
			df += "\n  direct: " + short(dt) + "\n  proxy:  " + short(pt)
		}
		return st, strings.TrimPrefix(df, ".") + knownNote(c)
	}
	dt, pt, err = build(false)
	if err == nil {
		if df := diff(dt, pt, ""); df != "" {
			return "WARN", "only an error message differs: " + strings.TrimPrefix(df, ".")
		}
	}
	return "PASS", ""
}

func knownNote(c Case) string {
	if c.Known == "" {
		return ""
	}
	return "\n(known difference: " + c.Known + ")"
}

func detect(ctx context.Context, c *mongo.Client) Caps {
	var caps Caps
	var bi bson.D
	if err := c.Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&bi); err == nil {
		caps.Version, _ = Get(bi, "version").(string)
		if arr, ok := Get(bi, "versionArray").(bson.A); ok && len(arr) >= 2 {
			caps.Major = toF(arr[0]) + toF(arr[1])/10
		}
	}
	var h bson.D
	if err := c.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&h); err == nil {
		_, caps.ReplSet = Get(h, "setName").(string)
		caps.Sharded = Get(h, "msg") == "isdbgrid"
		if hosts, ok := Get(h, "hosts").(bson.A); ok {
			caps.Nodes = len(hosts)
		}
	}
	return caps
}

func toF(v any) float64 {
	switch t := v.(type) {
	case int32:
		return float64(t)
	case int64:
		return float64(t)
	case float64:
		return t
	}
	return 0
}

func compileOpt(s string) *regexp.Regexp {
	if s == "" {
		return nil
	}
	return regexp.MustCompile("(?i)" + s)
}

func must(err error, what string) {
	if err != nil {
		fmt.Printf("%s: %v\n", what, err)
		os.Exit(2)
	}
}
