// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package main

import (
	"fmt"
	"regexp"
	"sort"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// Keys whose values differ between two otherwise identical executions (clocks, ids, signatures). They are removed
// from every result before comparison.
var volatileKeys = map[string]bool{
	"$clusterTime": true, "operationTime": true, "$configServerState": true, "$topologyTime": true, "electionId": true,
	"lastWriteDate": true, "localTime": true, "uuid": true, "signature": true, "opTime": true, "lsid": true,
	"connectionId": true, "uploadDate": true, "$gleStats": true, "lastCommittedOpTime": true, "operationTimeMs": true,
	"commitTimestamp": true, "recoveryTimestamp": true,
}

var numRe = regexp.MustCompile(`(cursor id |[Tt]xnNumber[: ]+|[Tt]ransaction |transaction with txnNumber )-?\d+`)

var tsRe = regexp.MustCompile(`Timestamp\(\d+, ?\d+\)|BinData\(\d+, [0-9A-Fa-f]+\)|keyId: \d+`)

var uuidRe = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)

type normState struct {
	oids    map[primitive.ObjectID]int
	replace *strings.Replacer
	noMsg   bool // drop "message" fields (error texts) for the strict comparison
}

func newNorm(dbNames ...string) *normState {
	var pairs []string
	for _, n := range dbNames {
		pairs = append(pairs, n, "<db>")
	}
	return &normState{oids: map[primitive.ObjectID]int{}, replace: strings.NewReplacer(pairs...)}
}

// canon turns any Go value into an ordered BSON tree (bson.D / bson.A / scalars).
func canon(v any) (any, error) {
	raw, err := bson.Marshal(bson.D{{Key: "r", Value: v}})
	if err != nil {
		return nil, err
	}
	var d bson.D
	if err := bson.Unmarshal(raw, &d); err != nil {
		return nil, err
	}
	return d[0].Value, nil
}

func (s *normState) norm(v any, parent string) any {
	switch t := v.(type) {
	case bson.D:
		out := make(bson.D, 0, len(t))
		for _, e := range t {
			if volatileKeys[e.Key] {
				continue
			}
			if s.noMsg && e.Key == "message" {
				continue
			}
			if parent == "cursor" && e.Key == "id" {
				if id, ok := e.Value.(int64); ok && id != 0 {
					out = append(out, bson.E{Key: "id", Value: "<cursor>"})
					continue
				}
			}
			out = append(out, bson.E{Key: e.Key, Value: s.norm(e.Value, e.Key)})
		}
		return out
	case bson.A:
		out := make(bson.A, len(t))
		for i, x := range t {
			out[i] = s.norm(x, parent)
		}
		return out
	case primitive.ObjectID:
		n, ok := s.oids[t]
		if !ok {
			n = len(s.oids) + 1
			s.oids[t] = n
		}
		return fmt.Sprintf("<oid#%d>", n)
	case string:
		return tsRe.ReplaceAllString(numRe.ReplaceAllString(uuidRe.ReplaceAllString(s.replace.Replace(t), "<uuid>"), "${1}<n>"), "<x>")
	default:
		return v
	}
}

// ext renders a tree as canonical extended JSON.
func ext(v any) string {
	b, err := bson.MarshalExtJSON(bson.D{{Key: "r", Value: v}}, true, false)
	if err != nil {
		return "<unrenderable: " + err.Error() + ">"
	}
	return string(b)
}

// diff returns the first difference between two normalized trees, as "path: a != b".
func diff(a, b any, path string) string {
	switch x := a.(type) {
	case bson.D:
		y, ok := b.(bson.D)
		if !ok {
			return fmt.Sprintf("%s: %s != %s", path, short(a), short(b))
		}
		for i := 0; i < len(x) || i < len(y); i++ {
			switch {
			case i >= len(x):
				return fmt.Sprintf("%s.%s: missing on the direct side, proxy has %s", path, y[i].Key, short(y[i].Value))
			case i >= len(y):
				return fmt.Sprintf("%s.%s: direct has %s, missing on the proxy side", path, x[i].Key, short(x[i].Value))
			case x[i].Key != y[i].Key:
				return fmt.Sprintf("%s: field %d is %q on the direct side and %q on the proxy side", path, i, x[i].Key, y[i].Key)
			}
			if d := diff(x[i].Value, y[i].Value, path+"."+x[i].Key); d != "" {
				return d
			}
		}
		return ""
	case bson.A:
		y, ok := b.(bson.A)
		if !ok {
			return fmt.Sprintf("%s: %s != %s", path, short(a), short(b))
		}
		if len(x) != len(y) {
			return fmt.Sprintf("%s: array length %d (direct) != %d (proxy)", path, len(x), len(y))
		}
		for i := range x {
			if d := diff(x[i], y[i], fmt.Sprintf("%s[%d]", path, i)); d != "" {
				return d
			}
		}
		return ""
	}
	if ext(a) != ext(b) {
		return fmt.Sprintf("%s: %s (direct) != %s (proxy)", path, short(a), short(b))
	}
	return ""
}

func short(v any) string {
	s := ext(v)
	s = strings.TrimPrefix(s, `{"r":`)
	s = strings.TrimSuffix(s, "}")
	if len(s) > 160 {
		s = s[:160] + "…"
	}
	return s
}

// sortedKeys is a helper for building results from Go maps without random ordering.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
