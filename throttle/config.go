// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

// Package throttle limits how much of the proxy and of the Atlas cluster one app can use: a rate (token bucket, in
// operations or in documents), a number of operations running at once, and what to do about an app that is over its
// limit (wait a little, or refuse at once). In observe mode it only decides and counts.
package throttle

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
)

// The error that an app gets when it is refused: the overload error that Atlas itself returns (decision D4), so that an
// app handles both in one place and drivers that retry on it back off in the same way.
const (
	DefaultRejectCode     int32 = 463
	DefaultRejectCodeName       = "IngressOperationRateLimitExceeded"
	DefaultRejectMessage        = "Request rejected: ingress operation rate limit exceeded"
)

// DefaultRejectLabels is the one label that a refusal carries: SystemOverloadedError, which tells an app that the cause is
// load. A refusal by the proxy must not be retried by the driver: the app is over its limit, so a retry only adds to
// what is already too much. Drivers that implement the overload retry (pymongo 4.20, Node.js driver 7.10, measured) retry
// an error that has both SystemOverloadedError and RetryableError, which is what Atlas itself sends: 3 tries for each
// refused request, each one counted again by the limiter. With SystemOverloadedError alone every driver that was
// measured (pymongo 4.9 and 4.20, Node.js driver 6.8 and 7.10, Go driver 1.14) makes one try and raises the error.
//
// NoWritesPerformed is left out too (decision D4 asked for it): the MongoDB Go driver 1.14 treats an error that has that
// label (and no retry label it knows) as no error at all. A refused insert then comes back as a success and the
// document is never written; a refused find fails with "database response does not contain a cursor". Measured with
// the proxy in front of MongoDB 8.0: 10 inserts, 2 stored, 10 reported as successful. The code, the code name and the
// message are Atlas's; only the retry labels differ. Add labels through the configuration only after trying every
// driver that the apps use.
var DefaultRejectLabels = []string{"SystemOverloadedError"}

// What an app over its limit gets.
const (
	ModeDelay  = "delay"  // wait for a token for up to max_delay, then refuse
	ModeReject = "reject" // refuse at once
)

// What one command costs.
const (
	CostOps   = "ops"   // 1 per command
	CostItems = "items" // the documents of an insert, the statements of an update or delete batch (1 for other commands)
)

// Names of the apps that are not real apps: requests without a name, and the names beyond the telemetry cap.
const (
	UnknownApp  = "_unknown"
	OverflowApp = "_overflow"
)

// Duration is a time.Duration that reads from JSON as a string ("500ms") or as a number of milliseconds.
type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var v interface{}
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	switch x := v.(type) {
	case string:
		t, err := time.ParseDuration(x)
		if err != nil {
			return err
		}
		*d = Duration(t)
	case float64:
		*d = Duration(time.Duration(x * float64(time.Millisecond)))
	default:
		return fmt.Errorf("a duration is a string such as \"500ms\" or a number of milliseconds, not %v", v)
	}
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

// Rule is a set of limits. A field that is not set (nil, or an empty string) leaves the value of the rule before it
// unchanged; a number set to 0 switches that limit off.
type Rule struct {
	Enabled      *bool     `json:"enabled,omitempty"`        // false: this app is not throttled at all
	OpsPerSec    *float64  `json:"ops_per_sec,omitempty"`    // steady rate of commands (or documents, see cost)
	Burst        *int      `json:"burst,omitempty"`          // how much of a spike the bucket absorbs; default twice the rate
	ReadsPerSec  *float64  `json:"reads_per_sec,omitempty"`  // a separate bucket for reads
	WritesPerSec *float64  `json:"writes_per_sec,omitempty"` // a separate bucket for writes
	Mode         string    `json:"mode,omitempty"`           // delay (default) or reject
	MaxDelay     *Duration `json:"max_delay,omitempty"`      // longest wait in mode delay; default 500ms
	MaxInflight  *int      `json:"max_inflight,omitempty"`   // operations of the app running at once
	Cost         string    `json:"cost,omitempty"`           // ops (default) or items
}

// PatternRule applies its limits to the apps whose name matches the regular expression (the whole name).
type PatternRule struct {
	Match string `json:"match"`
	Rule
}

// Reject describes the reply sent to an app that is refused.
type Reject struct {
	Code     int32    `json:"code,omitempty"`
	CodeName string   `json:"code_name,omitempty"`
	Labels   []string `json:"labels,omitempty"`
	Message  string   `json:"message,omitempty"`
}

// Config is the whole throttling setup. It is read from the command line and, live, from the "throttle" part of the
// dynamic configuration file.
type Config struct {
	Enabled bool `json:"enabled"`
	// Enforce false is observe mode: every request is decided and counted ("would delay", "would reject") and let
	// through. Start there, set the limits from what it shows, then enforce.
	Enforce bool `json:"enforce"`

	Default Rule            `json:"default"`
	Rules   []PatternRule   `json:"rules,omitempty"` // in order; each matching rule changes what the one before set
	Apps    map[string]Rule `json:"apps,omitempty"`  // by app name, last
	// Unknown is applied to the apps that are not real (_unknown, _overflow) before their own entry in Apps.
	Unknown *Rule  `json:"_unknown,omitempty"`
	Reject  Reject `json:"reject,omitempty"`
	// ThrottleGetMore also limits getMore. By default it is only counted: it continues a query that was admitted.
	ThrottleGetMore bool `json:"throttle_getmore,omitempty"`
}

type compiledRule struct {
	re   *regexp.Regexp
	rule Rule
}

// compiled is a Config that has been checked and prepared. The version tells a limiter that its limits changed.
type compiled struct {
	version uint64
	enabled bool
	enforce bool
	def     Rule
	rules   []compiledRule
	apps    map[string]Rule
	unknown *Rule
	reject  Reject
	getmore bool
}

func (c *Rule) validate(where string) error {
	if c.OpsPerSec != nil && *c.OpsPerSec < 0 {
		return fmt.Errorf("%s: ops_per_sec cannot be negative", where)
	}
	if c.ReadsPerSec != nil && *c.ReadsPerSec < 0 {
		return fmt.Errorf("%s: reads_per_sec cannot be negative", where)
	}
	if c.WritesPerSec != nil && *c.WritesPerSec < 0 {
		return fmt.Errorf("%s: writes_per_sec cannot be negative", where)
	}
	if c.Burst != nil && *c.Burst < 0 {
		return fmt.Errorf("%s: burst cannot be negative", where)
	}
	if c.MaxInflight != nil && *c.MaxInflight < 0 {
		return fmt.Errorf("%s: max_inflight cannot be negative", where)
	}
	if c.MaxDelay != nil && time.Duration(*c.MaxDelay) < 0 {
		return fmt.Errorf("%s: max_delay cannot be negative", where)
	}
	switch c.Mode {
	case "", ModeDelay, ModeReject:
	default:
		return fmt.Errorf("%s: mode must be %q or %q, not %q", where, ModeDelay, ModeReject, c.Mode)
	}
	switch c.Cost {
	case "", CostOps, CostItems:
	default:
		return fmt.Errorf("%s: cost must be %q or %q, not %q", where, CostOps, CostItems, c.Cost)
	}
	return nil
}

func compile(cfg Config, version uint64) (*compiled, error) {
	c := &compiled{version: version, enabled: cfg.Enabled, enforce: cfg.Enforce, def: cfg.Default, apps: cfg.Apps, unknown: cfg.Unknown, reject: cfg.Reject, getmore: cfg.ThrottleGetMore}
	if err := cfg.Default.validate("default"); err != nil {
		return nil, err
	}
	for i, pr := range cfg.Rules {
		if pr.Match == "" {
			return nil, fmt.Errorf("rules[%d]: match is empty", i)
		}
		re, err := regexp.Compile("^(?:" + pr.Match + ")$")
		if err != nil {
			return nil, fmt.Errorf("rules[%d]: %v", i, err)
		}
		if err := pr.Rule.validate(fmt.Sprintf("rules[%d]", i)); err != nil {
			return nil, err
		}
		c.rules = append(c.rules, compiledRule{re: re, rule: pr.Rule})
	}
	for name, r := range cfg.Apps {
		if err := r.validate("apps." + name); err != nil {
			return nil, err
		}
	}
	if cfg.Unknown != nil {
		if err := cfg.Unknown.validate("_unknown"); err != nil {
			return nil, err
		}
	}
	if c.reject.Code == 0 {
		c.reject.Code = DefaultRejectCode
	}
	if c.reject.CodeName == "" {
		c.reject.CodeName = DefaultRejectCodeName
	}
	if len(c.reject.Labels) == 0 {
		c.reject.Labels = DefaultRejectLabels
	}
	if c.reject.Message == "" {
		c.reject.Message = DefaultRejectMessage
	}
	if c.reject.Code < 0 {
		return nil, errors.New("reject: code cannot be negative")
	}
	return c, nil
}

// effective is what the rules add up to for one app.
type effective struct {
	off         bool
	ops         float64
	burst       float64
	reads       float64
	writes      float64
	mode        string
	maxDelay    time.Duration
	maxInflight int
	items       bool
}

func overlay(e *effective, burst *int, r Rule) *int {
	if r.Enabled != nil {
		e.off = !*r.Enabled
	}
	if r.OpsPerSec != nil {
		e.ops = *r.OpsPerSec
	}
	if r.ReadsPerSec != nil {
		e.reads = *r.ReadsPerSec
	}
	if r.WritesPerSec != nil {
		e.writes = *r.WritesPerSec
	}
	if r.Burst != nil {
		burst = r.Burst
	}
	if r.Mode != "" {
		e.mode = r.Mode
	}
	if r.MaxDelay != nil {
		e.maxDelay = time.Duration(*r.MaxDelay)
	}
	if r.MaxInflight != nil {
		e.maxInflight = *r.MaxInflight
	}
	if r.Cost != "" {
		e.items = r.Cost == CostItems
	}
	return burst
}

const defaultMaxDelay = 500 * time.Millisecond

// resolve adds up the rules for an app: the default, the patterns in order, for an app that is not a real one the
// _unknown rule, then the app's own entry.
func (c *compiled) resolve(app string) effective {
	e := effective{mode: ModeDelay, maxDelay: defaultMaxDelay}
	var burst *int
	burst = overlay(&e, burst, c.def)
	for _, pr := range c.rules {
		if pr.re.MatchString(app) {
			burst = overlay(&e, burst, pr.rule)
		}
	}
	if c.unknown != nil && (app == UnknownApp || app == OverflowApp) {
		burst = overlay(&e, burst, *c.unknown)
	}
	if r, ok := c.apps[app]; ok {
		burst = overlay(&e, burst, r)
	}
	if burst != nil {
		e.burst = float64(*burst)
	} else {
		e.burst = 2 * e.ops
	}
	if e.burst < 1 {
		e.burst = 1
	}
	return e
}

// ParseConfig reads a throttling configuration from JSON, as it appears in the dynamic configuration file.
func ParseConfig(b []byte) (Config, error) {
	var c Config
	if err := json.Unmarshal(b, &c); err != nil {
		return Config{}, err
	}
	if _, err := compile(c, 0); err != nil {
		return Config{}, err
	}
	return c, nil
}
