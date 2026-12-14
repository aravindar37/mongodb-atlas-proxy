// This file is derived from mongobetween (https://github.com/coinbase/mongobetween), licensed under the Apache
// License, Version 2.0. It has been modified by the mongodb-atlas-proxy authors; see NOTICE for a summary of the changes.

package config

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/x/mongo/driver/connstring"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/auth"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/metadata"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/mongo"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/server"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/telemetry"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/throttle"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/util"
)

const usernamePlaceholder = "_"
const defaultStatsdAddress = "localhost:8125"

var validNetworks = []string{"tcp", "tcp4", "tcp6", "unix", "unixpacket"}

var newStatsdClientInit = newStatsdClient

type Config struct {
	network    string
	unlink     bool
	ping       bool
	pretty     bool
	clients    []client
	level      zapcore.Level
	dynamic    string
	statsdaddr string
	logger     *zap.Logger
	statsd     *statsd.Client

	tel      telemetryConfig
	recorder *telemetry.Recorder
	mongos   map[string]*mongo.Mongo

	sec *server.Security

	thrCfg throttle.Config
	thr    *throttle.Manager

	honorReads bool

	dynamicPoll, usersPoll time.Duration // how often the dynamic file and the users file are read again

	meta       metadata.Options // the metadata store (URI empty: none)
	metaUsers  bool             // the users come from the metadata store
	metaSource *metadata.Source
	dyn        *server.Dynamic

	lastDatabases []byte // the database assignments in force, as JSON
}

// telemetryConfig holds the per-app telemetry and admin listener flags.
type telemetryConfig struct {
	enabled      bool
	level        telemetry.Level
	window       time.Duration
	ndjson       string
	ndjsonMB     int // size at which the NDJSON file is rotated (0: never)
	ndjsonKeep   int // rotated NDJSON files kept
	logSink      bool
	slowMs       int
	sample       float64
	adminAddr    string
	adminToken   string
	dbPattern    *regexp.Regexp
	dbTemplate   string
	statsdAppTag bool
	maxApps      int
}

type client struct {
	address string
	label   string
	opts    *options.ClientOptions
}

func ParseFlags() *Config {
	config, err := parseFlags()
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		flag.Usage()
		os.Exit(2)
	}
	return config
}

func (c *Config) LogLevel() zapcore.Level {
	return c.level
}

func (c *Config) Pretty() bool {
	return c.pretty
}

func (c *Config) Logger() *zap.Logger {
	return c.logger
}

func (c *Config) Statsd() *statsd.Client {
	return c.statsd
}

func (c *Config) Proxies(log *zap.Logger) (proxies []*server.Proxy, err error) {
	d, err := server.NewDynamicEvery(c.dynamic, log, c.dynamicPoll)
	if err != nil {
		return nil, err
	}
	d.SetHonorReadPreference(c.honorReads)
	c.dyn = d

	mongos := make(map[string]*mongo.Mongo)
	for _, client := range c.clients {
		m, err := mongo.Connect(log, c.statsd, client.opts, c.ping)
		if err != nil {
			return nil, err
		}
		mongos[client.address] = m
	}
	mongoLookup := func(address string) *mongo.Mongo {
		return mongos[address]
	}

	c.mongos = mongos

	rec, err := c.newRecorder(log)
	if err != nil {
		return nil, err
	}
	c.recorder = rec
	var tel *server.Telemetry
	if rec != nil {
		tel = &server.Telemetry{Rec: rec, DBPattern: c.tel.dbPattern, DBTemplate: c.tel.dbTemplate, StatsdAppTag: c.tel.statsdAppTag}
	}

	// The limiter exists when the proxy was started with -throttle; its limits can then change while it runs.
	var thr *throttle.Manager
	if c.thrCfg.Enabled {
		thr = throttle.NewManager()
		if err := thr.SetConfig(c.thrCfg); err != nil {
			return nil, err
		}
		c.thr = thr
		rec.SetStatusExtra("throttle", func() interface{} { return thr.Status() })
		log.Info("Throttling", zap.Bool("enforce", c.thrCfg.Enforce))
	}

	// the dynamic config can switch telemetry on and off, change its level, and change the limits while running
	var lastThrottle []byte
	var applyMu sync.Mutex // the dynamic file is polled by its own goroutine
	apply := func(dc server.DynamicClusters) {
		applyMu.Lock()
		defer applyMu.Unlock()
		if rec != nil && dc.Telemetry != nil {
			if dc.Telemetry.Level != "" {
				if l, err := telemetry.ParseLevel(dc.Telemetry.Level); err == nil {
					rec.SetLevel(l)
				} else {
					log.Warn("Ignoring dynamic telemetry level", zap.Error(err))
				}
			}
			if dc.Telemetry.Enabled != nil && *dc.Telemetry.Enabled != rec.Enabled() {
				rec.SetEnabled(*dc.Telemetry.Enabled)
				log.Info("Telemetry switched by dynamic config", zap.Bool("enabled", *dc.Telemetry.Enabled))
			}
		}
		c.applyDatabases(dc, log)
		if dc.Throttle != nil {
			cur, _ := json.Marshal(dc.Throttle)
			if bytes.Equal(cur, lastThrottle) { // the file is read every few seconds; act only when this part changed
				return
			}
			lastThrottle = cur
			if thr == nil {
				log.Warn("Ignoring the throttle part of the dynamic config: start the proxy with -throttle")
			} else if err := thr.SetConfig(*dc.Throttle); err != nil {
				log.Warn("Ignoring the throttle part of the dynamic config", zap.Error(err))
			} else {
				log.Info("Throttle limits changed by dynamic config", zap.Bool("enabled", dc.Throttle.Enabled), zap.Bool("enforce", dc.Throttle.Enforce))
			}
		}
	}
	d.OnUpdate(apply)
	if cur, ok := d.Config(); ok {
		apply(cur)
	}

	// the metadata store: settings and users, read before any listener starts
	if c.meta.URI != "" {
		src, err := metadata.New(c.meta, log)
		if err != nil {
			return nil, err
		}
		c.metaSource = src
		if err := src.Start(context.Background(), func(s *metadata.Snapshot) error { return c.applySnapshot(d, s) }); err != nil {
			return nil, err
		}
		if rec != nil {
			rec.SetStatusExtra("metadata", func() interface{} { return src.Status() })
		}
		log.Info("Metadata store", zap.String("proxy_id", c.meta.ProxyID), zap.String("database", c.meta.DB), zap.Duration("poll", c.meta.Poll), zap.Bool("users", c.metaUsers))
	}
	if rec != nil {
		rec.SetReload(c.Reload)
	}

	if c.sec != nil {
		if c.sec.Users != nil {
			log.Info("Clients must log in", zap.String("mechanism", auth.Mechanism), zap.Int("users", c.sec.Users.Len()))
			go c.sec.Users.Watch(make(chan struct{}), c.usersPoll, log) // for the life of the process
		}
		if c.sec.EnforceDB && c.sec.Policy.DBPattern == nil {
			log.Warn("-enforce-db without -app-db-pattern: an app can use only the databases listed for its user")
		}
		if c.sec.TLS != nil {
			log.Info("Listeners use TLS", zap.Bool("client_certificates", c.sec.TLS.ClientAuth == tls.RequireAndVerifyClientCert))
		}
		if c.sec.Users == nil && !c.sec.MTLSIdentity {
			log.Warn("No client authentication: any client that can reach a listener can use every database of its cluster")
		}
	}

	for _, client := range c.clients {
		p, err := server.NewProxy(log, c.statsd, client.label, c.network, client.address, c.unlink, mongoLookup, d)
		if err != nil {
			return nil, err
		}
		p.SetTelemetry(tel)
		p.SetThrottle(thr)
		if err := p.SetSecurity(c.sec); err != nil {
			return nil, err
		}
		proxies = append(proxies, p)
	}
	return
}

// applyDatabases gives the policy the database assignments of the dynamic configuration (absent: unchanged). The map is
// replaced on a change only, because replacing it drops what the connections remember about the databases they may use.
func (c *Config) applyDatabases(dc server.DynamicClusters, log *zap.Logger) {
	if dc.Databases == nil || c.sec == nil || c.sec.Policy == nil {
		return
	}
	cur, _ := json.Marshal(dc.Databases)
	if bytes.Equal(cur, c.lastDatabases) {
		return
	}
	c.lastDatabases = cur
	c.sec.Policy.SetDatabaseMap(dc.Databases)
	log.Info("Database assignments changed by dynamic config", zap.Int("databases", len(dc.Databases)))
}

// applySnapshot puts a set read from the metadata store in force, or refuses all of it: it is checked first, and only
// when everything is valid are the users replaced and the settings handed to the dynamic configuration.
func (c *Config) applySnapshot(d *server.Dynamic, s *metadata.Snapshot) error {
	raw, err := json.Marshal(s.Settings)
	if err != nil {
		return err
	}
	var dc server.DynamicClusters
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields() // a misspelled setting is an error, not a setting that silently does nothing
	if err := dec.Decode(&dc); err != nil {
		return fmt.Errorf("settings: %w", err)
	}
	if dc.Throttle != nil {
		if err := throttle.Validate(*dc.Throttle); err != nil {
			return fmt.Errorf("settings: throttle: %w", err)
		}
	}
	if dc.Telemetry != nil && dc.Telemetry.Level != "" {
		if _, err := telemetry.ParseLevel(dc.Telemetry.Level); err != nil {
			return fmt.Errorf("settings: telemetry: %w", err)
		}
	}
	if c.metaUsers {
		if err := c.sec.Users.Replace(s.Users); err != nil {
			return fmt.Errorf("users: %w", err)
		}
	}
	d.Set(dc)
	return nil
}

// Reload reads every configuration source again at once, instead of waiting for the next poll: the dynamic file or URL,
// the users file and the metadata store. It returns what happened to each source and an error if any of them failed;
// a source that fails keeps its previous settings. This is what the admin listener's POST /reload and SIGHUP do.
func (c *Config) Reload(ctx context.Context) (map[string]string, error) {
	out := map[string]string{}
	var failed []string
	record := func(name string, err error, ok string) {
		if err != nil {
			out[name] = "error: " + err.Error()
			failed = append(failed, name)
			return
		}
		out[name] = ok
	}
	if c.dynamic != "" && c.dyn != nil {
		record("dynamic", c.dyn.PollNow(), "reloaded")
	}
	if c.sec != nil && c.sec.Users != nil && c.sec.Users.HasFile() {
		record("users", c.sec.Users.ReloadNow(), fmt.Sprintf("reloaded, %d users", c.sec.Users.Len()))
	}
	if c.metaSource != nil {
		record("metadata", c.metaSource.Reload(ctx), "reloaded")
	}
	if len(out) == 0 {
		out["none"] = "no dynamic file, users file or metadata store is configured"
	}
	if len(failed) > 0 {
		return out, fmt.Errorf("not reloaded: %s", strings.Join(failed, ", "))
	}
	return out, nil
}

// newRecorder builds the telemetry recorder from the flags. It returns nil when neither telemetry nor the admin
// listener was asked for.
func (c *Config) newRecorder(log *zap.Logger) (*telemetry.Recorder, error) {
	t := c.tel
	if !t.enabled && t.adminAddr == "" && !c.thrCfg.Enabled {
		return nil, nil // nothing that needs to name the apps
	}
	rec := telemetry.New(log, telemetry.Options{Enabled: t.enabled, Level: t.level, Window: t.window, SlowMs: t.slowMs, SampleRate: t.sample, MaxApps: t.maxApps})
	if t.logSink {
		rec.AddSink(telemetry.NewLogSink(log))
	}
	if t.ndjson != "" {
		s, err := telemetry.NewNDJSONSink(t.ndjson, t.ndjsonMB, t.ndjsonKeep)
		if err != nil {
			return nil, fmt.Errorf("telemetry ndjson: %w", err)
		}
		rec.AddSink(s)
	}
	return rec, nil
}

// StartTelemetry starts the telemetry flusher and the admin listener (if configured). The returned function stops them.
func (c *Config) StartTelemetry(log *zap.Logger) (stop func(), err error) {
	if c.recorder == nil {
		return func() {}, nil
	}
	c.recorder.Start()
	log.Info("Telemetry", zap.Bool("enabled", c.tel.enabled), zap.String("level", c.tel.level.String()), zap.Duration("window", c.tel.window))

	var srv *http.Server
	if c.tel.adminAddr != "" {
		l, err := net.Listen("tcp", c.tel.adminAddr)
		if err != nil {
			return nil, fmt.Errorf("admin listener: %w", err)
		}
		healthy := func() bool {
			for _, m := range c.mongos {
				if !m.Healthy() {
					return false
				}
			}
			return true
		}
		srv = &http.Server{Handler: c.recorder.AdminHandler(c.tel.adminToken, healthy), ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := srv.Serve(l); err != nil && err != http.ErrServerClosed {
				log.Error("Admin listener", zap.Error(err))
			}
		}()
		log.Info("Admin listener", zap.String("address", c.tel.adminAddr))
	}
	return func() {
		if srv != nil {
			_ = srv.Close()
		}
		c.recorder.Close()
	}, nil
}

func validNetwork(network string) bool {
	for _, n := range validNetworks {
		if n == network {
			return true
		}
	}
	return false
}

func parseFlags() (*Config, error) {
	flag.Usage = func() {
		fmt.Printf("Usage: %s [OPTIONS] address1=uri1 [address2=uri2] ...\n", os.Args[0])
		flag.PrintDefaults()
	}

	var unlink, ping, pretty, enableSdamMetrics, enableSdamLogging bool
	var network, username, password, stats, loglevel, dynamic string
	var telEnabled, telNoLog, statsdAppTag bool
	var telLevel, telNDJSON, adminAddr, adminToken, dbPattern, dbTemplate string
	var telWindow time.Duration
	var sf securityFlags
	var tf throttleFlags
	var maxApps int
	var telSlowMs int
	var telSample float64
	var honorReads bool
	var ndjsonMB, ndjsonKeep int
	var dynamicPoll, usersPoll time.Duration
	var metaURI, metaDB, proxyID, metaCache string
	var metaPoll time.Duration
	flag.StringVar(&network, "network", "tcp4", "One of: tcp, tcp4, tcp6, unix or unixpacket")
	flag.StringVar(&username, "username", "", "MongoDB username")
	flag.StringVar(&password, "password", "", "MongoDB password")
	flag.StringVar(&stats, "statsd", defaultStatsdAddress, "Statsd address, or \"off\" to send no StatsD metrics (the proxy sends about six UDP packets per request otherwise, to nobody if no agent listens)")
	flag.BoolVar(&unlink, "unlink", false, "Unlink existing unix sockets before listening")
	flag.BoolVar(&ping, "ping", false, "Ping downstream MongoDB before listening")
	flag.BoolVar(&pretty, "pretty", false, "Pretty print logging")
	flag.StringVar(&loglevel, "loglevel", "info", "One of: debug, info, warn, error, dpanic, panic, fatal")
	flag.StringVar(&dynamic, "dynamic", "", "File or URL to query for dynamic configuration")
	flag.BoolVar(&enableSdamMetrics, "enable-sdam-metrics", false, "Enable SDAM(Server Discovery And Monitoring) metrics")
	flag.BoolVar(&enableSdamLogging, "enable-sdam-logging", false, "Enable SDAM(Server Discovery And Monitoring) logging")
	flag.BoolVar(&telEnabled, "telemetry", false, "Collect per-app operation counts and latency (appName from the client handshake)")
	flag.StringVar(&telLevel, "telemetry-level", "latency", "One of: counts, latency, requests (requests also records errors, slow requests and a sample)")
	flag.DurationVar(&telWindow, "telemetry-window", 10*time.Second, "How often per-app telemetry records are written")
	flag.StringVar(&telNDJSON, "telemetry-ndjson", "", "Write telemetry records as NDJSON to this file ('-' for stdout)")
	flag.IntVar(&ndjsonMB, "telemetry-ndjson-max-mb", telemetry.DefaultNDJSONMB, "Size in MB at which the NDJSON telemetry file is rotated (0: never rotate)")
	flag.IntVar(&ndjsonKeep, "telemetry-ndjson-keep", telemetry.DefaultNDJSONKeep, "Rotated NDJSON telemetry files to keep besides the current one (0: delete a full file); disk used is at most (keep+1) x max-mb")
	flag.DurationVar(&dynamicPoll, "dynamic-poll-interval", server.DefaultPollInterval, "How often the -dynamic file or URL is read again (1s to 24h)")
	flag.DurationVar(&usersPoll, "auth-users-poll-interval", server.DefaultPollInterval, "How often the -auth-users file is checked for changes (1s to 24h)")
	flag.BoolVar(&telNoLog, "telemetry-no-log", false, "Do not write telemetry records to the log")
	flag.IntVar(&telSlowMs, "telemetry-slow-ms", 100, "With level requests: always record requests slower than this many milliseconds")
	flag.Float64Var(&telSample, "telemetry-sample", 0.01, "With level requests: share of the other requests that are recorded")
	flag.StringVar(&adminAddr, "admin", "", "Address of the admin HTTP listener: /healthz /metrics /status /telemetry/stream, and POST /reload (e.g. 127.0.0.1:9100)")
	flag.StringVar(&adminToken, "admin-token", "", "Bearer token required by the admin listener (except /healthz)")
	flag.StringVar(&dbPattern, "app-db-pattern", "", "Regexp that maps a database name to an app when the client sent no appName (e.g. '^app_(\\d+)$')")
	flag.StringVar(&dbTemplate, "app-db-template", "app-$1", "Template for the app name built from -app-db-pattern")
	flag.BoolVar(&statsdAppTag, "statsd-app-tag", false, "Add an app:<name> tag to the StatsD metrics")
	flag.BoolVar(&honorReads, "honor-read-preference", true, "Send a read that carries a read preference other than primary (from the connection string or the query of the app) to a server that matches it (a secondary). Set to false to send every request to the primary. Per cluster address: \"ReadPreference\" in the dynamic file")
	flag.StringVar(&metaURI, "metadata-uri", "", "MongoDB URI of the metadata store that holds this proxy's settings and the users (use ${NAME} to read it from the environment, so that the password is not on the command line)")
	flag.StringVar(&metaDB, "metadata-db", metadata.DefaultDB, "Database of the metadata store")
	flag.StringVar(&proxyID, "proxy-id", "", "Name of this proxy in the metadata store: its settings document is the one with this _id (required with -metadata-uri)")
	flag.StringVar(&metaCache, "metadata-cache", "", "File where the last good set from the metadata store is kept (mode 0600); a proxy that starts while the store is down starts with it")
	flag.DurationVar(&metaPoll, "metadata-poll-interval", metadata.DefaultPoll, "How often the metadata store is read again (1s to 24h)")
	flag.IntVar(&maxApps, "max-apps", 2000, "Most distinct app names tracked per cluster; further names are counted as _overflow (0: no limit)")
	sf.register()
	tf.register()

	flag.Parse()

	network = expandEnv(network)
	username = expandEnv(username)
	password = expandEnv(password)
	stats = expandEnv(stats)
	loglevel = expandEnv(loglevel)
	dynamic = expandEnv(dynamic)
	metaURI, metaDB, proxyID, metaCache = expandEnv(metaURI), expandEnv(metaDB), expandEnv(proxyID), expandEnv(metaCache)
	telLevel = expandEnv(telLevel)
	telNDJSON = expandEnv(telNDJSON)
	adminAddr = expandEnv(adminAddr)
	adminToken = expandEnv(adminToken)
	dbPattern = expandEnv(dbPattern)
	sf.tlsCert, sf.tlsKey, sf.tlsClientCA = expandEnv(sf.tlsCert), expandEnv(sf.tlsKey), expandEnv(sf.tlsClientCA)
	sf.usersFile, sf.allowCIDR = expandEnv(sf.usersFile), expandEnv(sf.allowCIDR)

	level := zap.InfoLevel
	if loglevel != "" {
		err := level.Set(loglevel)
		if err != nil {
			return nil, fmt.Errorf("invalid loglevel: %s", loglevel)
		}
	}

	if !validNetwork(network) {
		return nil, fmt.Errorf("invalid network: %s", network)
	}

	tel := telemetryConfig{enabled: telEnabled, window: telWindow, ndjson: telNDJSON, ndjsonMB: ndjsonMB, ndjsonKeep: ndjsonKeep, logSink: !telNoLog, slowMs: telSlowMs, sample: telSample,
		adminAddr: adminAddr, adminToken: adminToken, dbTemplate: dbTemplate, statsdAppTag: statsdAppTag, maxApps: maxApps}
	var err error
	if tel.level, err = telemetry.ParseLevel(telLevel); err != nil {
		return nil, err
	}
	if ndjsonMB < 0 || ndjsonMB > telemetry.MaxNDJSONMB {
		return nil, fmt.Errorf("-telemetry-ndjson-max-mb must be 0 to %d", telemetry.MaxNDJSONMB)
	}
	if ndjsonKeep < 0 || ndjsonKeep > telemetry.MaxNDJSONKeep {
		return nil, fmt.Errorf("-telemetry-ndjson-keep must be 0 to %d", telemetry.MaxNDJSONKeep)
	}
	if err = server.ValidatePollInterval("-dynamic-poll-interval", dynamicPoll); err != nil {
		return nil, err
	}
	if err = server.ValidatePollInterval("-auth-users-poll-interval", usersPoll); err != nil {
		return nil, err
	}
	meta := metadata.Options{URI: metaURI, DB: metaDB, ProxyID: proxyID, CachePath: metaCache, Poll: metaPoll}
	if metaURI != "" {
		if dynamic != "" {
			return nil, errors.New("-metadata-uri and -dynamic are alternatives: the settings come from the metadata store or from a file or URL")
		}
		if err = meta.Validate(); err != nil {
			return nil, err
		}
	} else if proxyID != "" || metaCache != "" || sf.usersFromMetadata {
		return nil, errors.New("-proxy-id, -metadata-cache and -auth-metadata-users need -metadata-uri")
	}
	if dbPattern != "" {
		if tel.dbPattern, err = regexp.Compile(dbPattern); err != nil {
			return nil, fmt.Errorf("invalid -app-db-pattern: %v", err)
		}
	}

	sec, err := sf.build(tel.dbPattern, tel.dbTemplate)
	if err != nil {
		return nil, err
	}
	thrCfg, err := tf.config()
	if err != nil {
		return nil, err
	}

	addressMap := make(map[string]string)
	for _, arg := range flag.Args() {
		arg = expandEnv(arg)
		all := strings.FieldsFunc(arg, func(r rune) bool {
			return r == '|' || r == '\n'
		})
		for _, v := range all {
			split := strings.SplitN(v, "=", 2)
			if len(split) != 2 {
				return nil, errors.New("malformed address=uri option")
			}
			if _, ok := addressMap[split[0]]; ok {
				return nil, fmt.Errorf("uri already defined for address: %s", split[0])
			}
			addressMap[split[0]] = split[1]
		}
	}

	if len(addressMap) == 0 {
		return nil, errors.New("missing address=uri(s)")
	}

	loggerClient := newLogger(level, pretty)
	var statsdClient *statsd.Client // nil sends nothing: the client's methods return an error that the proxy ignores
	if s := strings.ToLower(strings.TrimSpace(stats)); s != "off" && s != "none" {
		var serr error
		if statsdClient, serr = newStatsdClientInit(stats); serr != nil {
			return nil, serr
		}
	}

	var clients []client
	for address, uri := range addressMap {
		label, opts, err := clientOptions(uri, username, password)
		if err != nil {
			return nil, err
		}
		initMonitoring(opts, statsdClient, loggerClient, enableSdamMetrics, enableSdamLogging)
		clients = append(clients, client{
			address: address,
			label:   label,
			opts:    opts,
		})
	}

	return &Config{
		network:     network,
		unlink:      unlink,
		ping:        ping,
		pretty:      pretty,
		statsdaddr:  stats,
		clients:     clients,
		level:       level,
		dynamic:     dynamic,
		logger:      loggerClient,
		statsd:      statsdClient,
		tel:         tel,
		sec:         sec,
		thrCfg:      thrCfg,
		honorReads:  honorReads,
		dynamicPoll: dynamicPoll,
		usersPoll:   usersPoll,
		meta:        meta,
		metaUsers:   sf.usersFromMetadata,
	}, nil
}

func expandEnv(config string) string {
	// more restrictive version of os.ExpandEnv that only replaces exact matches of ${ENV}
	return regexp.MustCompile(`\${(\w+)}`).ReplaceAllStringFunc(config, func(s string) string {
		return os.ExpandEnv(s)
	})
}

func clientOptions(uri, username, password string) (string, *options.ClientOptions, error) {
	uri = uriWorkaround(uri, username)

	cs, err := connstring.Parse(uri)
	if err != nil {
		return "", nil, err
	}

	label := ""
	if len(cs.UnknownOptions["label"]) > 0 {
		label = cs.UnknownOptions["label"][0]
	}

	opts := options.Client()
	opts.ApplyURI(uri)

	if username != "" {
		if opts.Auth == nil {
			opts.SetAuth(options.Credential{Username: username})
		} else if opts.Auth.Username == "" || opts.Auth.Username == usernamePlaceholder {
			opts.Auth.Username = username
		}
	}

	if password != "" {
		if opts.Auth == nil {
			opts.SetAuth(options.Credential{Password: password})
		} else if opts.Auth.Password == "" {
			opts.Auth.Password = password
		}
	}

	if err := opts.Validate(); err != nil {
		return "", nil, err
	}

	return label, opts, nil
}

func initMonitoring(opts *options.ClientOptions, statsd *statsd.Client, logger *zap.Logger, enableSdamMetrics bool, enableSdamLogging bool) *options.ClientOptions {
	// set up monitors for Pool and Server(SDAM)
	opts = opts.SetPoolMonitor(poolMonitor(statsd))
	opts = opts.SetServerMonitor(serverMonitoring(logger, statsd, enableSdamMetrics, enableSdamLogging))
	return opts
}

func uriWorkaround(uri, username string) string {
	// Workaround for a feature in the Mongo driver URI parsing where you can't set a URI
	// without setting the username ("error parsing uri: authsource without username is
	// invalid"). This method force-adds a username in the URI, which can be overridden
	// using SetAuth(). This workaround can be removed once the 1.4 driver is released
	// (see https://jira.mongodb.org/browse/GODRIVER-1473).
	if !strings.Contains(uri, "@") && username != "" {
		split := strings.SplitN(uri, "//", 2)
		if len(split) == 2 {
			uri = fmt.Sprintf("%s//%s@%s", split[0], usernamePlaceholder, split[1])
		} else {
			uri = fmt.Sprintf("%s@%s", usernamePlaceholder, split[0])
		}
	}
	return uri
}

func newStatsdClient(statsAddress string) (*statsd.Client, error) {
	return statsd.New(statsAddress, statsd.WithNamespace("mongodb_atlas_proxy"))
}

func newLogger(level zapcore.Level, pretty bool) *zap.Logger {
	var c zap.Config
	if pretty {
		c = zap.NewDevelopmentConfig()
		c.EncoderConfig.EncodeLevel = zapcore.CapitalColorLevelEncoder
	} else {
		c = zap.NewProductionConfig()
	}

	c.EncoderConfig.MessageKey = "message"
	c.Level.SetLevel(level)

	log, err := c.Build(zap.AddStacktrace(zap.FatalLevel))
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Failed to initialize logger: %v\n", err)
		os.Exit(1)
	}

	return log
}

func poolMonitor(sd *statsd.Client) *event.PoolMonitor {
	checkedOut, checkedIn := util.StatsdBackgroundGauge(sd, "pool.checked_out_connections", []string{})
	opened, closed := util.StatsdBackgroundGauge(sd, "pool.open_connections", []string{})

	return &event.PoolMonitor{
		Event: func(e *event.PoolEvent) {
			snake := strings.ToLower(regexp.MustCompile("([a-z0-9])([A-Z])").ReplaceAllString(e.Type, "${1}_${2}"))
			name := fmt.Sprintf("pool_event.%s", snake)
			tags := []string{
				fmt.Sprintf("address:%s", e.Address),
				fmt.Sprintf("reason:%s", e.Reason),
			}
			switch e.Type {
			case event.ConnectionCreated:
				opened(name, tags)
			case event.ConnectionClosed:
				closed(name, tags)
			case event.GetSucceeded:
				checkedOut(name, tags)
			case event.ConnectionReturned:
				checkedIn(name, tags)
			default:
				_ = sd.Incr(name, tags, 1)
			}
		},
	}
}

func serverMonitoring(log *zap.Logger, statsdClient *statsd.Client, enableSdamMetrics bool, enableSdamLogging bool) *event.ServerMonitor {

	return &event.ServerMonitor{
		ServerOpening: func(e *event.ServerOpeningEvent) {
			if enableSdamMetrics {
				_ = statsdClient.Incr("server_opening_event",
					[]string{
						fmt.Sprintf("address:%s", e.Address),
						fmt.Sprintf("topology_id:%s", e.TopologyID.Hex()),
					}, 0)
			}
		},

		ServerClosed: func(e *event.ServerClosedEvent) {
			if enableSdamMetrics {
				_ = statsdClient.Incr("server_closed_event",
					[]string{
						fmt.Sprintf("address:%s", e.Address),
						fmt.Sprintf("topology_id:%s", e.TopologyID.Hex()),
					}, 0)
			}
		},

		ServerDescriptionChanged: func(e *event.ServerDescriptionChangedEvent) {
			if enableSdamMetrics {
				_ = statsdClient.Incr("server_description_changed_event",
					[]string{
						fmt.Sprintf("address:%s", e.Address),
						fmt.Sprintf("topology_id:%s", e.TopologyID.Hex()),
					}, 0)
			}

			if enableSdamLogging {
				var prevDMap map[string]interface{}
				var newDMap map[string]interface{}

				prevDescription, _ := json.Marshal(&e.PreviousDescription)
				_ = json.Unmarshal(prevDescription, &prevDMap)
				newDescription, _ := json.Marshal(e.NewDescription)
				_ = json.Unmarshal(newDescription, &newDMap)

				log.Info("ServerDescriptionChangedEvent detected. ",
					zap.Any("address", e.Address),
					zap.String("topologyId", e.TopologyID.Hex()),
					zap.Any("prevDescription", prevDMap),
					zap.Any("newDescription", newDMap),
				)
			}
		},

		TopologyDescriptionChanged: func(e *event.TopologyDescriptionChangedEvent) {
			if enableSdamMetrics {
				_ = statsdClient.Incr("topology_description_changed_event",
					[]string{
						fmt.Sprintf("topology_id:%s", e.TopologyID.Hex()),
					}, 0)
			}
			if enableSdamLogging {
				var prevDMap map[string]interface{}
				var newDMap map[string]interface{}

				prevDescription, _ := json.Marshal(&e.PreviousDescription)
				_ = json.Unmarshal(prevDescription, &prevDMap)
				newDescription, _ := json.Marshal(e.NewDescription)
				_ = json.Unmarshal(newDescription, &newDMap)

				log.Info("TopologyDescriptionChangedEvent detected. ",
					zap.String("topologyId", e.TopologyID.Hex()),
					zap.Any("prevDescription", prevDMap),
					zap.Any("newDescription", newDMap),
				)
			}
		},

		TopologyOpening: func(e *event.TopologyOpeningEvent) {
			if enableSdamMetrics {
				_ = statsdClient.Incr("topology_opening_event",
					[]string{
						fmt.Sprintf("topology_id:%s", e.TopologyID.Hex()),
					}, 0)
			}
		},

		TopologyClosed: func(e *event.TopologyClosedEvent) {
			if enableSdamMetrics {
				_ = statsdClient.Incr("topology_closed_event",
					[]string{
						fmt.Sprintf("topology_id:%s", e.TopologyID.Hex()),
					}, 0)
			}
		},
	}
}
