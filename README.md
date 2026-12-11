# mongodb-atlas-proxy

A proxy for MongoDB Atlas that adds tenant (app) level observability for massively multi-tenant applications: hundreds of small apps sharing a few Atlas clusters, one database per app.

> **Built on top of [mongobetween](https://github.com/coinbase/mongobetween).**
> `mongodb-atlas-proxy` is a fork of `mongobetween`, the MongoDB connection pooler written by Coinbase, and keeps its core: the connection pooling, the "I am a shard router" handshake, and the cursor and transaction pinning. It is licensed under the same Apache License 2.0, and the copyright and attribution notices of the original are retained. See [Relationship to mongobetween](#relationship-to-mongobetween) and [License](#license).

## What it does

- **Connection multiplexing.** Many application connections share one small pool per Atlas cluster, so the number of Atlas connections stops growing with the number of apps.
- **Per-app telemetry.** Operation counts, latency (p50, p95, p99, max), errors by code, bytes, connections and documents per write batch, for every app, written to the log, an NDJSON file, Prometheus, a live event stream, or StatsD. The app is identified by the `appName` in the client's connection string.
- **Admin listener** with `/healthz`, `/metrics`, `/status` and `/telemetry/stream`.
- **A handshake that tells clients the truth about the server.** The proxy answers `isMaster` and `hello` itself, reports the wire versions of the real Atlas servers, and replies in the format of the request. Snapshot reads and Stable API clients work.
- **Live switching** of telemetry on or off, and of its level, through the dynamic configuration file, with no restart.
- **Several Atlas clusters behind one process**, one listener per cluster.

Not built yet (see [Status](#status)): reading from secondaries, throttling of noisy apps, sending each app's name on to Atlas, routing several clusters through one port.

## How it works

`mongodb-atlas-proxy` listens for connections from applications and passes their requests to the [MongoDB Go driver](https://github.com/mongodb/mongo-go-driver), which holds the real connections to Atlas. It answers the connection handshake itself with "I'm a shard router (`mongos`)". To the application the proxy looks like an always-available `mongos`: it never sees the replica set members, and failovers are handled inside the proxy by the Go driver.

Requests are not rewritten. The proxy decodes just enough of each message to find the command, the collection, the cursor and the transaction, and forwards the original bytes. Cursors (`getMore`) and transactions are pinned to the server that created them.

## Installation

```
go install github.com/aravindar37/mongodb-atlas-proxy@latest
```

or from a clone:

```
make build        # writes bin/mongodb-atlas-proxy
make docker       # starts three MongoDB servers for the tests, see "Testing"
```

## Usage

```
Usage: mongodb-atlas-proxy [OPTIONS] address1=uri1 [address2=uri2] ...
  -admin string
        Address of the admin HTTP listener: /healthz /metrics /status /telemetry/stream (e.g. 127.0.0.1:9100)
  -admin-token string
        Bearer token required by the admin listener (except /healthz)
  -app-db-pattern string
        Regexp that maps a database name to an app when the client sent no appName (e.g. '^app_(\d+)$')
  -app-db-template string
        Template for the app name built from -app-db-pattern (default "app-$1")
  -dynamic string
        File or URL to query for dynamic configuration
  -enable-sdam-logging
        Enable SDAM(Server Discovery And Monitoring) logging
  -enable-sdam-metrics
        Enable SDAM(Server Discovery And Monitoring) metrics
  -loglevel string
        One of: debug, info, warn, error, dpanic, panic, fatal (default "info")
  -network string
        One of: tcp, tcp4, tcp6, unix or unixpacket (default "tcp4")
  -password string
        MongoDB password
  -ping
        Ping downstream MongoDB before listening
  -pretty
        Pretty print logging
  -statsd string
        Statsd address (default "localhost:8125")
  -statsd-app-tag
        Add an app:<name> tag to the StatsD metrics
  -telemetry
        Collect per-app operation counts and latency (appName from the client handshake)
  -telemetry-level string
        One of: counts, latency, requests (requests also records errors, slow requests and a sample) (default "latency")
  -telemetry-ndjson string
        Write telemetry records as NDJSON to this file ('-' for stdout)
  -telemetry-no-log
        Do not write telemetry records to the log
  -telemetry-sample float
        With level requests: share of the other requests that are recorded (default 0.01)
  -telemetry-slow-ms int
        With level requests: always record requests slower than this many milliseconds (default 100)
  -telemetry-window duration
        How often per-app telemetry records are written (default 10s)
  -unlink
        Unlink existing unix sockets before listening
  -username string
        MongoDB username
```

TCP socket example:
```
mongodb-atlas-proxy ":27016=mongodb+srv://username:password@cluster.mongodb.net/database?maxpoolsize=10&label=cluster0"
```

Unix socket example:
```
mongodb-atlas-proxy -network unix "/tmp/mongo.sock=mongodb+srv://username:password@cluster.mongodb.net/database?maxpoolsize=10&label=cluster0"
```

The `label` query parameter in the connection URI names the cluster in telemetry, StatsD metrics and logs. The URI can use `${ENV_VAR}`, so credentials do not have to appear on the command line.

### Several Atlas clusters

Each `address=uri` pair is its own listener with its own connection pool. To serve 150 apps from one cluster and 150 from another, give each cluster a port and point the apps at the port of their cluster:

```
mongodb-atlas-proxy -telemetry \
  ":27016=${ATLAS_URI_1}" \
  ":27017=${ATLAS_URI_2}"
```

with `label=atlas-1` and `label=atlas-2` in the two URIs. `-username` and `-password` apply to every cluster, so put credentials in each URI when the clusters have different users. With `-ping`, a cluster that cannot be reached at start-up stops the whole process.

### What an application's connection string must look like

The application connects to the proxy as it would to a `mongos`:

```
mongodb://proxy-host:27016/app_0007?appName=app-0007
```

- **Set `appName`.** It is how the proxy tells the apps apart. Drivers send it only if the app sets it. A connection with no `appName` is counted as `_unknown`. The name is claimed by the client and not proven, so treat it as a label and not as security.
- **Do not set `replicaSet=`.** A driver that is told to expect a replica set discards a `mongos`, and no request is ever sent. This matters because Atlas's own connection string contains `replicaSet=`, and `mongodb+srv` URIs add it from DNS.
- **Do not set `loadBalanced=true`.** The handshake fails.
- `directConnection=true`, `retryWrites`, `readPreference=...` and several hosts in the URI work.

## Per-app telemetry

With `-telemetry`, the proxy counts operations and measures latency **per application**. It is off by default; when it is off the cost is one atomic load per request.

**Which app?** The `appName` the client sends in its connection handshake. If a client sends none, `-app-db-pattern` can map the database name to an app (for example `-app-db-pattern '^app_(\d+)$'` turns `app_0042` into `app-0042`). Anything else is counted as `_unknown`.

**What is recorded**, per app, per window (default 10 s; apps with no traffic in a window write nothing):

| Field | Meaning |
|---|---|
| `ops` | request count per command (`find`, `insert`, `update`, `getMore`, `isMaster`, ...); unknown commands are `other` |
| `target` | requests by where they were served: `primary`, `secondary`, `other`, or `local` (an `isMaster` or `hello` the proxy answered itself) |
| `classes` | per class (`read`, `write`, `txn`, `handshake`, `other`): requests, errors, and at level `latency` p50 / p95 / p99 / max / avg of `ms` (request arrives to reply written), `upstream_ms` (time on the pooled connection to MongoDB) and `wait_ms` (server selection and connection checkout) |
| `errors` | failures by MongoDB error code (`-1` is a transport failure) |
| `docs` | documents (insert) or statements (update, delete) carried by successful write batches, by command |
| `bytes_in`, `bytes_out`, `conns`, `inflight_max` | traffic, open client connections, peak requests in flight |

Latency starts when a request's first bytes arrive, so the time a client sits idle between requests is not counted. Percentiles come from a log-bucket histogram (12% steps, about 6% accuracy); `max` is exact.

Levels: `counts` (operation counts and bytes only), `latency` (adds the histograms), `requests` (adds one record per error, per request slower than `-telemetry-slow-ms`, and a `-telemetry-sample` share of the rest, with app, database, collection, command, timings and sizes; never filters or documents).

Example record (NDJSON, one line per app per window; the per-class latency section `classes` is left out here):

```json
{"kind":"window","ts":"2026-12-09T10:00:10Z","window_s":10,"cluster":"atlas-1","app":"app-0007",
 "ops":{"find":120,"insert":14,"update":9,"getMore":3},"target":{"primary":146},
 "docs":{"insert":14,"update":9},"bytes_in":18234,"bytes_out":96320,"conns":4,"inflight_max":3}
```

**Where it goes**
- the log (one JSON line per record, message `telemetry`) unless `-telemetry-no-log`;
- a file with `-telemetry-ndjson path` (created with mode 0600, rotated at 100 MB, one backup `path.1` kept; `-` is stdout);
- the admin listener (`-admin 127.0.0.1:9100`):
  - `/metrics` Prometheus text: `atlasproxy_app_ops_total{cluster,app,cmd,target,result}`, histograms `atlasproxy_app_request_seconds`, `atlasproxy_app_upstream_seconds` and `atlasproxy_app_wait_seconds` (`{cluster,app,class}`), `atlasproxy_app_docs_total{cmd}`, `atlasproxy_app_bytes_total`, `atlasproxy_app_connections`, `atlasproxy_app_inflight`, `atlasproxy_app_errors_total{code}`, `atlasproxy_telemetry_enabled`;
  - `/status` JSON with lifetime totals per app;
  - `/telemetry/stream` server-sent events with every record, for a live view (`curl -N`);
  - `/healthz` returns 503 when any cluster has no known primary;
- `-statsd-app-tag` adds an `app:` tag to the StatsD metrics.

**Switching it live.** The `-dynamic` file can carry a `Telemetry` section that is applied within one poll (10 s) without a restart:

```json
{"Telemetry": {"Enabled": true, "Level": "requests"}}
```

Example:
```
mongodb-atlas-proxy -telemetry -telemetry-ndjson /var/log/mongodb-atlas-proxy/telemetry.ndjson -admin 127.0.0.1:9100 \
  "127.0.0.1:27016=mongodb+srv://user:pass@cluster.mongodb.net/?label=cluster0&maxpoolsize=100"
```

## Dynamic configuration

Passing a file or URL as `-dynamic` allows some configuration to change while the proxy runs (inherited from mongobetween). Example:
```json
{
  "Clusters": {
    ":12345": {
      "DisableWrites": true,
      "RedirectTo": ""
    },
    "/var/tmp/cluster1.sock": {
      "DisableWrites": false,
      "RedirectTo": "/var/tmp/cluster2.sock"
    }
  },
  "Telemetry": {"Enabled": true, "Level": "latency"}
}
```

This disables writes to the proxy served from address `:12345`, and redirects any traffic sent to `/var/tmp/cluster1.sock` to the proxy on `/var/tmp/cluster2.sock`, which is useful for minimal-downtime migrations between clusters.

## StatsD

The proxy reports health metrics to a local StatsD sidecar, using the [Datadog Go library](https://github.com/DataDog/datadog-go), by default at `localhost:8125`. The namespace is `mongodb_atlas_proxy`:

 - `mongodb_atlas_proxy.handle_message` (Timing) - end-to-end time handling a message from the application, from the moment its first bytes arrive (idle time between requests is not included)
 - `mongodb_atlas_proxy.round_trip` (Timing) - round trip time sending a request and receiving a response from MongoDB
 - `mongodb_atlas_proxy.request_size` (Distribution) - request size to MongoDB
 - `mongodb_atlas_proxy.response_size` (Distribution) - response size from MongoDB
 - `mongodb_atlas_proxy.open_connections` (Gauge) - number of open connections between the proxy and the applications
 - `mongodb_atlas_proxy.connection_opened` (Counter) - connection opened with an application
 - `mongodb_atlas_proxy.connection_closed` (Counter) - connection closed with an application
 - `mongodb_atlas_proxy.cursors` (Gauge) - number of open cursors being tracked (for cursor to server mapping)
 - `mongodb_atlas_proxy.transactions` (Gauge) - number of transactions being tracked (for client session to server mapping)
 - `mongodb_atlas_proxy.server_selection` (Timing) - Go driver server selection timing
 - `mongodb_atlas_proxy.checkout_connection` (Timing) - Go driver connection checkout timing
 - `mongodb_atlas_proxy.pool.checked_out_connections` (Gauge) - connections checked out from the Go driver connection pool
 - `mongodb_atlas_proxy.pool.open_connections` (Gauge) - open connections from the Go driver to MongoDB
 - `mongodb_atlas_proxy.pool_event.connection_closed`, `.connection_pool_created`, `.connection_created`, `.connection_check_out_failed`, `.connection_checked_out`, `.connection_checked_in`, `.connection_pool_cleared`, `.connection_pool_closed` (Counters) - Go driver pool events

In a profile at about 2,400 requests per second the StatsD sender took about 4% of the CPU.

## Status

This is an early project. It is used in load tests against Atlas and has not been proven in production by this project. What works and what does not:

| | |
|---|---|
| Connection pooling, cursor and transaction pinning, retryable writes, change streams, GridFS, bulk writes, sessions | Inherited from mongobetween. Checked with a differential test suite (the same operations with and without the proxy, results compared) against MongoDB 5.0, 8.0 and Atlas; that suite is not part of this repository |
| Per-app telemetry and the admin listener | Done |
| `isMaster` / `hello` with real wire versions | Done. The proxy answers them only when they are sent to the `admin` database, which is what drivers do. From another database (for example `db.hello()` in `mongosh`) they are forwarded and the real replica set reply is returned. |
| Reading from secondaries | **Not built.** The proxy sends every request to the primary, even when the client asks for a secondary. |
| Throttling of noisy apps | **Not built.** |
| Sending each app's name to Atlas | **Not built.** Atlas sees the `appName` in the proxy's own connection string, not the apps' names. |
| Routing several clusters through one port by app name | **Not built.** Use one port per cluster. |
| Client authentication and TLS on the listener | **Not built.** The proxy accepts plain connections and holds the Atlas credentials itself. Run it only inside a trusted network. |
| `replicaSet=` and `loadBalanced=true` in client connection strings | Not supported, see above |

**Sizing.** In a local test with 300 client connections (a mix of reads, inserts and updates against a local MongoDB, without TLS), the proxy used about 0.45 of a CPU core and 62 MB of memory at 2,400 requests per second, and 1.1 cores at 9,000 requests per second. Eight concurrent scans of a 300 MB collection with 16 MB batches took the process to 290 MB: memory follows the number of large replies in flight. These are indicative figures from one laptop, not guarantees. A starting point for a deployment is 2 vCPU and 4 GiB per instance, with at least two instances behind a load balancer.

## Testing

```
make test
```

Some tests need three MongoDB servers reachable as `mongo1`, `mongo2` and `mongo3` on port 27017 (set `CI=true` to use those names; without it the tests use `localhost:27017`). CI runs them as service containers (see `.github/workflows/workflow.yaml`); `docker-compose.yml` starts the same three servers for use inside a Docker network.

A few of the upstream tests depend on timing between the test client and the proxy's own start-up. The ones that failed at random with the unmodified upstream code are fixed here (see `NOTICE`). `TestProxyWithDynamicConfig` still fails very rarely (about 1 run in 60, with upstream's code as well) with a 30 second server selection timeout; re-run it if CI reports it.

### MongoDB API compatibility test

[mongo-api-compatibility-test/](mongo-api-compatibility-test/) holds a suite of 157 cases that runs the same MongoDB driver calls directly against a server and through the proxy and compares answers, errors and database state, with its [report](mongo-api-compatibility-test/report/compatibility-report.md) ([HTML version](mongo-api-compatibility-test/report/compatibility-report.html)). It is a separate Go module and is not run by `make test` or CI. Result on Atlas 8.0.40: 156 cases identical, 1 documented difference (reads from secondaries are not routed). The runs were made before the rename; see its README.

## Relationship to mongobetween

`mongodb-atlas-proxy` is a fork of [`coinbase/mongobetween`](https://github.com/coinbase/mongobetween), taken at commit `ea5a87ec253f0c21f2d1a285bde29f21c10e1743` (25 September 2024). The pooling, wire protocol handling, cursor and transaction pinning and the dynamic configuration come from it, and so does the idea of presenting the proxy to applications as a `mongos`. Thanks to Coinbase and the mongobetween authors.

What this project changed or added:

- renamed the project, the Go module (`github.com/aravindar37/mongodb-atlas-proxy`), the binary, the StatsD namespace (`mongodb_atlas_proxy`) and the Prometheus prefix (`atlasproxy_`);
- added per-app telemetry, the admin listener and app identification from `appName`;
- changed the handshake so that `isMaster` and `hello` report the wire versions of the real servers and answer in the format of the request;
- added documents per write batch and live switching of telemetry.

`NOTICE` lists the changes file by file, as the Apache License requires. Each Go file taken from mongobetween that was changed carries a notice saying so.

### Background (from mongobetween)

mongobetween was built at Coinbase to address a connection storm between a high scale Rails app and MongoDB (see their [blog post](https://blog.coinbase.com/scaling-connections-with-ruby-and-mongodb-99204dbf8857)). Multi-threaded Ruby applications run as many processes, each with its own MongoDB connection pool, which leads to a very large number of connections to MongoDB. By Coinbase's account, mongobetween reduced connection counts by an order of magnitude, and reduced `ismaster` traffic because there is one monitor per proxy process instead of one per application process. The same mechanism is what this project uses to keep hundreds of small apps from multiplying Atlas connections.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

This project includes software from mongobetween, Copyright Coinbase, licensed under the Apache License, Version 2.0 (https://github.com/coinbase/mongobetween), and the `lruttl` package, which carries its own notice (Copyright 2013 Google Inc., Copyright 2020 Coinbase). Their notices are kept in the source files and in [NOTICE](NOTICE). Unless you say otherwise, any contribution you submit to this project is licensed under the same terms (Apache License 2.0, section 5).
