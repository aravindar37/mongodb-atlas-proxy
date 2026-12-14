# mongodb-atlas-proxy

A proxy for MongoDB Atlas that adds tenant (app) level observability for massively multi-tenant applications: hundreds of small apps sharing a few Atlas clusters, one database per app. It pools connections, presents itself as a `mongos`, keeps cursors and transactions on the server that opened them, and records operation counts, latency, errors and bytes for every app. It can also throttle apps, keep each app to its own databases, and read its settings and users from a metadata database.

It is a fork of [mongobetween](https://github.com/coinbase/mongobetween) by Coinbase (see [Relationship to mongobetween](docs/user-guide.md#relationship-to-mongobetween) and [NOTICE](NOTICE)).

## Quick start

```
make build                          # writes bin/mongodb-atlas-proxy and bin/metaseed
bin/mongodb-atlas-proxy -network tcp4 -telemetry -admin 127.0.0.1:9100 \
  '127.0.0.1:27016=mongodb+srv://USER:PASSWORD@cluster.example.mongodb.net/'
```

An app then connects to `mongodb://127.0.0.1:27016/`. All options, authentication, TLS, throttling, secondary reads, telemetry and dynamic configuration are in the [user guide](docs/user-guide.md).

## Core features

- **Connection pooling.** Many app connections share one small pool per Atlas cluster, so the number of Atlas connections stays flat as apps are added.
- **App-level request metrics.** For every app: operation counts per command, latency (p50, p95, p99, max), errors by MongoDB error code, bytes, open connections and documents per write batch. Written to the log, an NDJSON file, Prometheus (`/metrics`), a live event stream or StatsD. The app is the `appName` of its connection string, or its login when authentication is on. Levels run from counts only to per-request records of errors and slow requests. See [Per-app telemetry](docs/user-guide.md#per-app-telemetry).
- **Per-app throttling.** A rate limit (token bucket), a cap on operations running at once, optional separate read and write limits. An app over its limit waits briefly or is refused with the same overload error Atlas sends, before it takes a pooled connection. Starts in observe mode, which only counts. See [Throttling](docs/user-guide.md#throttling).
- **Dynamic configuration.** A file or HTTPS URL, polled while the proxy runs, switches telemetry on and off, changes throttle limits, disables writes or redirects traffic to another cluster, and assigns databases to apps, all without a restart. `POST /reload` or `SIGHUP` applies a change at once. See [Dynamic configuration](docs/user-guide.md#dynamic-configuration).
- **Metadata store.** Settings and users can be read from a MongoDB database, so several proxy instances share them. A bad set is refused and the previous one stays in force, and a local cache lets the proxy start while the store is down. See [Settings and users in a metadata store](docs/user-guide.md#settings-and-users-in-a-metadata-store).
- **Authentication, TLS and database isolation.** Logins (SCRAM users file or the metadata store) or client certificates identify the app, with TLS on the listener, limits on clients, and `-enforce-db` to keep an app to its own databases (one or several per app). See [Starting the proxy](docs/user-guide.md#starting-the-proxy-with-and-without-authentication).
- **Presents itself as a `mongos`.** Drivers see an always-available router: failovers are handled inside the proxy, and cursors and transactions stay on the server that opened them. The handshake reports the real server's wire versions.
- **Reads from secondaries.** An app that asks for a secondary, with a read preference in its connection string or query, gets one. See [Reading from secondaries](docs/user-guide.md#reading-from-secondaries).
- **Clear failures.** A fault of the proxy is answered with the error code and retry labels a MongoDB server would send, and the app's connection stays open. See [When the proxy itself fails](docs/user-guide.md#when-the-proxy-itself-fails).
- **Several clusters and several instances.** One listener per Atlas cluster in one process. Run more than one instance by putting all of them in the driver's seed list, not behind a load balancer. See [Several proxy instances](docs/user-guide.md#several-proxy-instances).
- **Admin listener.** `/healthz`, `/metrics`, `/status` and `/telemetry/stream`.

## Repository layout

| Folder | What is in it |
|---|---|
| [`proxy/`](proxy/) | Everything that is part of the proxy: the Go source (`server/` the listener and request path, `mongo/` wire protocol and upstream driver, `auth/`, `config/`, `metadata/`, `telemetry/`, `throttle/`, `lruttl/`, `util/`) and the commands (`cmd/mongodb-atlas-proxy`, `cmd/metaseed`). The unit tests of a package sit next to it, as Go requires. |
| [`tests/`](tests/) | Everything that tests or measures the proxy from the outside: the API compatibility suite (`compat/`), the driver matrix and driver checks, the replica set scripts, and the load and measurement tools (`load/`: `writeload`, `appscale`, `lbcheck`, `featurecost`). |
| [`docs/`](docs/) | The documentation: the [user guide](docs/user-guide.md), [design notes](docs/design-notes.md), [test results](docs/test-results.md) and the [compatibility reports](docs/compatibility/). See the [index](docs/README.md). |

Build and CI files stay at the root because they apply to the whole module: `go.mod`, `Makefile`, `Dockerfile`, `docker-compose.yml`, `.golangci.yml` and `.github/`.

The Prometheus and Grafana dashboard is not part of this repository: it is managed separately and needs only the proxy's `/metrics` endpoint.

## Common tasks

```
make build      # the proxy and metaseed, into bin/
make test       # all unit and integration tests, with -race (needs the servers of docker-compose.yml, see "make docker")
make lint
make docker     # three MongoDB servers for the tests
tests/replicaset/up.sh && tests/replicaset/test.sh ./... -run Replica -count=1   # secondary reads against a three-node replica set
```

## License

Apache License 2.0, see [LICENSE](LICENSE).
