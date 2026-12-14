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
