# mongodb-atlas-proxy

A proxy for MongoDB Atlas that adds tenant (app) level observability for massively multi-tenant applications: hundreds of small apps sharing a few Atlas clusters, one database per app.

> **Built on top of [mongobetween](https://github.com/coinbase/mongobetween).**
> `mongodb-atlas-proxy` is a fork of `mongobetween`, the MongoDB connection pooler written by Coinbase, and keeps its core: the connection pooling, the "I am a shard router" handshake, and the cursor and transaction pinning. It is licensed under the same Apache License 2.0, and the copyright and attribution notices of the original are retained. See [Relationship to mongobetween](#relationship-to-mongobetween) and [License](#license).

## What it does

- **Connection multiplexing.** Many application connections share one small pool per Atlas cluster, so the number of Atlas connections stops growing with the number of apps.
- **Per-app telemetry.** Operation counts, latency (p50, p95, p99, max), errors by code, bytes, connections and documents per write batch, for every app, written to the log, an NDJSON file, Prometheus, a live event stream, or StatsD. The app is identified by the `appName` in the client's connection string, or, if you turn authentication on, by the login; see [Starting the proxy](#starting-the-proxy-with-and-without-authentication).
- **Admin listener** with `/healthz`, `/metrics`, `/status` and `/telemetry/stream`.
- **A handshake that tells clients the truth about the server.** The proxy answers `isMaster` and `hello` itself, reports the wire versions of the real Atlas servers, and replies in the format of the request. Snapshot reads and Stable API clients work.
- **Live switching** of telemetry on or off, and of its level, through the dynamic configuration file, with no restart.
- **Several Atlas clusters behind one process**, one listener per cluster.

- **Per-app throttling.** A rate limit (token bucket) and a cap on operations running at once, for each app; an app over its limit waits a little or is refused with the same overload error that Atlas sends. It starts in observe mode, which only decides and counts. See [Throttling](#throttling).

- **Reads from secondaries**, when an app asks for them (a read preference other than primary): the read goes to a server that matches it, a cursor stays on the server that opened it. Off until you switch it on. See [Reading from secondaries](#reading-from-secondaries).

Not built yet (see [Status](#status)): sending each app's name on to Atlas, routing several clusters through one port.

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
  -allow-cidr string
    	Comma separated source addresses or CIDR ranges that may connect (empty: any); not applied to unix sockets
  -app-db-pattern string
    	Regexp that maps a database name to an app when the client sent no appName (e.g. '^app_(\d+)$')
  -app-db-template string
    	Template for the app name built from -app-db-pattern (default "app-$1")
  -auth-fail-delay duration
    	Delay before the reply to a failed login (default 250ms)
  -auth-mtls
    	Identify an app by the common name of its client certificate (needs -tls-client-ca)
  -auth-users string
    	Users file: clients must log in with SCRAM-SHA-256 as an app (see the hash-password command)
  -auth-users-poll-interval duration
    	How often the -auth-users file is checked for changes (1s to 24h) (default 10s)
  -dynamic-poll-interval duration
    	How often the -dynamic file or URL is read again (1s to 24h) (default 10s)
  -dynamic string
    	File or URL to query for dynamic configuration
  -enable-sdam-logging
    	Enable SDAM(Server Discovery And Monitoring) logging
  -enable-sdam-metrics
    	Enable SDAM(Server Discovery And Monitoring) metrics
  -enforce-db
    	Let an authenticated app use only its own databases (-app-db-pattern, or the user's databases)
  -idle-timeout duration
    	Close a client connection that sends nothing for this long (0: never; pooled app connections idle for long)
  -loglevel string
    	One of: debug, info, warn, error, dpanic, panic, fatal (default "info")
  -max-apps int
    	Most distinct app names tracked per cluster; further names are counted as _overflow (0: no limit) (default 2000)
  -max-connections int
    	Open client connections allowed per listener (0: no limit) (default 10000)
  -max-connections-per-ip int
    	Open client connections allowed per source address and listener (0: no limit)
  -max-message-bytes int
    	Largest wire message a client may send (MongoDB's own limit is 48000000) (default 48000000)
  -message-timeout duration
    	Time a client has to send the rest of a message once it started (0: no limit) (default 1m0s)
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
  -telemetry-ndjson-keep int
    	Rotated NDJSON telemetry files to keep besides the current one (0: delete a full file); disk used is at most (keep+1) x max-mb (default 1)
  -telemetry-ndjson-max-mb int
    	Size in MB at which the NDJSON telemetry file is rotated (0: never rotate) (default 100)
  -telemetry-no-log
    	Do not write telemetry records to the log
  -telemetry-sample float
    	With level requests: share of the other requests that are recorded (default 0.01)
  -telemetry-slow-ms int
    	With level requests: always record requests slower than this many milliseconds (default 100)
  -telemetry-window duration
    	How often per-app telemetry records are written (default 10s)
  -throttle
    	Turn the per-app limiter on. It decides and counts every request but lets all of them through until -throttle-enforce (or enforce in the dynamic file)
  -throttle-burst int
    	How much of a spike the default limit absorbs (0: twice the rate)
  -throttle-enforce
    	Apply the limits: delay or refuse the requests of an app that is over its limit
  -throttle-max-delay duration
    	Longest wait in mode delay (default 500ms)
  -throttle-max-inflight int
    	Default limit of operations of one app running at once at Atlas (0: none)
  -throttle-mode string
    	What an app over its limit gets: delay (wait up to -throttle-max-delay, then refuse) or reject (refuse at once) (default "delay")
  -throttle-ops-per-sec float
    	Default limit of an app, in commands per second (0: none)
  -throttle-unknown-ops-per-sec float
    	Limit of the requests that name no app (_unknown), in commands per second (-1: the default limit, 0: none) (default -1)
  -tls-cert string
    	PEM certificate chain: makes the listeners speak TLS (with -tls-key)
  -tls-client-ca string
    	PEM file of the CA that signs client certificates: clients must present one
  -tls-key string
    	PEM private key of -tls-cert
  -unlink
    	Unlink existing unix sockets before listening
  -username string
    	MongoDB username
  -write-timeout duration
    	Time allowed to write one reply to a client (0: no limit) (default 1m0s)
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
  ':27016=${ATLAS_URI_1}' \
  ':27017=${ATLAS_URI_2}'
```

with `label=atlas-1` and `label=atlas-2` in the two URIs. `-username` and `-password` apply to every cluster, so put credentials in each URI when the clusters have different users. With `-ping`, a cluster that cannot be reached at start-up stops the whole process.

### What an application's connection string must look like

The application connects to the proxy as it would to a `mongos`:

```
mongodb://proxy-host:27016/app_0007?appName=app-0007
```

- **Set `appName`.** It is the app's (tenant's) name: it is how the proxy tells the apps apart. Drivers send it only if the app sets it. A connection with no `appName` is counted as `_unknown`, and everything that works per app (telemetry today, throttling when it is built) cannot tell such apps apart. The name is claimed by the client and not proven, so treat it as a label and not as security. See [Starting the proxy](#starting-the-proxy-with-and-without-authentication).
- **Do not set `replicaSet=`.** A driver that is told to expect a replica set discards a `mongos`, and no request is ever sent. This matters because Atlas's own connection string contains `replicaSet=`, and `mongodb+srv` URIs add it from DNS.
- **Do not set `loadBalanced=true`.** The handshake fails.
- `directConnection=true`, `retryWrites`, `readPreference=...` and several hosts in the URI work.
- Which drivers and versions work, and which do not: [Driver and server compatibility](#driver-and-server-compatibility).

## Starting the proxy: with and without authentication

The proxy starts in one of three ways. The first, with no authentication option, is the default and the way it has been used so far: it accepts every client that can reach its port.

| | **Without authentication** (default) | **With logins** (SCRAM-SHA-256) | **With client certificates** |
|---|---|---|---|
| Start it with | `mongodb-atlas-proxy -telemetry -admin 127.0.0.1:9100 ':27016=${ATLAS_URI}'` | add `-auth-users users.json` | add `-tls-cert`, `-tls-key`, `-tls-client-ca` and `-auth-mtls` |
| The app connects with | `mongodb://proxy-host:27016/app_0007?appName=app-0007` | `mongodb://app-0007:<password>@proxy-host:27016/app_0007?authMechanism=SCRAM-SHA-256&authSource=admin` | `mongodb://proxy-host:27016/app_0007?tls=true&tlsCAFile=ca.pem&tlsCertificateKeyFile=app-0007.pem` |
| The proxy knows the app from | the `appName` the client sends (a claim), else the database name pattern, else `_unknown` | the user name (proven by the password) | the common name of the certificate (proven by the CA) |
| Can an app act as another app? | **Yes**, by sending its `appName` | No | No |
| `-enforce-db` (own databases only) | Not possible | Yes | Yes |
| Where to bind | Inside a trusted network only: add `-allow-cidr` and a security group rule | same, plus TLS if the network is shared | TLS is required |

Quote the `address=uri` argument with single quotes, as above. The proxy expands `${ATLAS_URI}` itself; with double quotes the shell would put the whole URI, password included, into the process list.

### Without authentication: `appName` is the tenant name

With no authentication the proxy has no other idea of who a client is. **The `appName` in the connection handshake is the tenant name.** Everything that works per app depends on it:

| Feature | Needs to know the app? | If the app sends no `appName` |
|---|---|---|
| Connection multiplexing, cursor and transaction pinning, the `hello` reply | No | Works the same. |
| Limits on clients (`-max-connections`, `-max-message-bytes`, `-allow-cidr` and so on) | No: they apply per listener and per source address | Work the same. |
| **Per-app telemetry** (`/metrics`, `/status`, the NDJSON file, the event stream), switched on with `-telemetry` | **Yes** | All of the app's requests are counted as `_unknown`, together with those of every other app without a name. If `-app-db-pattern` is set and the app uses a database such as `app_0007`, the pattern names the app instead. |
| StatsD `app` tag (`-statsd-app-tag`) | **Yes** | The tag is `app:_unknown` for all of them. |
| **Throttling** (planned, not built yet) | **Yes** | It will use the same name: apps without one would share one limit and could not be given their own. |
| `-enforce-db` | Needs authentication | `appName` is not enough: it is a claim anyone can make. |

How the name is found: it is read from the `client.application.name` of the first handshake of each connection and kept for the life of that connection (a later handshake with another name changes it). If there is none, the proxy maps the database name with `-app-db-pattern` and `-app-db-template` (for example `^app_([0-9]+)$` and `app-$1`), but only while the connection has no name yet. A connection's first requests (the handshake, which names no app database) are therefore counted as `_unknown`, a handful per connection. If the pattern does not match either, the connection stays `_unknown`.

To get per-app visibility without authentication:

1. **Set `appName` in every app's connection string** (`?appName=app-0007`, or the driver's option). Drivers send it only if the app sets it.
2. **Start the proxy with `-telemetry`** (and `-admin 127.0.0.1:9100` to read the numbers). Add `-app-db-pattern` as a fallback for apps you cannot change.
3. **Look for `_unknown` in `/status`.** Requests counted there come from apps that sent no name.

The name is a label, not proof: an app can send another app's name, and its requests are then counted for that app. This matters for throttling later, where one app could use up another app's allowance. Where that is not acceptable, use logins or client certificates.

### With authentication

Start the proxy with `-auth-users users.json` (logins) or with the TLS and client certificate options (certificates). The app name then comes from the login or the certificate, the `appName` the client sends is ignored, and requests before the login are counted as `_unknown`. The settings, the users file and the `hash-password` command are described in [Securing the listener](#securing-the-listener). Examples:

```
# logins: the users file holds one entry per app
mongodb-atlas-proxy -telemetry -admin 127.0.0.1:9100 -auth-users users.json \
  -enforce-db -app-db-pattern '^app_([0-9]+)$' -app-db-template 'app-$1' ':27016=${ATLAS_URI}'

# client certificates: the common name of the certificate is the app name
mongodb-atlas-proxy -telemetry -admin 127.0.0.1:9100 \
  -tls-cert server.pem -tls-key server-key.pem -tls-client-ca clients-ca.pem -auth-mtls ':27016=${ATLAS_URI}'
```

## Securing the listener

By default the proxy accepts any client that can reach its port, and that client can use every database that the proxy's Atlas user can (see [Starting the proxy](#starting-the-proxy-with-and-without-authentication) for the ways to start it). Two groups of settings change that. The first group (limits) is on by default with generous values; the second (identity) is off until you configure it.

### Limits on clients

| Flag | Default | What it does |
|---|---|---|
| `-max-message-bytes` | 48,000,000 | Closes a connection whose message announces a length outside 16 bytes to this limit. The check is made before any buffer is allocated, so a header that claims 2 GB costs nothing. 48,000,000 is the `maxMessageSizeBytes` the proxy already reports to clients. |
| `-max-connections` | 10,000 | Open client connections per listener; more are closed at once. |
| `-max-connections-per-ip` | 0 (no limit) | The same per source address. Leave it off when all apps connect from one host (a NAT, a load balancer or one machine). |
| `-allow-cidr` | empty (any) | Source addresses or ranges that may connect, for example `192.0.2.10,198.51.100.0/24`. Not applied to unix sockets. |
| `-message-timeout` | 1m | Time a client has to send the rest of a message once it started. Applied to messages above 4 KiB, where a stalled client could hold a noticeable buffer. |
| `-idle-timeout` | 0 (never) | Closes a connection that sends nothing for this long. Leave it off or set it well above how long your apps keep idle pooled connections (a driver whose idle connection is closed by the proxy sees a network error on its next request and re-opens its pool). |
| `-write-timeout` | 1m | Time allowed to write one reply (above 4 KiB) to a client that does not read it. |
| `-max-apps` | 2000 | Most distinct app names tracked per cluster. A client that invents names no longer makes memory and metrics grow without limit: the extra names are counted as `_overflow`. App names are cut to 128 bytes. |

Every refusal is counted in `atlasproxy_rejected_total{reason}` on `/metrics` and under `rejected` on `/status` (reasons: `not_allowed`, `max_connections`, `max_conns_per_ip`, `message_size`, `message_timeout`, `idle_timeout`, `tls_handshake`, `auth_failed`, `unauthorized`, `db_denied`, `max_apps`). Warnings about refusals and panics are logged at most a few times per interval.

### TLS

```
mongodb-atlas-proxy -tls-cert server.pem -tls-key server-key.pem ':27016=${ATLAS_URI}'
```

All listeners then speak TLS (1.2 or later). Clients connect with `tls=true` and trust the certificate's CA (`tlsCAFile`). The certificate is read at start-up; restart the proxy to change it. This is the TLS between the apps and the proxy; the connection from the proxy to Atlas is TLS already.

### Who is who: authenticated identity

Without these settings the identity of an app is its `appName`, which any client can claim. With them the proxy decides who a connection is, and nothing the client says changes it. Choose one (or both):

**Login with a user name and password (SCRAM-SHA-256).** Each app is a user named like the app, for example `app-0007`. Passwords are never stored: the users file holds the salted keys SCRAM needs (the same data MongoDB keeps).

```
# create or replace an app's entry; the password is read from standard input, not from the command line
read -rs PASSWORD; printf '%s' "$PASSWORD" | mongodb-atlas-proxy hash-password -user app-0007 -file users.json
# add -databases a,b to give the app databases beyond the ones its name implies (see below)

mongodb-atlas-proxy -auth-users users.json ':27016=${ATLAS_URI}'
```

The app connects with `mongodb://app-0007:<password>@proxy-host:27016/app_0007?authMechanism=SCRAM-SHA-256&authSource=admin&appName=app-0007`. The users file is checked every 10 seconds (`-auth-users-poll-interval`, 1 s to 24 h) and re-read when it changes, so adding an app needs no restart (a file that no longer parses is reported and the previous users stay in force). It is created with mode 0600; keep it that way. Only SCRAM-SHA-256 is offered (the `hello` reply lists it in `saslSupportedMechs`); a driver told to use SCRAM-SHA-1 or another mechanism is refused. An unknown user and a wrong password get the same answer, and a failed login is held for `-auth-fail-delay` (250 ms) and closes the connection after 5 failures.

**Client certificates (mutual TLS).** The common name of the certificate is the app name:

```
mongodb-atlas-proxy -tls-cert server.pem -tls-key server-key.pem -tls-client-ca clients-ca.pem -auth-mtls ':27016=${ATLAS_URI}'
```

A client without a certificate signed by that CA cannot complete the TLS handshake. Apps need no password; certificate issue and rotation are yours to manage.

Until a connection has an identity it is counted as `_unknown` in telemetry, and it may send only the handshake (`hello`, `isMaster`) and `ping`; any other command gets error 13 (`Unauthorized`). After login the `appName` is ignored, and telemetry and logs use the identity.

### Keeping an app to its own databases (`-enforce-db`)

An authenticated app can by default still use every database. With `-enforce-db` it can use only:

* the databases it owns: those assigned to it in the `databases` map of the [dynamic configuration or the metadata store](#dynamic-configuration), those listed for its user (`hash-password -databases`), and those that `-app-db-pattern` maps to its name (`-app-db-pattern '^app_([0-9]+)$' -app-db-template 'app-$1'` makes `app_0007` belong to `app-0007`). An entry in the `databases` map settles the question for its database: only the named app owns it, whatever the pattern says;
* on the `admin` database, only what drivers need: `hello`, `isMaster`, `ping`, `endSessions`, `commitTransaction`, `abortTransaction`, `buildInfo` and the login commands.

Always refused, on every database: `listDatabases` and the user and role commands (`createUser`, `usersInfo`, `grantRolesToUser` and so on). An `aggregate` is refused when a `$out`, `$merge`, `$lookup`, `$graphLookup` or `$unionWith` stage, also inside `$lookup`, `$unionWith` or `$facet` sub-pipelines, names a database that the app does not own; so is a `mapReduce` that writes to one. `admin`, `local` and `config` are never owned. A stage that the proxy does not know (added by a newer server) is refused when its argument has a `db` field naming a database the app does not own; the stages that work on the documents of the pipeline (`$match`, `$group`, `$project` and the like) are not looked at, because a field called `db` is data there. A refused request gets error 13 and is counted under `db_denied`.

**An app with several databases.** Give the app its databases in the `databases` map (`{"app_0007_reports": "app-0007", "shared_ref": "app-0007"}`), or in its user's entry. An app that logs in with a client certificate has no user entry, so the map is the way to give it more than the one database of the pattern. The app can then use them all, also in one aggregation (`$lookup`, `$merge`, `$unionWith` and so on between its own databases). Changing the map takes effect at once for connections that are already open. `listDatabases` is refused for every app: an app that needs its databases knows their names, and the proxy forwards the original bytes of a request and does not filter replies.

`-enforce-db` needs `-auth-users` or `-auth-mtls`. Without `-app-db-pattern`, an app can use only the databases listed for its user.

### What this does not do

* It is not a replacement for network controls. Keep the port inside a trusted network and restrict the security group; `-allow-cidr` is a second check, not the first.
* The proxy still connects to Atlas with one user. Authentication tells apps apart at the proxy; Atlas does not see the app.
* Passwords and certificates are not rotated for you, and the TLS certificate and the client CA are read at start-up.
* A request that asks for no reply (an unacknowledged write) that is refused cannot be answered, so the connection is closed.
* Speculative authentication in the first `hello` is not used; drivers fall back to the normal login, which costs one extra round trip per new connection.
* Cost: the checks add about half a microsecond to a request, and a TLS handshake about a quarter of a millisecond of CPU on the proxy per new connection, measured on a laptop. A longer measurement on the proxy host has not been made.

## Throttling

One app that sends too much, or that runs slow queries, can use the whole pool of connections to Atlas and slow every other app down. The limiter gives each app a share. It works in the proxy, **before a pooled connection is taken**, so a refused request never reaches Atlas.

### What it limits

| Limit | Meaning |
|---|---|
| `ops_per_sec`, `burst` | A token bucket: the steady rate and how big a spike it absorbs (default twice the rate). |
| `reads_per_sec`, `writes_per_sec` | Optional separate buckets for reads and for writes. |
| `max_inflight` | Operations of the app running at Atlas at the same time. A slow app (a scan of a big unindexed collection) is held to its share of the pool, whatever its rate. |
| `mode` | `delay` (default): wait for a token for up to `max_delay` (500 ms), then refuse. `reject`: refuse at once. |
| `cost` | `ops` (default): one command is one. `items`: an insert counts its documents, an update or delete its statements. A batch above the burst takes a whole burst, so it is not refused for ever. |

**Never limited:** the handshake (`hello`, `isMaster`, `ping`), `endSessions`, `killCursors`, `commitTransaction`, `abortTransaction`, and the statements of a transaction that has started (its first statement is counted, the rest are not, so a transaction is not left half open). `getMore` is counted but not limited, since it continues a query that was admitted (`throttle_getmore: true` limits it too). A write that asks for no reply (`w: 0`) cannot be answered with an error, so it is only delayed, and let through after `max_delay` (counted as `overrun`).

### Start in observe mode

```
mongodb-atlas-proxy -throttle -telemetry -admin 127.0.0.1:9100 -throttle-ops-per-sec 50 -throttle-max-inflight 20 ':27016=${ATLAS_URI}'
```

`-throttle` turns the limiter on. Until `-throttle-enforce`, it **only decides and counts**: every request goes through, and `atlasproxy_app_throttle_total{outcome="would_reject"}` (or `would_delay`) shows what enforcing would have done. Read the counters per app, set the limits above what each app really needs (a start is about three times its normal rate), then enforce.

| Flag | Default | |
|---|---|---|
| `-throttle` | off | Turns the limiter on. Limits can then be changed live (below). |
| `-throttle-enforce` | off | Apply the limits. |
| `-throttle-ops-per-sec`, `-throttle-burst` | 0 (no limit), twice the rate | Default limit of an app. |
| `-throttle-mode`, `-throttle-max-delay` | `delay`, 500ms | What an app over its limit gets. |
| `-throttle-max-inflight` | 0 (none) | Default cap of operations running at once. |
| `-throttle-unknown-ops-per-sec` | -1 (as the default) | Limit of the requests that name no app (`_unknown`). It is usually right to make this one stricter. |

The limiter names the apps the way telemetry does ([Starting the proxy](#starting-the-proxy-with-and-without-authentication)): by the login if logins are required, otherwise by the `appName` the client sends, which is only a claim. **Without logins an app can use another app's name**, and spend its allowance. Use logins or client certificates where that matters.

### Limits per app, and changing them while it runs

The flags give the default. Per-app limits come from the `throttle` part of the dynamic file (`-dynamic`), which the proxy re-reads every 10 seconds (`-dynamic-poll-interval`); a change replaces the whole throttling setup and takes effect with no restart, keeping the tokens that apps have earned. A configuration that does not parse or check is refused, with a warning in the log, and the previous one stays.

```json
{
  "throttle": {
    "enabled": true,
    "enforce": false,
    "default": {"ops_per_sec": 50, "burst": 100, "mode": "delay", "max_delay": "500ms", "max_inflight": 20, "cost": "ops"},
    "rules": [{"match": "app-01[0-9][0-9]", "ops_per_sec": 25}],
    "apps": {"app-0007": {"ops_per_sec": 200, "burst": 400}, "app-0133": {"enabled": false}},
    "_unknown": {"ops_per_sec": 5, "mode": "reject"}
  }
}
```

Limits add up in this order: `default`, then each matching entry of `rules` (the pattern must match the whole app name), then `_unknown` for `_unknown` and `_overflow`, then the app's own entry in `apps`. A field that is not set keeps what the step before set; a number set to 0, or `"enabled": false`, switches that limit off.

### What an app gets when it is refused

The code, the code name and the message are the ones that Atlas returns when it sheds load, so that an app handles both in one place: `ok: 0`, code 463 `IngressOperationRateLimitExceeded`, and a message that ends with the app and the limit: `Request rejected: ingress operation rate limit exceeded (mongodb-atlas-proxy: app app-0007 over 50 ops/s)`. The connection stays open. All of it can be changed in `reject` (`code`, `code_name`, `labels`, `message`).

**A refusal is not retried: it carries one label, `SystemOverloadedError`.** Atlas sends `RetryableError` and `NoWritesPerformed` as well, and the driver's reaction to the labels is what decides whether an app sees a failure at once or a delay that hides it. Measured with a refused `insert`, `find`, `update`, `aggregate` and `count` for each driver (`tools/driver-check`, which anyone can rerun against their own driver versions), counting how many times the proxy saw the request:

| Driver | Atlas's labels (`SystemOverloadedError` + `RetryableError`) | The default here (`SystemOverloadedError`) |
|---|---|---|
| pymongo 4.9.2 | 1 try, error | 1 try, error |
| pymongo 4.20.3 | **3 tries**, error after about 0.5 s | 1 try, error |
| Node.js driver 6.8.0 | 1 try, error | 1 try, error |
| Node.js driver 7.10.0 | **3 tries**, error after about 0.5 s | 1 try, error |
| mongosh 2.9.2 | **3 tries**, error | 1 try, error |
| Go driver 1.14 (the simulator) | 1 try, error | 1 try, error |

The newer drivers retry an overload error by themselves when it has both labels, so each refused request is tried again twice, and every retry is a new request for the limiter. For an app that is over its limit a retry only adds load, and the app does not see the failure until the retries are used up. With `SystemOverloadedError` alone, every driver above raises the error to the app at the first refusal, for writes as well, and the proxy counts one refusal for each failed request.

`NoWritesPerformed` is not sent either: the Go driver 1.14 turns an error that has it into *no error*. With the proxy in front of MongoDB 8.0, 10 inserts over a limit came back as 10 successes while only 2 were stored, and refused `find`s failed with "database response does not contain a cursor". If you add a label to `reject.labels` (for example `RetryableError`, to let apps back off and retry), try every driver your apps use first, writes included.

### What you can see

* `atlasproxy_app_throttle_total{app, outcome}` with the outcomes `delayed`, `rejected`, `would_delay`, `would_reject`, `overrun` and `exempt`, and `atlasproxy_app_throttle_delay_seconds_total{app}`: the time that apps were held back. The same under `throttle` for each app in `/status`, with the state of the limiter (`/status` → `throttle`), and in the telemetry windows (`throttle`, `throttle_delay_ms`).
* A refusal is also counted as an error with code 463 in the app's telemetry. A code 463 that came from Atlas is counted the same way: `throttle.rejected` tells the two apart.

### What it does not do

* The limits are per proxy process. With several proxies, each applies its own limit, so give each its share (the limit divided by the number of proxies); when one proxy dies the others get its traffic under the same limits.
* It limits requests, not the cost of one: a single slow query counts as one operation. `max_inflight` is what holds slow queries back.
* The cost of a decision is about 0.1 µs of CPU and no allocation (measured on a laptop).

## When the proxy itself fails

A failure of the proxy (as opposed to an error that Atlas answered) is answered with an ordinary error reply, in the form of the request, and **the connection of the app stays open**. Before, the proxy closed the connection, which a driver sees as a network error: it clears its pool, marks the proxy unknown and fails everything that was on that connection. Only broken framing (a message that cannot be decoded, or a length outside the limits) and a request that has no reply form (an unacknowledged write, the legacy OP_INSERT and the like) still end the connection.

The codes are those a MongoDB server or mongos sends in the same situation, because apps do not know codes of ours:

| Failure | Code | Name | Labels | A driver |
|---|---|---|---|---|
| Writes are disabled for the address (`DisableWrites` in the dynamic file) | 13 | `Unauthorized` | none | raises it; reads still work |
| No cluster is configured for the address (`RedirectTo` names an address that has none) | 1 | `InternalError` | none | raises it |
| The proxy is shutting down | 91 | `ShutdownInProgress` | `RetryableWriteError` | retries once |
| No server of the cluster can be selected (no primary during a failover, cluster unreachable) | 6 | `HostUnreachable` | `RetryableWriteError` | retries once |
| No connection to the chosen server can be checked out (the connection could not be made) | 6 | `HostUnreachable` | `RetryableWriteError` | retries once |
| The request waited for a pooled connection for the whole server selection timeout (the pool is full) | 50 | `MaxTimeMSExpired` | none | raises it; a retry would only queue again |
| The connection to Atlas broke while the request was on it | 9001 | `SocketException` | `RetryableWriteError` | retries once (a retried write is safe with `retryWrites`) |
| Anything else that is a fault of the proxy | 1 | `InternalError` | none | raises it |

Inside a transaction a retryable failure carries `TransientTransactionError` instead (the app retries the transaction), and a `commitTransaction` that may have reached Atlas carries `UnknownTransactionCommitResult`. No failure carries `SystemOverloadedError`: that is the label of a throttling refusal ([Throttling](#throttling)), and it is kept for that. The messages are fixed and generic; the cause (host names, addresses) goes to the log and not to the app.

**The timeout.** Choosing a server and then waiting for a pooled connection share one deadline, `serverSelectionTimeoutMS` of the Atlas URI, which is **30 seconds** when the URI does not set it (the default of every MongoDB driver; the proxy sets it explicitly). Before, only the choice of a server was bounded and a request could wait for a connection without limit. When the pool is saturated, set a shorter one in the URI (for example `serverSelectionTimeoutMS=5000`, the limit an app's own driver or HTTP layer usually has) so that requests that nobody waits for any more stop queueing. The pool size is `maxPoolSize` of the same URI (default 100). **Set `maxPoolSize=200` for a proxy that carries many apps**: at 800 requests per second a pool of 100 queued requests (median latency 118 to 280 ms, mostly the wait for a connection), and 200 removed the queue (median 15 ms) at no visible cost to Atlas or the proxy; each proxy instance then opens up to 200 connections per server it uses, so check the connection limit of the Atlas tier against instances times 200 times the servers read from.

A read with a read preference that no server matches, and an invalid read preference, are answered the same way (`FailedToSatisfyReadPreference`, `BadValue`; see [Reading from secondaries](#reading-from-secondaries)). In the per-app telemetry these requests are counted as errors with their code, and the target `local` for the first two rows.

## Reading from secondaries

The proxy sends a read to a server that matches the read preference of the app, so the other members of the replica set (two of the three in Atlas) take part of the read load. This is **on by default**: an app that asks for the primary, or for nothing, is served by the primary exactly as before, and only an app that asks for a secondary in its connection string or in a query is affected. To send every request to the primary whatever the apps ask, start the proxy with `-honor-read-preference=false`, or set `"ReadPreference": "primary"` for one cluster in the dynamic file.

```
mongodb-atlas-proxy -honor-read-preference=false 0.0.0.0:27016="mongodb+srv://user:pass@cluster0.example.mongodb.net/?label=cluster-1" ...   # the off switch
```

An app asks for a secondary the way it does without the proxy, with `readPreference=secondary` (or `secondaryPreferred`, `primaryPreferred`, `nearest`) in its connection string or on a collection, and optionally tags and `maxStalenessSeconds`. The proxy presents itself as a `mongos`, so the driver adds `$readPreference` to the commands that are not meant for the primary, and the proxy reads it. Nothing in the app changes, and the message is forwarded as it came.

| Request | Where it goes |
|---|---|
| `find`, `aggregate`, `count`, `distinct`, `listCollections`, `listIndexes`, `listDatabases`, `dbStats`, `collStats`, `explain` of one of the first four, with a read preference other than primary | A server that matches the preference (the driver's own selection by mode, tag sets and staleness; servers within `localThresholdMS` of the fastest are equal, default 15 ms, set it in the Atlas connection string) |
| A `getMore` | The server that opened the cursor. The cursor is remembered by its id, its database and its collection, so two apps that use the same collection name never share one. |
| Everything in a transaction, and the commands that start or end one | The primary (the transaction is pinned to the server of its first statement) |
| Inserts, updates, deletes, `findAndModify`, index and collection commands, and any command that is not a plain read | The primary, whatever the app sent |
| `aggregate` that ends in `$out` or `$merge` | The primary |
| A read with `readConcern: linearizable` | The primary |
| A read with `primary` or no read preference | The primary |

What an app sees when something is wrong: an invalid read preference (unknown mode, `maxStalenessSeconds` below 90, malformed tags) is answered with `BadValue`; a preference that no server matches (for example a tag nobody has) is answered with `FailedToSatisfyReadPreference` after the server selection timeout. In both cases the connection stays open. A client can make the proxy keep at most 512 distinct tag or staleness combinations.

**What to know about it**

* **A secondary can be behind.** Reads from it can be stale, and an app that writes and reads right after may not see its own write unless it uses a causally consistent session. The proxy does not check replication lag itself; apps that care can set `maxStalenessSeconds` (90 or more), which the server selection honors.
* **Few apps ask for secondaries.** Apps that send no read preference never will; for them this changes nothing. Overriding an app's preference from the proxy (read routing by policy) is not planned: the proxy always honours the app's own read preference, and an app that sends none reads from the primary.
* **More Atlas connections.** The proxy keeps a pool to every member it reads from, so connections to Atlas grow, up to the pool size per member (100 by default; `maxPoolSize` in the Atlas URI) and the cost of an idle pool is a few connections per server. Check the Atlas connection limit of your tier.
* **Failover stays inside the proxy.** With `primaryPreferred` or `secondaryPreferred` an app keeps reading when the primary is down; writes wait for the new primary, and the retryable write of the driver is absorbed (tested: 2,000 writes through a step-down, none failed).
* **It is visible.** The telemetry of each app counts requests by target (`primary`, `secondary`) in `/status` and in the telemetry windows, and the StatsD metrics have an `address` tag.

To take it back for one cluster, set `"ReadPreference": "primary"` for it in the dynamic file (read every 10 seconds); that wins over the flag. `"ReadPreference": "honor"` does the opposite, for a cluster when the flag is false. Watch the `target` counts and the secondaries' load in Atlas when the first apps start to use it.

Tested against a three-node replica set (`tools/replicaset`): a `secondary` read ran only on secondaries (none on the primary), tags chose the tagged node, a cursor opened on a secondary finished there with `batchSize=1`, `primaryPreferred` was served by a secondary while there was no primary, and a step-down during 2,000 writes failed none of them.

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

**Counting: `operations` and `requests`.** `operations` is what the app sent: every request except the class `handshake`. `handshake` is the traffic a driver generates by itself, not on behalf of the app: the monitoring heartbeats (`isMaster`/`hello`, every 10 seconds and connection for most drivers, answered by the proxy itself), logins, `ping` and the clean-up of sessions (`endSessions`). `requests` in `/status` is both added. Compare **`operations`** (or the sum of the `read`, `write`, `txn` and `other` classes, or `atlasproxy_app_operations_total`) with the count of the app itself. Measured against the simulator, which counts one request per API call: the proxy's `requests` was 1.6% to 5% higher, and all of it was driver traffic (the more connections an app opens, and the longer they live, the more heartbeats); `operations` matches command by command (`find`, `insert`, `update`, `aggregate`, `delete`, `findAndModify` exact). What stays different is a matter of definition: an app request that takes several commands (a transaction is its statements plus `commitTransaction`, a `deleteMany` implemented as a find and a delete, a cursor that needs `getMore`) is one request to the app and several operations to the proxy, and anything the app does outside its own count (the simulator's one start-up check per app) is counted by the proxy.

Example record (NDJSON, one line per app per window; the per-class latency section `classes` is left out here):

```json
{"kind":"window","ts":"2026-12-09T10:00:10Z","window_s":10,"cluster":"atlas-1","app":"app-0007","operations":146,
 "ops":{"find":120,"insert":14,"update":9,"getMore":3},"target":{"primary":146},
 "docs":{"insert":14,"update":9},"bytes_in":18234,"bytes_out":96320,"conns":4,"inflight_max":3}
```

**Where it goes**
- the log (one JSON line per record, message `telemetry`) unless `-telemetry-no-log`;
- a file with `-telemetry-ndjson path` (created with mode 0600; `-` is stdout). It is rotated when it reaches `-telemetry-ndjson-max-mb` (default 100; 0: never) and `-telemetry-ndjson-keep` (default 1) older files are kept as `path.1` (newest) to `path.N`; the disk used is at most (keep + 1) x max-mb, so a long test campaign needs a larger size or more files, or the oldest data is lost;
- the admin listener (`-admin 127.0.0.1:9100`):
  - `/metrics` Prometheus text: `atlasproxy_app_ops_total{cluster,app,cmd,target,result}`, histograms `atlasproxy_app_request_seconds`, `atlasproxy_app_upstream_seconds` and `atlasproxy_app_wait_seconds` (`{cluster,app,class}`), `atlasproxy_app_docs_total{cmd}`, `atlasproxy_app_bytes_total`, `atlasproxy_app_connections`, `atlasproxy_app_inflight`, `atlasproxy_app_errors_total{code}`, `atlasproxy_telemetry_enabled`;
  - `/status` JSON with lifetime totals per app;
  - `/telemetry/stream` server-sent events with every record, for a live view (`curl -N`);
  - `/healthz` returns 503 when any cluster has no known primary;
- `-statsd-app-tag` adds an `app:` tag to the StatsD metrics.

**Switching it live.** The `-dynamic` file can carry a `Telemetry` section that is applied within one poll (`-dynamic-poll-interval`, 10 s by default) without a restart:

```json
{"Telemetry": {"Enabled": true, "Level": "requests"}}
```

Example:
```
mongodb-atlas-proxy -telemetry -telemetry-ndjson /var/log/mongodb-atlas-proxy/telemetry.ndjson -admin 127.0.0.1:9100 \
  "127.0.0.1:27016=mongodb+srv://user:pass@cluster.mongodb.net/?label=cluster0&maxPoolSize=200"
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

This disables writes to the proxy served from address `:12345`, and redirects any traffic sent to `/var/tmp/cluster1.sock` to the proxy on `/var/tmp/cluster2.sock`, which is useful for minimal-downtime migrations between clusters. A cluster can also carry `"ReadPreference": "honor"` or `"primary"`, which overrides `-honor-read-preference` for it (see [Reading from secondaries](#reading-from-secondaries)).

The source of `-dynamic` is a file (a path or `file://`) or an `http://` or `https://` URL, read at most 8 MiB, every `-dynamic-poll-interval` (default 10 seconds; 1 second to 24 hours). Other sources that earlier versions accepted through go-getter (S3, GCS, git, archives) are refused; copy the file to the host or serve it over HTTPS. A password in the URL is sent as basic authentication and is not logged.

The file can also carry `"throttle"` (see [Throttling](#throttling)) and `"databases"`, a map from database name to app name for [`-enforce-db`](#keeping-an-app-to-its-own-databases--enforce-db). A part that is absent keeps what is in force; `"databases": {}` removes the assignments.

### Reading the configuration again at once

The dynamic file, the users file and the metadata store are read on a timer. To read them now, send `SIGHUP` to the process or `POST /reload` to the admin listener (with the bearer token):

```
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" http://10.0.19.11:9100/reload
{"reloaded":{"dynamic":"reloaded","metadata":"reloaded","users":"reloaded, 500 users"}}
```

Each source answers for itself. A source that fails (a file that does not parse, a store that cannot be read) keeps its previous settings; the reply is then status 500 with `error` naming the sources, and the others are still reloaded. A users file is read again even if its modification time did not change. `GET` is refused with 405, since a reload changes state.

### Settings and users in a metadata store

Instead of a file on every host, the settings and the users can live in a MongoDB database that all proxies read:

```
mongodb-atlas-proxy -metadata-uri '${METADATA_URI}' -proxy-id proxy-1 -metadata-cache /var/lib/mongodb-atlas-proxy/metadata-cache.json \
  -auth-metadata-users -enforce-db ...
```

| Flag | |
|---|---|
| `-metadata-uri` | URI of the metadata cluster. `${NAME}` is read from the environment, so the password is not on the command line. Replaces `-dynamic`: use one of them |
| `-proxy-id` | This proxy's name; required. Its settings document is the one with this `_id`. `default` is not allowed |
| `-metadata-db` | Database (`proxy_meta`) |
| `-metadata-poll-interval` | How often the store is read again (5 minutes; 1 second to 24 hours); `POST /reload` and `SIGHUP` read it at once |
| `-metadata-cache` | File for the last good set (mode 0600, written when the set changes). A proxy that starts while the store cannot be read starts with it; without a cache that is a start-up error |
| `-auth-metadata-users` | The users that log in come from the store, not from `-auth-users` (the two are alternatives) |

The database has two collections:

* `settings`: the document `default` and one document per proxy id. A document has the shape of the dynamic file (`throttle`, `Telemetry`, `Clusters`, `databases`) plus optional `version`, `updatedAt` and `comment`. The proxy's settings are the `default` document with every top-level key that its own document has replaced by the proxy's value, so a proxy differs from the others only in the keys its own document names.
* `users`: one document per app, `_id` the app name, with the SCRAM-SHA-256 keys that `hash-password` prints (`iterations`, `salt`, `storedKey`, `serverKey`) and optionally `databases` and `disabled: true`. A disabled user cannot log in at the next read.

The store is read as a whole and applied as a whole: an unknown setting name, an invalid throttle setup, an invalid user or a document without a string `_id` rejects the entire set, the previous set stays in force, and the error is in the log, in `/status` under `metadata` (`last_error`, `versions`, `users`, `from_cache`, `applied`, `failures`) and in the reply of `/reload`. An unchanged set is not applied again. A revoked or disabled user loses access at the next read, up to one poll interval later (connections that are already logged in keep their identity until they close). Use TLS to the metadata cluster and a user that can only read the two collections: the documents hold password verifiers and the throttle limits. The metadata store must not be reached through the proxy itself.

`tools/metaseed` fills a store: `META_URI=... META_USER_PASSWORD=... metaseed -proxies proxy-1,proxy-2 -apps 500`.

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

## Driver and server compatibility

The apps this proxy is meant for use the Node.js, Python or Java drivers, in versions that support MongoDB 8 and 9. The older versions and the other languages below are tested for reference only.

Measured on 2026-12-13 with [tools/driver-matrix](tools/driver-matrix/README.md) (the proxy build of commit `b446bc1`: Go 1.26, MongoDB Go driver 1.17.10, in Docker in front of a local three-node replica set). Every driver version ran the same battery of 39 checks (fewer for the shells): handshake, CRUD, bulk writes, cursors and `getMore`, aggregation, indexes, error codes, write concerns and unacknowledged writes, transactions, causal sessions, retryable writes (the server fails one insert, or closes the connection, and the driver must retry and store the document once), change streams with resume, GridFS, a 10 MB document and 60 MB batches, 32 concurrent workers, reads from secondaries, URI options, SCRAM-SHA-256 logins, TLS and client certificates. The battery ran through the proxy and, as a control, straight to the primary of the same replica set; **a failure counts against the proxy only when the control passes**. The full table, with every driver version, every check and the reason for every failure, is in [tools/driver-matrix/results/matrix.md](tools/driver-matrix/results/matrix.md).

### Known compatible

These versions passed every check that applies to them through the proxy, on MongoDB 8.0.40:

| Driver | Versions tested | What the driver itself lacks (it lacks it without the proxy too) |
|---|---|---|
| Python, `pymongo` | 3.7.2, 3.9.0, 3.11.4, 3.12.3, 3.13.0, 4.0.2, 4.3.3, 4.6.3, 4.9.2, 4.11.3, 4.13.2, 4.16.0, 4.20.3 | 3.7.2: transactions with `with_transaction` and change stream `try_next`. Before 3.12: `serverApi`. |
| Node.js, `mongodb` | 3.3.5, 3.4.1, 3.6.12, 3.7.4, 4.1.4, 4.17.2, 5.9.2, 6.8.0, 6.22.0, 7.0.0, 7.10.0 | 3.3.5 and 3.4.1 do not retry a write that failed with a retryable error. Before 3.7: `serverApi`. Versions 3.x and 4.x ran on Node 18, the others on Node 26. |
| Java, `mongodb-driver-sync` | 4.1.2, 4.2.3, 4.4.2, 4.8.2, 4.11.5, 5.0.1, 5.2.1, 5.5.1, 5.17.0 | Before 4.4: `serverApi`. Java 3.11.3, 3.12.14 and 4.0.5 also work, except for the logins of a proxy started with `-auth-users` (below). |
| Go, `go.mongodb.org/mongo-driver` | 1.7.5, 1.8.4, 1.11.9, 1.14.1, 1.17.10 and the v2 line 2.0.0, 2.11.0 | none found |
| Ruby, `mongo` | 2.14.0, 2.18.2, 2.19.3 | 2.14.0: no `serverApi`; a `secondaryPreferred` read is sent without `$readPreference` and stays on the primary (`secondary` and `nearest` are routed). Use 2.18 or later. |
| Shells | `mongo` 4.4 and 5.0, `mongosh` 2.8.3, 2.9.2, 2.14.3 | A `hello` typed by hand in the legacy `mongo` 4.4 shell goes to the server and returns the replica set reply; the shell's own handshake is answered by the proxy. |

MongoDB servers: **4.4.30, 5.0.33, 6.0.28, 7.0.50 and 8.0.40** each ran a set of 11 drivers (pymongo 3.12.3 and 4.20.3, Node 3.6.12, 6.8.0 and 7.10.0, Java 3.12.14, 4.4.2 and 5.17.0, Go 1.17.10 and 2.11.0, Ruby 2.19.3) with the same result on every version. The one difference is the Stable API (`serverApi`), which needs MongoDB 5.0: that check fails on 4.4 with and without the proxy. (The Java 3.12.14 login problem below is the same on all five.) The [differential suite](#mongodb-api-compatibility-test) (157 cases) ran on 5.0, 8.0 and Atlas 8.0.40.

### Known incompatible or limited

| What | What happens | Why, and what to do |
|---|---|---|
| **Node.js driver 3.5.0 to 3.5.11** (tested 3.5.0, 3.5.5, 3.5.9, 3.5.11). Mongoose 5.9.x declares these as its dependency (npm metadata; Mongoose was not run). | The Node process throws an uncaught `TypeError` inside the driver on `bulkWrite` (`Cannot read properties of undefined (reading 'nInserted')`) and on the `getMore` of a batched `aggregate` (`reading 'clusterTime'`); the change stream check also failed in 3.5.0 and 3.5.9 (`error.hasErrorLabel is not a function`, not investigated). The same calls pass directly and, for `bulkWrite` and the cursor, against a real `mongos` (MongoDB 8.0, one shard). | The driver reads `$clusterTime` from the server's `hello` reply and does not expect it to be missing; the proxy answers `hello` itself and its reply has none. Patching that one line of the 3.5.9 driver makes the `bulkWrite` and the cursor calls pass. **Use driver 3.6 or later** (Mongoose 5.10 and later). Not fixable by an app setting. |
| **Java driver 3.11 and 3.12** (tested 3.11.3, 3.12.14), **4.0** (4.0.5), on a proxy started with `-auth-users` | The login fails. 3.x: error 13 `command buildinfo requires authentication`, because the driver sends `buildInfo` before it logs in and the proxy lets only `hello`, `isMaster` and `ping` through before the login. 4.0.5: error 9 `Malformed authentication command` from the proxy's SCRAM exchange. | **Use Java 4.1 or later** on a listener with logins. These versions work on a listener without logins, with TLS, and with client certificates. |
| `replicaSet=` in the URI | Server selection times out. Every driver version that got that far refused it. | By design; see [the connection string](#what-an-applications-connection-string-must-look-like). Remove it. |
| `loadBalanced=true` | Drivers that know the option refuse it: pymongo 3.12 and later, Node 3.7 and later, Java 4.4 and later, all Go versions, Ruby 2.18 and later, `mongosh`. Older ones ignore it and work: pymongo up to 3.11, Node 3.x up to 3.6, Java up to 4.2, Ruby 2.14, the legacy `mongo` shells. | By design; do not set it. |
| SCRAM-SHA-1, or a client certificate that is not sent on a listener that needs one | Refused by all drivers (`Unsupported authentication mechanism`; the TLS handshake fails). | By design. |
| `compressors=` in the app's URI | Accepted by every driver and without effect: the proxy's `hello` offers no compression, so the app-to-proxy leg is not compressed. | To compress the proxy-to-Atlas leg, put `compressors` in the Atlas URI (not tested here). |
| A driver too old for the server | pymongo 3.6.1: `Unsupported OP_QUERY command: ping`. MongoDB 5.1 and later reject the legacy opcodes, so this driver fails against the server itself as well. | Not a proxy limit. Use a driver that speaks OP_MSG (every version in the table above). |

### Not tested

C#/.NET, PHP, Rust, C++, Swift and Scala drivers; Kotlin (it uses the Java driver) and the ODMs and frameworks over the drivers (Mongoose, Spring Data, Motor, Beanie, Prisma and so on); Java before 3.11, Node before 3.3, Python before 3.6, Go before 1.7; Atlas itself (the matrix runs against local MongoDB servers: no `mongodb+srv`, no Atlas TLS, no Atlas-only commands; see [the Atlas run of the differential suite](#mongodb-api-compatibility-test)); and each driver version on more than one runtime. The result of a driver version applies to the calls the checks make; an app that uses other calls of the same driver is not covered. To test your own driver version: `tools/driver-matrix/install.py`, `run.py`, `report.py`.

## Several proxy instances

Run two or more instances for availability and give the apps **all of them in the connection string** (a driver seed list, for example `mongodb://10.0.19.11:27016,10.0.17.165:27016/?appName=orders`), not a load balancer in front of them. The proxy presents itself as a `mongos`, so drivers treat the list as several routers: they spread the operations, pin each cursor and each transaction to the instance that started it, retry a short operation on another instance when one dies, and use an instance again when it is back. The pins live in the memory of one instance, so a `getMore` that reaches another instance (which happens behind a TCP load balancer, where a new connection can land anywhere) is sent by the read preference and failed 18 of 25 times for cursors that read from a secondary in a test.

What to expect when an instance dies: short operations are retried by the driver; cursors that were open on it fail (they cannot move), and so do transactions pinned to it (a manual transaction fails after the driver's server selection timeout, about 16 s in the test, with `TransientTransactionError`, so the app should retry the whole transaction, which the drivers' callback APIs do). Throttling limits, pools to Atlas and telemetry are per instance: divide the limits by the number of instances, check that instances times pool size stays under the Atlas connection limit, and let Prometheus scrape every instance (the dashboard sums them). Every instance needs the same configuration: the same dynamic file and users file, or the same [metadata store](#settings-and-users-in-a-metadata-store) with a proxy id each. Measurements and the open points are in [docs/test-results.md](docs/test-results.md#two-proxies-behind-a-driver-seed-list-2026-12-14) and [docs/design-notes.md](docs/design-notes.md#several-proxy-instances).

## Status


This is an early project. It is used in load tests against Atlas and has not been proven in production by this project. What works and what does not:

| | |
|---|---|
| Connection pooling, cursor and transaction pinning, retryable writes, change streams, GridFS, bulk writes, sessions | Inherited from mongobetween. Checked with a differential test suite (the same operations with and without the proxy, results compared) against MongoDB 5.0, 8.0 and Atlas; that suite is not part of this repository |
| Per-app telemetry and the admin listener | Done |
| `isMaster` / `hello` with real wire versions | Done. The proxy answers them only when they are sent to the `admin` database, which is what drivers do. From another database (for example `db.hello()` in `mongosh`) they are forwarded and the real replica set reply is returned. |
| Reading from secondaries | **Built, on by default** (`-honor-read-preference=false` turns it off): reads that ask for a secondary go to a matching server; see [Reading from secondaries](#reading-from-secondaries). Overriding the preference of an app that sends none is not planned. |
| Throttling of noisy apps | **Built**, in observe mode unless enforcement is switched on; see [Throttling](#throttling). One limiter per proxy process: with several proxies each has its own. |
| Error replies for the proxy's own failures | **Built**: disabled writes, no cluster for an address, shutdown, no server, no connection and a broken upstream connection get an error reply and the connection stays open; see [When the proxy itself fails](#when-the-proxy-itself-fails). A request that waits for a pooled connection is bounded by `serverSelectionTimeoutMS` (30 s by default). It is not yet cancelled when the client disconnects. |
| Sending each app's name to Atlas | **Not built.** Atlas sees the `appName` in the proxy's own connection string, not the apps' names. |
| Routing several clusters through one port by app name | **Not built.** Use one port per cluster. |
| Client authentication and TLS on the listener | **Built, off by default**: SCRAM-SHA-256 logins or client certificates, per-app database rules and listener limits; see [Securing the listener](#securing-the-listener). Without these flags the proxy accepts plain connections and holds the Atlas credentials itself, so run it only inside a trusted network. |
| `replicaSet=` and `loadBalanced=true` in client connection strings | Not supported, see above |

**Sizing.** In a local test with 300 client connections (a mix of reads, inserts and updates against a local MongoDB, without TLS), the proxy used about 0.45 of a CPU core and 62 MB of memory at 2,400 requests per second, and 1.1 cores at 9,000 requests per second. Eight concurrent scans of a 300 MB collection with 16 MB batches took the process to 290 MB: memory follows the number of large replies in flight. These are indicative figures from one laptop, not guarantees. A starting point for a deployment is 2 vCPU and 4 GiB per instance, with at least two instances (see [Several proxy instances](#several-proxy-instances)). On a t3.micro, measured on EC2, the proxy costs about 167 microseconds of CPU per operation whatever features are on (4,000 operations per second is two thirds of one core), and a new connection about 0.6 ms, or about 3 ms with TLS; see [the measurement](docs/test-results.md#what-each-feature-costs-on-the-proxy-host-2026-12-14).

## Testing

```
make test
```

What was tested beyond the automated tests, and what came out (compatibility, drivers, secondary reads, throttling, telemetry accuracy, pool size, write load, monitoring), is recorded in [docs/test-results.md](docs/test-results.md). Assessments of changes that are not built yet are in [docs/design-notes.md](docs/design-notes.md).

The code builds with Go 1.26 (`go.mod` names the toolchain, so `go` fetches it when needed). `make lint` needs golangci-lint v2 built with that Go, and `make vuln` needs [`govulncheck`](https://pkg.go.dev/golang.org/x/vuln/cmd/govulncheck); CI runs both, and the build fails when the code calls a function with a known vulnerability.

The tests of secondary reads and failover need a real replica set. `tools/replicaset/up.sh` starts three MongoDB servers in Docker (one tagged `nodeType: ANALYTICS`, like an Atlas analytics node) and `tools/replicaset/test.sh` runs the tests in a container on their network; `tools/replicaset/down.sh` removes them. Without `MONGO_RS_URI` these tests are skipped, so `make test` is not affected.

`tools/lbcheck` runs transactions and cursors through one or several proxies (a seed list or a load balancer), a soak, and a mode that kills a proxy while many long cursors and transactions are open; `tools/featurecost` measures what each feature costs on the proxy host (task B9, see [the results](docs/test-results.md#what-each-feature-costs-on-the-proxy-host-2026-12-14)).

`tools/writeload` is a small open-loop write generator for load tests of the proxy and of a cluster, without the simulation engine (see [its README](tools/writeload/README.md)). On EC2, two instances (one per cluster) wrote 3,000 to 6,000 operations per second through the proxy with no error; the proxy process used 0.53 to 0.91 of one core on a t3.micro.

Some tests need three MongoDB servers reachable as `mongo1`, `mongo2` and `mongo3` on port 27017 (set `CI=true` to use those names; without it the tests use `localhost:27017`). CI runs them as service containers (see `.github/workflows/workflow.yaml`); `docker-compose.yml` starts the same three servers for use inside a Docker network.

A few of the upstream tests depend on timing between the test client and the proxy's own start-up. The ones that failed at random with the unmodified upstream code are fixed here (see `NOTICE`). `TestProxyWithDynamicConfig` still fails very rarely (about 1 run in 60, with upstream's code as well) with a 30 second server selection timeout; re-run it if CI reports it.

### MongoDB API compatibility test

[mongo-api-compatibility-test/](mongo-api-compatibility-test/) holds a suite of 157 cases that runs the same MongoDB driver calls directly against a server and through the proxy and compares answers, errors and database state, with its [report](mongo-api-compatibility-test/report/compatibility-report.md) ([HTML version](mongo-api-compatibility-test/report/compatibility-report.html)). It is a separate Go module and is not run by `make test` or CI. Result on Atlas 8.0.40: 156 cases identical, 1 documented difference (reads from secondaries were not routed; they are now). The runs were made before the rename; see its README.

### Driver matrix

[tools/driver-matrix/](tools/driver-matrix/README.md) runs one battery of 39 checks with 56 driver versions (Python, Node.js, Java, Go, Ruby and the MongoDB shells) through the proxy and, as a control, directly against the replica set, on MongoDB 4.4 to 8.0; its result is the table in [Driver and server compatibility](#driver-and-server-compatibility). It needs Docker and the language toolchains, so it is not part of `make test` or CI.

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
