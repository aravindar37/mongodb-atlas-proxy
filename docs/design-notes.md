# Design notes: changes that are not built yet

Assessments written on 2026-12-13 for changes that are still to do. They are analysis and recommendations, not decisions; decisions and tasks are tracked in the project plan. When a change is built, its behaviour moves to the [README](../README.md) and this note is trimmed.

**Contents:** [A metadata database for users and settings](#a-metadata-database-for-users-and-settings) · [Several proxy instances](#several-proxy-instances) · [Apps with several databases](#apps-with-several-databases) · [Switching authentication on and enforcing throttling](#switching-authentication-on-and-enforcing-throttling) · [Slow requests and batch sizes in the dashboard](#slow-requests-and-batch-sizes-in-the-dashboard)

## A metadata database for users and settings

**Goal.** Keep the apps' users and the proxy's settings in a MongoDB collection, refreshed every few minutes and on demand, instead of files that must be edited on each host. Each proxy has a `proxy_id` in its startup configuration, together with the metadata URL, database name and collection name, and reads the documents for its own id (shared defaults, overridden by a document for the id).

**What exists today.** The `-dynamic` file or `http(s)` URL (polled every 10 s, configurable from 1 s to 24 h) holds the throttle setup, per-cluster `DisableWrites`, `RedirectTo` and `ReadPreference`, and telemetry on/off and level. The users file (`-auth-users`) is re-read when it changes. There is no endpoint to force a reload and no SIGHUP handler. The database-name pattern, the slow-request threshold and the sample rate are startup flags.

**Parameters that can move out of the service's environment** (recommendation):

| Move to the database | Keep in the startup configuration |
|---|---|
| Users: name, SCRAM verifier, allowed databases (and the databases of certificate identities) | `proxy_id`, the metadata URL, database and collection, and the credential for them |
| The `throttle` setup: default, rules, per-app entries, `_unknown`, enforce, reject reply | The Atlas URIs and their credentials, TLS certificate and key paths, the admin token |
| Per cluster: `DisableWrites`, `RedirectTo`, `ReadPreference` | Listener addresses, `-allow-cidr`, limits on clients, sink paths and rotation |
| Telemetry on/off and level, and (after the live-threshold change) the slow threshold and sample rate | Pool size and `serverSelectionTimeoutMS` (part of the Atlas URI; the pool is built at start) |
| The database-name pattern and template, and an explicit database-to-app map | |

**Direct database call from the proxy, or an HTTP endpoint:**

| | The proxy reads the database itself | The proxy reads an HTTP endpoint of a small config service |
|---|---|---|
| For | No extra service; the Go driver is already in the binary; one document per proxy id | The database credential stays in the service; the service can build a per-proxy view, authenticate, log and rate-limit; the proxy already reads an `https` URL for the dynamic file |
| Against | The proxy needs a credential for the metadata database; a new failure and attack surface in a process that must stay up; the database can be the Atlas cluster the proxy fronts (one outage hits both) and must not be reached through the proxy itself | One more service to run, secure and make highly available; the users file cannot be read from a URL yet |
| Either way | A start-up failure needs a rule (below); a poll every 10 minutes means a revoked app keeps access for up to 10 minutes; SCRAM verifiers in a database need TLS, a read-only least-privilege user and an audit trail; a bad document must be rejected as a whole and the previous one kept | |

**Rules to settle either way.** Keep the last good configuration in a local file and use it if the database or service is down at start (fail closed only for users never seen). Poll every 10 s to 10 minutes (configurable) and reload at once on request. Version every document and log the version applied. Apply atomically.

**Recommendation.** Keep the proxy reading files and an optional URL, put the database behind a small sync job or service that writes them atomically, and add a reload endpoint (`POST` on the admin listener, behind the token, plus SIGHUP). That needs no new client code in the proxy and keeps the metadata credential out of it. A native database source is the alternative if a separate service is not wanted.

## Several proxy instances

* **Limits are per instance.** Give each instance its share (the limit divided by the number of instances), or send an app always to the same instance. A shared limiter (Redis) is out of scope.
* **Atlas connections multiply.** Each instance has its own pool per cluster: instances times pool size per node must stay under the connection limit of the tier.
* **Telemetry is per instance.** Prometheus needs one target per instance and an `instance` label; the dashboard sums or filters by it.
* **Configuration must reach every instance:** the same dynamic file, users file and (with the metadata database) documents; instances differ in `proxy_id`, listener address and share of the limits.
* **Load balancer.** A TCP (network) load balancer with a health check on `/healthz` (503 when no primary is known). Client connections are long-lived, so adding an instance does not move existing ones; drain by stopping the listener. Preserve the source address if `-allow-cidr` is used.
* **Kubernetes** adds a service for the listeners, a readiness probe on `/healthz`, secrets for the Atlas URIs and the token, and annotations or a headless service for Prometheus.

## Apps with several databases

* With logins, an app's databases are the list in its users-file entry, and each command may use any of them. What fails today is an aggregation or `mapReduce` that names a second database, even one that the app owns, and any `listDatabases` (refused for every app).
* A certificate identity has no users-file entry, so its only database rule is the one `-app-db-pattern`; a second database cannot be allowed.
* Stages that the proxy does not know are not checked for a database name.
* Options: allow a cross-database stage when the named database is owned by the same app; add an explicit database-to-app map (also useful for the metadata database); decide whether `listDatabases` may return only the app's own databases (needs a reply filter) or stays refused.

## Switching authentication on and enforcing throttling

* Every app changes its connection string (user, password, TLS, `authSource`), so roll out in batches with the unauthenticated listener still open, then close it.
* With logins the apps' `appName` is ignored: identities must match the names used in the throttle setup and in telemetry.
* A TLS handshake costs about 0.25 ms of CPU per new connection (laptop figure; to be measured on the proxy host). A failed login is held 250 ms.
* A limit keyed on `appName` can be used against another app until logins are required, so enforce real limits after authentication is on.
* Enforced limits turn excess traffic into code 463 errors that the app sees; apps in `delay` mode see added latency instead, up to the maximum delay. An app whose first transaction statement is refused logs a `NoSuchTransaction` error from its abort.

## Slow requests and batch sizes in the dashboard

* **Slow requests.** The proxy writes a record for every error, every request slower than `-telemetry-slow-ms` (100 ms) and a 1% sample, only at level `requests`, to the NDJSON file, the log and `/telemetry/stream`, never to `/metrics`. A record has app, database, collection, command, class, target, ok, error code, total, upstream and wait time, and bytes, but no filter (by design). To chart them: switch to level `requests` (live, through the dynamic file) and ship the records to a log store such as Loki on the dashboard host, either by pulling `/telemetry/stream` or with an agent on the proxy host (the t3.micro has little memory to spare). Every error is a record and throttle refusals are errors, so volume under throttling can fill the 100 MB file in minutes.
* **Live threshold.** `-telemetry-slow-ms` and `-telemetry-sample` are startup flags; the recorder keeps the threshold in an atomic, so making them live (and per app) is about 15 lines.
* **Batch sizes.** Average documents per batch is available now from `atlasproxy_app_docs_total` and the operations counter. A distribution (p95, maximum) needs a `batch_docs` histogram (one atomic increment per write batch; the size is already computed) and a `docs` field in request records.
* **Cost.** No extra scan of documents: the batch size is the length of the document list already split by the wire decoder; the command classification reads only the first document, plus the last pipeline stage of an `aggregate`.
