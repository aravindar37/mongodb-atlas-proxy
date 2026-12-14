# Design notes: changes that are not built yet, and what is left of those that are

Assessments for changes that are still to do, written on 2026-12-13 and revised on 2026-12-14. They are analysis and recommendations, not decisions; decisions and tasks are tracked in the project plan. When a change is built, its behaviour moves to the [user guide](user-guide.md) and this note is trimmed to what is left.

**Contents:** [Several proxy instances](#several-proxy-instances) · [The metadata store: what is left](#the-metadata-store-what-is-left) · [Apps with several databases: what is left](#apps-with-several-databases-what-is-left) · [Switching authentication on and enforcing throttling](#switching-authentication-on-and-enforcing-throttling) · [Slow requests and batch sizes in the dashboard](#slow-requests-and-batch-sizes-in-the-dashboard)

## Several proxy instances

**Decision (2026-12-14): the apps list every instance in their connection string; there is no load balancer in the path.** The reason is measured (see [the test results](test-results.md#two-proxies-behind-a-driver-seed-list-2026-12-14)). The proxy keeps the pins of cursors and of transactions in memory, per instance. A driver pins a cursor, and a transaction, to the `mongos` that started it, and the proxy presents itself as a `mongos`, so with a seed list every `getMore` and every statement of a transaction reaches the instance that has the pin. Behind a TCP load balancer (HAProxy in `mode tcp`) a `getMore` on a new connection can reach another instance, which has no pin and sends the request by the read preference. Cursors and transactions on the primary still worked (the primary holds the state), but 18 of 25 cursors that read from a secondary failed with `CursorNotFound`.

What a seed list does, and what to expect:

* **Selection.** Each driver checks every proxy every 10 s (the proxy sends no streaming heartbeat) and sends each operation to one of those within 15 ms of the fastest, preferring the one with fewer operations in flight. The split between two instances was 50.1% and 49.9%.
* **A proxy dies.** Short operations never noticed (no error in 500 operations over a 5-minute run); the driver retried the one that was in flight. Operations that were open on the dead proxy fail: of 40 cursors, 16 (the ones on that proxy) failed with a lost connection at once; of 20 manual transactions, 12 failed about 16 s after the kill with a server selection timeout labelled `TransientTransactionError`; 20 transactions through the driver's callback API all committed, 9 after a retry. Apps with long cursors or manual transactions need a retry of the whole operation.
* **A proxy comes back.** The driver used it again within 5 to 8 s of the start; it reached about 42% of the traffic over the next minute, while its pool to Atlas filled.
* **Limits are per instance.** A limit of 50 operations per second per app is 50 on each instance, up to 100 for an app that spreads over two. When one instance dies the other gets all of the traffic and its limits are the same, so an app that was inside its limit on two instances can be refused on one. Give each instance its share (the limit divided by the number of instances), or accept that a failover can refuse an app that is near its limit. A shared limiter (Redis) is out of scope.
* **Atlas connections multiply.** Each instance has its own pool per cluster: instances times pool size per server must stay under the connection limit of the tier (`maxPoolSize=200` is 600 or more per instance and cluster).
* **Telemetry is per instance.** Prometheus needs one target per instance (the scrape adds `instance`); the dashboard's queries sum across instances, so the combined view needs no change. A row per instance (is it up, how much traffic) is still to do.
* **Configuration must reach every instance:** the same dynamic file and users file, or the same metadata store (the documents differ only by proxy id).
* **Unacknowledged writes (`w:0`)** have no ordering across connections, so two writes in a row can arrive in either order through two instances: the compatibility case B32 failed in 5 of 8 runs through a seed list and in 0 of 16 through one instance. That is how a `mongos` pair behaves too.
* **Kubernetes** adds a headless service (so that each pod can be put in the seed list, or an SRV record that lists the pods: drivers re-read the SRV record), a readiness probe on `/healthz` (503 when no primary is known), secrets for the Atlas URIs and the token, and a termination grace period (the proxy answers a shutdown with a retryable error). Not tried.
* **A load balancer** is still an option for apps that cannot list several hosts: use `mode tcp`, long idle timeouts, and source-IP stickiness for the apps that read from secondaries (a stick table, shared with `peers` between load balancers). It was installed and measured (`HAProxy` on a t3.micro) and is not used.

## The metadata store: what is left

Built: see [Settings and users in a metadata store](user-guide.md#settings-and-users-in-a-metadata-store). What is left:

* The test used the same Atlas user for the metadata cluster and the data clusters. Use a user that can only read `proxy_meta.settings` and `proxy_meta.users`, keep the metadata cluster apart from the data it protects, and decide who may write to it (the documents hold password verifiers and the throttle limits).
* Start-up with the store down waits for the driver's 10 s server selection before it falls back to the cache; a shorter fallback or a retry in the background is possible.
* A change to the store is seen at the next poll or at `POST /reload`; there is no push. A revoked user keeps open connections until they close.
* No audit trail of who changed a document; `version` and `updatedAt` are written by the tool and are not enforced.

## Apps with several databases: what is left

Built: see [Keeping an app to its own databases](user-guide.md#keeping-an-app-to-its-own-databases--enforce-db). What is left: `listDatabases` is refused for every app. Answering it for an app would mean filtering the reply (the proxy forwards the original bytes of a reply) or adding a `filter` to the request; an app that needs its databases knows their names. Decide separately if an app turns out to need it.

## Switching authentication on and enforcing throttling

* Every app changes its connection string (user, password, TLS, `authSource`), so roll out in batches with the unauthenticated listener still open, then close it. The users can now come from the metadata store (`-auth-metadata-users`), which removes the users file on every host.
* With logins the apps' `appName` is ignored: identities must match the names used in the throttle setup and in telemetry.
* A TLS handshake costs about 0.25 ms of CPU per new connection (laptop figure); the cost of TLS and of logins on the proxy host is in the [cost measurement](test-results.md#what-each-feature-costs-on-the-proxy-host-2026-12-14). A failed login is held 250 ms.
* A limit keyed on `appName` can be used against another app until logins are required, so enforce real limits after authentication is on.
* Enforced limits turn excess traffic into code 463 errors that the app sees; apps in `delay` mode see added latency instead, up to the maximum delay. An app whose first transaction statement is refused logs a `NoSuchTransaction` error from its abort.

## Slow requests and batch sizes in the dashboard

* **Slow requests.** The proxy writes a record for every error, every request slower than `-telemetry-slow-ms` (100 ms) and a 1% sample, only at level `requests`, to the NDJSON file, the log and `/telemetry/stream`, never to `/metrics`. A record has app, database, collection, command, class, target, ok, error code, total, upstream and wait time, and bytes, but no filter (by design). To chart them: switch to level `requests` (live, through the dynamic file) and ship the records to a log store such as Loki on the dashboard host, either by pulling `/telemetry/stream` or with an agent on the proxy host (the t3.micro has little memory to spare). Every error is a record and throttle refusals are errors, so volume under throttling can fill the 100 MB file in minutes.
* **Live threshold.** `-telemetry-slow-ms` and `-telemetry-sample` are startup flags; the recorder keeps the threshold in an atomic, so making them live (and per app) is about 15 lines.
* **Batch sizes.** Average documents per batch is available now from `atlasproxy_app_docs_total` and the operations counter. A distribution (p95, maximum) needs a `batch_docs` histogram (one atomic increment per write batch; the size is already computed) and a `docs` field in request records.
* **Cost.** No extra scan of documents: the batch size is the length of the document list already split by the wire decoder; the command classification reads only the first document, plus the last pipeline stage of an `aggregate`.
