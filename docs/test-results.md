# Tests and results

What was tested, how, and what came out, as of 2026-12-14. The usage of the proxy is in the [user guide](user-guide.md); this page is the record of the evidence behind its claims. Load runs used the load simulator (`simengine`, with 600 apps defined) and the tools in `tools/`. The raw data of the EC2 runs (per-second CSVs, the proxy's status and telemetry files, scenarios) is kept with the simulator's results and is not in this repository; each section says what it was run with.

**Contents:** [Test environment](#test-environment) · [Automated tests](#automated-tests) · [Compatibility suite](#compatibility-suite-157-cases) · [Driver matrix](#driver-matrix) · [Secondary reads](#secondary-reads) · [Throttling](#throttling) · [Telemetry](#telemetry) · [Listener hardening and logins](#listener-hardening-and-logins) · [Pool size](#pool-size-experiment-2026-12-12) · [Write load](#write-load-test-2026-12-12) · [Monitoring and 300 apps](#monitoring-setup-and-300-apps-2026-12-13) · [Two proxies behind a seed list](#two-proxies-behind-a-driver-seed-list-2026-12-14) · [Metadata store, reload, several databases](#settings-and-users-in-a-metadata-store-reload-apps-with-several-databases-2026-12-14) · [What each feature costs](#what-each-feature-costs-on-the-proxy-host-2026-12-14) · [Not tested](#not-tested)

## Test environment

| | |
|---|---|
| Atlas | Two clusters in ap-south-1 (cluster 1 M40, cluster 2 M30), MongoDB 8.0.40 |
| Proxy hosts | Two EC2 t3.micro (2 vCPU burstable, 1 GB): proxy 1 and, from 2026-12-14, proxy 2 (Elastic IP), each with listeners on its private address: 27016 to cluster 1, 27026 to cluster 2. A third t3.micro runs HAProxy 3.0.31 (installed, not used after the seed-list decision) |
| Metadata cluster | A third Atlas cluster (`proxy_meta`: `settings` and `users`), read by both proxies |
| Simulator host | EC2 c6i.2xlarge: the simulator (`simengine`, up to 600 apps), `tests/load/writeload`, Prometheus 3.16.0 and Grafana 13.3.3 |
| Local | A laptop with Docker: three standalone servers for the unit tests, a three-node replica set (`tests/replicaset`) for routing and failover tests, and `tests/driver-matrix` |

## Automated tests

`make test` runs the unit and integration tests (about 206 tests) with `-race`. CI runs tests, lint, `govulncheck`, a job with a three-node replica set, and Salus (Salus fails: its bundled Go cannot read `go 1.26.0`). The replica-set tests (`tests/replicaset`) cover reads served by secondaries, tag sets, cursors with `batchSize=1`, `primaryPreferred` with no primary, and a step-down. The tests that need `mongo1/2/3` use `upstreamURI()`, which is `localhost` on a laptop and `mongo1` in CI (a test that used `localhost` failed in CI until 2026-12-13). `TestProxyWithDynamicConfig` fails very rarely (about 1 run in 60, also with upstream's code). Verified by running the compiled tests in a container on a network with `mongo1/2/3` and `CI=true`.

## Compatibility suite (157 cases)

[tests/compat](../docs/compatibility/compat-suite.md) runs the same driver calls directly and through the proxy and compares answers, errors and state.

* On Atlas 8.0.40 (last run, before the driver upgrade and secondary reads): 156 identical, 1 known difference (I07, a secondary read that needs a second member).
* Against the branch with listener hardening, on a local single-node replica set: 155 passed, 2 skipped (I02 and I07 need a second member), none failed, with default settings and with TLS and SCRAM login.
* On Atlas 8.0.40 on 2026-12-14 with two proxy instances through a driver seed list: 155 passed, 1 known difference, 1 failure (B32, unacknowledged writes arriving in either order through two instances; see [Two proxies](#two-proxies-behind-a-driver-seed-list-2026-12-14)).
* It found two gaps that were fixed on 2026-12-11: the proxy reported a fixed wire version 8 (snapshot sessions refused), and clients with the Stable API failed because the proxy forwarded `hello` over a connection that had already done its handshake.

## Driver matrix

[tests/driver-matrix](../tests/driver-matrix/README.md): one battery of 39 checks (CRUD, bulk writes, cursors, transactions, retryable writes by failpoint, change streams, GridFS, 10 MB documents, 32 concurrent workers, secondary reads, URI options, logins, TLS, options that must be refused) with 56 driver versions on MongoDB 8.0.40, through the proxy and, as a control, straight to the replica set; a failure counts against the proxy only if the control passes. Eleven of the drivers also ran on 4.4.30, 5.0.33, 6.0.28 and 7.0.50 with the same results (only `serverApi` fails on 4.4, with and without the proxy). The compatible and incompatible versions are in the README's [Driver and server compatibility](user-guide.md#driver-and-server-compatibility); every check and failure is in `tests/driver-matrix/results/matrix.md`.

| Finding | Versions | Cause |
|---|---|---|
| Throws on `bulkWrite` and on `getMore` of a batched aggregate | Node.js 3.5.0 to 3.5.11 (Mongoose 5.9.x) | The proxy's own `hello` reply has no `$clusterTime`; the driver reads it from there. A patched copy of 3.5.9 and a real `mongos` pass. |
| Cannot log in when logins are required | Java 3.11.3 and 3.12.14 | They send `buildInfo` before login; the proxy answers error 13. |
| "Malformed authentication command" | Java 4.0.5 | The SCRAM exchange differs from what `proxy/auth/sasl.go` accepts (not analysed). |

The three findings are outside the drivers the apps use (Node.js, Python or Java versions that support MongoDB 8 and 9; plan decision D11), so they are recorded and not planned for. Documented refusals were confirmed with every driver (`replicaSet=`, SCRAM-SHA-1, no client certificate; `loadBalanced=true` is refused by new drivers and ignored by old ones); `compressors=` is accepted with no effect. pymongo 3.6.1 cannot talk to servers 5.1 and later, with or without the proxy; Ruby 2.14 sends no `$readPreference` for `secondaryPreferred`. The 157-case suite was not rerun on 6.0 and 7.0 and the shells ran on 8.0 only.

## Secondary reads

* **Local three-node replica set** (`tests/replicaset`): a `secondary` read ran only on secondaries (checked from each node's counters), tags chose the tagged node, a cursor opened on a secondary finished there with `batchSize=1`, `primaryPreferred` was served by a secondary while there was no primary, and 2,000 writes through a step-down failed none. Routing costs 0.16 µs for a read without a preference and 0.3 to 0.4 µs with one (benchmark).
* **Atlas, through the simulator:** 200 apps, 600 requests/s, 5 minutes, cluster 1. 20 apps with `readPreference=secondaryPreferred` in the connection string and 20 with it on single operations. 180,003 requests, 0 errors, p50 3.3 ms, p95 33.6 ms, p99 68.1 ms. Reads served by a secondary: 97% of the reads of the 20 URL apps, 25% of the 20 per-operation apps (10% to 57% depending on how many endpoints qualify), **0%** of the other 160 apps. Overall 8.3% of requests and 14% of all reads were served by secondaries. The tail latency of the apps that use secondaries was no worse and probably lower than the same apps on the primary only (one pair of runs).
* **Not measured:** load and lag on the Atlas secondaries (the collector samples only the primary; no Atlas Admin API access), stale reads, connections to the secondaries. MongoDB's mirrored reads (1% sample to secondaries) can make a few reads appear on a secondary even with the flag off; Atlas's setting was not checked.

## Throttling

* **Atlas, through the simulator:** 200 apps, 600 requests/s, 10 minutes. Default 50 ops/s for every app (nobody near it); 20 apps (10%) at 0.5 ops/s, burst 1, mode `reject`, each sending about 4 requests/s. 359,980 requests. The 20 limited apps: 49,023 requests, 43,120 refused (88.0%), p50 1.0 ms. The other 180: 310,957 requests, **0 errors**, p50 6.9 ms, p99 16.9 ms. The proxy's refusal count equalled the simulator's error count for every one of the 20 apps. A limit of 0.5 ops/s over 600 s plus a burst of 1 allows 301 commands; each limited app was admitted at most 282. On the t3.micro: proxy CPU 21.6% of a core (max 23.9%), 70.6 MB, the same as before throttling.
* **Driver behaviour on a refusal** (`tests/driver-check`: a refused `insert`, `find`, `update`, `aggregate` and `count`, counting how many times the proxy saw the request): with the labels `SystemOverloadedError` and `RetryableError`, pymongo 4.20, Node.js 7.10 and mongosh 2.9.2 make 3 tries and the error reaches the app after about 0.5 s; with `SystemOverloadedError` alone every driver measured (pymongo 4.9 and 4.20, Node.js 6.8 and 7.10, mongosh, Go 1.14) makes one try and raises the error, writes included. With `NoWritesPerformed`, the Go driver 1.14 reports a refused insert as a success (10 inserts, 2 stored). That is why the refusal carries `SystemOverloadedError` only (decision D4 of the plan).
* **Transactions:** if the first statement of a transaction is refused, the app's later `abortTransaction` returns code 251 `NoSuchTransaction` (1,646 times in the 300-app run below). The limiter never refuses commit or abort; the error follows from refusing the first statement.

## Telemetry

* **Cost per request** (benchmarks): 18 ns at level `counts`, 55 ns at `latency`, 4 ns when off, no allocations; 441 ns worst case with 12 threads on one app.
* **Documents per write batch and `getMore`** (Atlas, through EC2): 500 plus 1,200 documents in two `insertMany` calls, an `updateMany`, a bulk write and a `deleteMany`: the proxy reported `insert` 1,700 documents in 2 commands, `update` 4 in 2, `delete` 3 in 2, equal to the driver's own command monitor. Reading collections of 42,000 to 100,000 documents with batch sizes of 500 to 5,000 and 8 cursors at once: the proxy counted 11 `find`, 1 `aggregate` and 476 `getMore`, exactly what the driver counted, 0 errors, every cursor read to the end; reply bytes within 0.02% (message framing).
* **Accuracy against the simulator** (30 apps, 90 s, local MongoDB, 42,480 requests): per command the proxy matched the simulator exactly (`aggregate` 4,680, `insert` 8,280, `update` 6,480, `findAndModify` 180, `find` 21,270). The proxy's total was higher because it also saw the drivers' own traffic: heartbeats 403 (0.9%), `ping` and `endSessions` 60, the simulator's own check 30, and 180 `abortTransaction` that the simulator counted as one failed request. On EC2 (200 apps, 10 minutes) the excess was 2.5% to 5%. The class `handshake` and the field `operations` now separate that traffic; `operations` equals what the apps sent, command by command. The check of 0.3 ms extra p99 at 2,400 requests per second was not made.
* **Sizing, local** (300 client connections, mixed reads and writes, no TLS): about 0.45 of a core and 62 MB at 2,400 requests/s; 1.1 cores at 9,000 requests/s. Eight concurrent scans of a 300 MB collection with 16 MB batches took the process to 290 MB: memory follows the number of large replies in flight.

## Listener hardening and logins

Tested with unit tests and integration tests against a local MongoDB 8.0 (logins, database rules, TLS, client certificates, limits and timeouts; `go test -race` green three times in a row), and with `mongosh` 2.9.2 against the compiled binary (SCRAM logins, refusals, TLS, client certificates). Cost on a laptop with a local MongoDB, 16 workers, 30,000 requests: median 19.0k requests/s, the same as without the branch, p50 about 0.8 ms; the database-policy check costs 166 ns (12 ns when the last allowed database is remembered); classifying a request 0.34 µs; the two deadline calls 0.17 µs (which is why deadlines are armed only above 4 KiB); a TLS handshake 0.5 ms for both sides. Nothing was measured on the t3.micro. Found and fixed while building: a handshake before login was counted for the claimed `appName`; the steps of a successful login were counted as errors; go-getter's shared state raced when two polls overlapped.

## Pool-size experiment (2026-12-12)

800 requests/s to cluster 1 through the proxy, 5 minutes per level, pool 100, 200, 300 and 100 again, proxy restarted before each.

| | pool 100 | pool 200 | pool 300 | pool 100 again |
|---|---|---|---|---|
| Latency p50 / p95 / p99 (ms) | 280 / 2,613 / 4,526 | 16 / 716 / 1,910 | 15 / 716 / 1,986 | 118 / 1,632 / 2,613 |
| Average wait for an Atlas connection (ms) | 634 | 15 | 13 | 202 |
| Apps with at least one error | 79 | 14 | 14 | 16 |
| Atlas connections in total (median) | 291 | 365 | 349 | 291 |
| Proxy CPU (mean of one core) | 22.7% | 22.8% | 22.7% | 22.8% |

At 800 requests/s a pool of 100 is a bottleneck; 200 is enough and 300 changes nothing; a larger pool did not raise the time at Atlas (108 to 113 ms), the documents examined, or the proxy's CPU; the cost is about 75 more Atlas connections. About 0.3% of requests still hit the 5 s limit with every size: 62% of them from three large apps without indexes, which is Atlas work. A repeat of the same setting varied a lot (p50 280 ms against 118 ms), so the size of the gain at 100 is not a number to quote. Recommendation (not applied): `maxPoolSize=200`. Limits: one run per level, cluster 1 only, CPU credits not read.

## Write-load test (2026-12-12)

`tests/load/writeload`: an open-loop generator (500 workers, `insertOne` 85% and `updateOne` 15%, 300-byte documents, retryable writes off), two instances at once, one per cluster, 2 minutes per level after a ramp, at 1,500, 2,000, 2,500 and 3,000 operations per second per app, that is 3,000 to 6,000 into the proxy. Tuned for the test and reverted: `maxPoolSize=400&minPoolSize=100`, `-statsd off`, the test apps exempt from the default limit.

| | 3,000 | 4,000 | 5,000 | 6,000 per second into the proxy |
|---|---|---|---|---|
| Errors, dropped | 0, 0 | 0, 0 | 0, 0 | 0, 0 |
| App latency p50 / p99 (ms), cluster 1 | 3.6 / 10.1 | 4.1 / 14.1 | 4.5 / 97.0 | 5.1 / 15.8 |
| Proxy: wait for a pooled connection (ms) | 0.13 | 0.21 | 0.39 | 0.30 |
| Proxy process CPU (of one core) | 53% | 64% | 79% | 91% |
| Proxy host busy (mean, max), steal max | 22%, 41%; 19% | 23%, 43%; 18% | 36%, 82%; 40% | 56%, 60%; 5% |
| Proxy memory | 52 MB | 57 MB | 62 MB | 66 MB |

Every operation was acknowledged at the target rate (1,080,064 per app over the four levels), the proxy's `operations` equalled the apps' counts exactly, neither cluster showed strain (queued writers at most 3). The proxy adds 0.2 to 0.6 ms to the time at Atlas. CPU grows linearly, about 150 to 175 µs per operation, so the t3.micro would run out at roughly 9,000 to 10,000 operations per second (reasoned from the slope). At 5,000 per second a 6-second stall (host 82% busy, 40% steal) pushed p99 to 150 to 300 ms on both apps without an error; the burstable instance is the next limit and its CPU credits could not be read. Unexplained: the cache in use on cluster 1 fell from 6.0 GB to 0.4 GB between two levels with no error or topology change. Limits: writes only, fresh collections with the `_id` index only, 2 minutes per level, no untuned baseline.

## Monitoring setup and 300 apps (2026-12-13)

Prometheus and Grafana were installed on the simulator host (the dashboard files are kept outside this repository), the proxy's admin listener moved to the private address behind a bearer token, and each Atlas URI given a `label=` (without one every series has an empty `cluster`). 300 apps (app-0301 to app-0600) for 5 minutes at 563 requests/s to cluster 1, with a second simulator instance at 78 requests/s to cluster 2, and throttling enforcing: 30 apps in mode `reject` at 1 op/s, 15 in mode `delay` at 1.5 ops/s (300 ms), default 50 ops/s. They send about 3 ops/s.

* **Run:** cluster 1 168,843 requests, 22,140 errors (13.11%), 0 dropped; cluster 2 23,368 requests, 43 errors. Proxy host 147 MB, 14% of a core on average, load 0.07, one expected warning in the log.
* **Dashboard checks:** every query of the 52-panel dashboard was sent through Grafana's own query API: 51 panels returned data, 0 query errors; the one empty panel ("Would be refused/s") counts observe-mode decisions and the limiter was enforcing. The dashboard was also opened in a headless browser. `proxy/dashboard/validate.py` repeats the API check.
* **Dashboard against the truth:** the limiter's `rejected` counter for cluster 1 over the run was 22,140, equal to the simulator's error count and to the code 463 count. The apps that were refused or delayed were exactly the 45 limited ones, none outside and none missing; each reject-tier app was refused 566 to 573 times and admitted 1.1 to 1.3 ops/s. Prometheus counted 3.5% more operations than the simulator (the proxy counts commit, abort and the statements inside transactions as commands) and 1,646 more errors, all code 251 (see Throttling).
* **Cost:** one scrape of `/metrics` takes 0.08 to 1.2 s and carries about 50,000 samples for 300 apps; Prometheus used about 1 GB with about 200,000 series (the proxy keeps every app it has ever seen).
* **Not shown:** the "primary or secondary" panel has only `primary`, because none of apps 301 to 600 use secondary reads.

## Two proxies behind a driver seed list (2026-12-14)

**Setup.** A second proxy instance (proxy 2, a t3.micro with an Elastic IP, same binary, environment and limits as proxy 1) and HAProxy 3.0.31 (`mode tcp`, `leastconn`, health check on `/healthz`) on a third t3.micro, all in one VPC. Apps (the tools below) either list both proxies in the connection string (`mongodb://10.0.19.11:27016,10.0.17.165:27016/`, the *seed list*) or go through HAProxy. Tools: `tests/load/lbcheck` (25 transactions and 25 cursors, a soak mode, and a mode that opens many long operations and then lets a proxy die) and the compatibility suite. Raw outputs are in `test-engine/results/ec2-two-proxy-seedlist/`.

### Through HAProxy: cursors that read from a secondary fail

25 transactions (insert, update, read your own write, commit, verified from outside): 25 passed. 25 cursors of 500 documents in batches of 10 (49 `getMore` each) on the primary: 25 passed. The same cursors with `secondaryPreferred`: **7 passed, 18 failed with `CursorNotFound`**. Both proxies served the app (1,281 and 799 operations). The cause is in the proxy: it keeps the pin of a cursor (which Atlas member holds it) in memory per instance, and a `getMore` that reaches the other instance on a new connection is sent to any secondary. Transactions and primary cursors survive because the primary holds the state. The decision that follows (a seed list, no load balancer) is in the [design notes](design-notes.md#several-proxy-instances).

### Through the seed list

* **5 minutes, one proxy killed at 3:01 (SIGKILL, no restart).** One transaction per second and a primary and a secondary cursor every 3 seconds: 300 transactions, 100 and 100 cursors, **0 failures**; one transaction was retried by the driver's callback API. The slowest operation in the kill window was 204 ms (usually 35 to 70 ms). Before the kill the two proxies counted 51% and 49% of the operations; after it the survivor counted all of them (its rate doubled) with no errors or throttling.
* **Many long operations open while a proxy is killed** (40 cursors of 1,000 documents read over about 50 s, 20 transactions through the callback API and 20 with manual commit, 12 statements 4 s apart, and a short insert and read every 250 ms; the proxy is killed 25 s in). The control run without a kill: 40, 20 and 20 completed, 211 short operations, 0 failures. With the kill:

  | | completed | failed | how it failed |
  |---|---|---|---|
  | Cursors | 24 of 40 | 16 | connection lost at once (the cursors on the dead proxy; a cursor cannot move to another proxy) |
  | Transactions, callback API | 20 of 20 | 0 | 9 of them were retried by the driver and committed |
  | Transactions, manual commit | 8 of 20 | 12 | server selection timeout 16 to 19 s after the kill, labelled `TransientTransactionError` (the transaction is pinned to the dead proxy and waits for it before it fails; the whole transaction can be retried) |
  | Short operations | 401 of 401 | 0 | |

  An earlier run of the same test was discarded: the transactions created their collection at the same moment and failed with `WriteConflict` (code 112) in the control run too; the test now creates it first.
* **A proxy comes back.** Proxy 1 was killed, 61 s later started again (active 3 s after the start): the first operations reached it within 5 to 8 s, and over the next 65 s it took about 42% of the traffic while its pool to Atlas filled. A 3-minute soak across the kill and the restart: 360 transactions, 90 and 90 cursors, 0 failures.
* **Compatibility suite (157 cases) on Atlas 8.0.40, through the seed list:** 155 passed, 1 known difference (I07, a secondary read needs a second member in the comparison), **1 failed: B32** (unacknowledged writes). Cause: a `w:0` insert and a `w:0` update in a row can take two instances and arrive in either order, so the update finds nothing. B32 failed in 5 of 8 runs through the seed list and in 0 of 16 runs through either proxy alone. It is how two `mongos` behave and not a defect of the proxy.

Not tested: drivers other than Go with a seed list (the Node.js, Python and Java drivers pin cursors and transactions the same way in their specifications), HAProxy with stickiness, Kubernetes.

### Two simulators, 800 and 400 requests per second, tallied against Prometheus and Grafana

Apps 1 to 300 at 800 requests/s to cluster 1 and apps 200 to 500 at 400 requests/s to cluster 2, two `simengine` processes on the simulator host, both through the seed list, 5 minutes after a 2-minute warm-up at a quarter of the rate (pools and caches) and a pause; both proxies enforced nothing (observe mode, limit 100 ops/s per app, from the metadata store).

* **A first attempt without the warm-up was aborted by the simulator's guard after 74 s** (53% and 99% errors, medians of 4 to 6 s): with cold client pools (the simulator opens 10 connections per second) and cold caches the first seconds timed out. Warm-ups are part of the method.
* **Result.** Apps 1 to 300 on cluster 1: 239,796 requests (799.3/s), 2,719 errors (1.13%, all timeouts), median 138 ms, p95 1,986 ms, p99 5,294 ms. Apps 200 to 500 on cluster 2 (368 app entries): 119,942 requests (399.8/s), **0 errors**, median 4.0 ms, p95 31 ms, p99 133 ms. 0 requests were dropped; the simulator skipped 72 and 18 that it could not schedule.
* **The slow part is Atlas cluster 1, not the proxies.** From the proxy's histograms over the run: cluster 1 upstream (time on the Atlas connection) median 124 ms and p95 2,078 ms, wait for a pooled connection p95 123 ms; cluster 2 upstream median 3 ms. The same 300 apps at 800 requests/s straight to cluster 1, without a proxy, were stopped by the guard after 2.5 minutes (34.7% errors, p95 6.2 s): the workload of apps 1 to 300 (it includes unindexed queries) is more than cluster 1 takes at that rate, and the proxies' bounded pools made it better, not worse.
* **Tally (counter at the end of the run minus counter at the start, per app and cluster, both proxies summed):**

  | | simulator requests | operations counted by the proxies | difference |
  |---|---|---|---|
  | cluster 1, 300 apps | 239,796 | 241,639 | +1,843 (+0.77%) |
  | cluster 2, 368 apps | 119,942 | 123,831 | +3,889 (+3.24%) |
  | errors | 2,719 / 0 | 2,721 / 0 | +2 |

  The proxy splits traffic 50.1% and 49.9% (183,276 and 182,328 operations). The difference is explained by commands that are not simulator requests: 668 `ping` and 669 `endSessions` (one each per app and pool), 1,971 `commitTransaction` and 1 `abortTransaction`, 134 operations of apps that the simulator did not run, and the statements inside transactions (about 2,300). Of the 622 apps without transactions, 603 are within 4 operations of the simulator (the `ping` and `endSessions`) and 19 differ by 9 to 102: those apps have an API that sends two commands for one request (for example 38 `delete` commands on top of 412 requests for app-0275 on cluster 2); this was read from the command counts and not checked in the simulator's code. Per app: median ratio 1.003 (operations without commit and abort over requests), minimum 0.999, 53 of the 668 pairs more than 5% apart, all of them transactional.
* **Grafana.** Asked through Grafana's own query API, the counter difference per app and cluster equals the proxies' exact count for **all 668 app and cluster pairs** (300 and 368), and the two clusters' totals equal. Grafana's `increase()` over the window gave 4.47% more for every app (extrapolation to the window's edges; the dashboard's "All apps" table uses it, see the plan). The dashboard's 52 queries for the run window: 37 panels with data, 14 empty and 1 empty by design: the throttling panels (nothing was refused in observe mode) and the error and throttle panels of the one app chosen for the "One app" row (it had no errors). A screenshot of the dashboard for the run window is in the results folder.
* **Admin scrape with about 670 apps:** about 106,700 samples per scrape, 0.21 to 0.27 s, every 10 s from each proxy; the proxy's resident memory after the runs was 168 MB.

## Settings and users in a metadata store, reload, apps with several databases (2026-12-14)

Built on the branch `dynamic-config-store` (C3, C1, C2). **Unit and integration tests:** policy (database map, cross-database stages between an app's own databases, unknown stages, a cached answer dropped when the map changes), the store (merge of the default and the proxy's document, disabled users, numbers stored as doubles, a refused set keeps the previous one, the cache file and a start while the store is down), the configuration (a set with one bad part changes nothing, reload reads the files at once), the admin route (token, POST only, 404 without a reload function) and an integration test through the proxy to a real `mongod` (an assigned database is usable at once on an open connection, `$merge` into it works, another app's database and `admin` are refused, and the assignment taken away is refused on the same connection). All of `go test ./...` passes.

**On EC2 against the metadata cluster** (database `proxy_meta`, 500 users and the settings documents `default`, `proxy-1` and `proxy-2`, filled with `proxy/cmd/metaseed`), both proxies running the branch:

* Both proxies read the store at start (`/status` shows versions, users and the set's fingerprint). A change of the `default` document was in force on proxy 1 at once with `POST /reload` and on proxy 2 at its next poll (30 s later with a 1-minute poll); `SIGHUP` read the store at once too. `GET /reload` gave 405 and a wrong token 401.
* A set with a misspelled setting (`throtle`) and a set with a negative rate were each refused as a whole (HTTP 500, `last_error` in `/status`), and the previous settings stayed in force.
* A start while the store cannot be read started with the cache file (mode 0600, written when the set changes); without a cache the proxy refuses to start. The fallback waits 10 s for the driver's server selection.
* A temporary proxy with `-auth-metadata-users -enforce-db` on another port: app-0001 logged in with the password hashed in the store and ran 5 transactions and 5 + 5 cursors in its database; the same user on another app's database was refused; a wrong password could not log in; `app_0001_reports` was refused until it was assigned to app-0001 in the settings (read on demand), then worked, was refused for app-0002, and was refused again once the map was emptied; disabling app-0003 in the store stopped its next login and left app-0004 untouched; enabling it again restored it.

**Found by these tests, and fixed:** a whole number stored as a double (the shell and Compass store 100 as 100.0) was refused by the integer fields of the throttle setup (read as an integer now); `-statsd off` with an Atlas URI that has a `label=` panicked at start (the nil client reached `StatsdWithTags`; it exists on `main` and is fixed on the branch).

## What each feature costs on the proxy host (2026-12-14)

B9. One proxy instance (proxy 2, t3.micro, 2 vCPU burstable) as a transient unit, the same open-loop load from the simulator host for every configuration: **4,000 operations per second for 90 seconds** after a 15-second ramp (51% `insertOne`, 9% `updateOne`, 40% `findOne` by `_id`, 400 workers, 300-byte documents), to cluster 2. The proxy's CPU time is read from `/proc` over 50 seconds of the steady phase. `tests/load/featurecost`, raw results in the results folder. Every run completed at the target rate with 0 errors and 0 dropped operations.

| Configuration | client p50 / p95 / p99 (ms) | proxy CPU, µs per operation | proxy CPU, share of one core | resident memory |
|---|---|---|---|---|
| Direct to Atlas (no proxy) | 4.1 / 5.7 / 8.0 | | | |
| Proxy, everything off | 5.1 / 10.1 / 97 | 166.9 | 66.7% | 36 MB |
| Telemetry, counts | 5.1 / 8.0 / 19.8 | 167.5 | 66.9% | 29 MB |
| Telemetry, latency | 5.1 / 8.0 / 15.8 | 168.5 | 67.4% | 29 MB |
| Telemetry, requests (records and a 1% sample to NDJSON) | 5.1 / 9.0 / 35 | 171.4 | 68.5% | 32 MB |
| Throttling, observe | 5.1 / 10.1 / 19.8 | 168.9 | 67.6% | 30 MB |
| Throttling, enforce (a limit never reached) | 5.1 / 9.0 / 39 | 171.8 | 68.8% | 36 MB |
| Telemetry latency + throttling observe (the usual setting) | 5.1 / 9.0 / 55 | 173.4 | 69.3% | 37 MB |
| SCRAM logins | 5.1 / 8.0 / 19.8 | 168.4 | 67.3% | 27 MB |
| Logins + database rules (`-enforce-db`) | 5.1 / 9.0 / 27.9 | 170.9 | 68.3% | 27 MB |
| TLS | 5.1 / 9.0 / 55 | 170.5 | 68.2% | 32 MB |
| TLS + client certificate | 5.1 / 9.0 / 62 | 172.8 | 69.0% | 29 MB |
| Reads with `secondaryPreferred`, routed to secondaries | 4.6 / 7.2 / 12.6 | 167.1 | 66.8% | 29 MB |
| The same reads forced to the primary | 5.1 / 11.3 / 55 | 170.5 | 68.2% | 36 MB |
| **Proxy, everything off, repeated** | 5.1 / 8.0 / 17.7 | **170.3** | 68.1% | 32 MB |

* **Per operation, nothing separates the features from the noise.** The two identical baseline runs differ by 3.4 µs (2%); every feature is between 167.1 and 173.4 µs, at most +4% of the first baseline and +2% of the second. The most expensive in this table is the usual production setting (telemetry latency with throttling in observe mode): about 3 to 6 µs per operation, 2 to 4%. Telemetry level, observe against enforce, the database rules, TLS record encryption and client certificates are each at most a few microseconds per operation.
* **The proxy's own cost is the 167 µs per operation** (about 2/3 of one core at 4,000 operations per second, which is the first limit of a t3.micro; earlier write-only runs showed 150 to 175 µs and a stall at 5,000 per second) and about 1 ms added at the median against going straight to Atlas (5.1 against 4.1 ms). The p99 is noisy: 97 ms and 18 ms in the two runs of the same configuration, so no p99 difference between features means anything.
* **Routing reads to secondaries** moved the median from 5.1 to 4.6 ms and the p95 from 11.3 to 7.2 ms (the reads leave the primary that also takes the writes); its proxy CPU is the same.
* **New connections are where the features cost** (`connchurn`: 100 client connects per second, each a pooled connection and the driver's monitoring connection, then a ping and a disconnect; CPU of the proxy per connect cycle after subtracting the idle process):

  | | per connect cycle (two connections) | against plain |
  |---|---|---|
  | Plain | 1.23 ms | |
  | SCRAM login | 1.47 ms | +0.24 ms |
  | TLS (RSA 2048 server certificate) | 6.34 ms | +5.1 ms, about 2.5 ms per handshake |
  | TLS + client certificate | 6.75 ms | +5.5 ms |
  | TLS + login | 6.51 ms | +5.3 ms |

  At 100 new connections per second TLS costs 63% of a core on this host, a login 15%. The 300 apps open their pools once and keep them, so the cost shows at a restart of the proxy or of the apps: 2,000 connections with TLS is about 6 seconds of one core.
* **The admin scrape** (the cost of `/metrics` with about 670 apps, from the tally run): about 106,700 samples and 0.21 to 0.27 s per scrape, every 10 s from each proxy: at most 2 to 3% of a core per proxy.
* **Limits of this measurement:** one cluster, one document size, writes and reads by `_id` only (no scans or aggregations), the proxy's own CPU credits not readable (steal was 0.1 to 1.3%, so the host was not throttled), 90 seconds per configuration, one run per configuration (the repeated baseline is the only estimate of the noise), the host's "busy" figure varied between 19% and 57% from one configuration to the next without a pattern that I could explain, and is not used here.

## Not tested

MongoDB 9 (servers up to 8.0.40 were used) and the driver versions that support it; how Java drivers react to a refusal (`tests/driver-check` has probes for Node.js, Python and mongosh only); ODMs; the p99 overhead target; a 24-hour soak; failover on Atlas (the step-down test ran on the local replica set); the proxy's CPU credit balance; load on the Atlas secondaries; a seed list with the Node.js, Python and Java drivers (only the Go driver was run); HAProxy with source-IP stickiness; Kubernetes; throttling with enforced limits across two instances; more than 500 apps on two instances at once; features measured together on the proxy host beyond the usual production setting; the cost of a metadata store that is slow or large (500 users were read in well under a second).
