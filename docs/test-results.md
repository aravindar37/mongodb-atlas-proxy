# Tests and results

What was tested, how, and what came out, as of 2026-12-13. The usage of the proxy is in the [README](../README.md); this page is the record of the evidence behind its claims. Load runs used the load simulator (`simengine`, with 600 apps defined) and the tools in `tools/`. The raw data of the EC2 runs (per-second CSVs, the proxy's status and telemetry files, scenarios) is kept with the simulator's results and is not in this repository; each section says what it was run with.

**Contents:** [Test environment](#test-environment) · [Automated tests](#automated-tests) · [Compatibility suite](#compatibility-suite-157-cases) · [Driver matrix](#driver-matrix) · [Secondary reads](#secondary-reads) · [Throttling](#throttling) · [Telemetry](#telemetry) · [Listener hardening and logins](#listener-hardening-and-logins) · [Pool size](#pool-size-experiment-2026-12-12) · [Write load](#write-load-test-2026-12-12) · [Monitoring and 300 apps](#monitoring-setup-and-300-apps-2026-12-13) · [Not tested](#not-tested)

## Test environment

| | |
|---|---|
| Atlas | Two clusters in ap-south-1 (cluster 1 M40, cluster 2 M30), MongoDB 8.0.40 |
| Proxy host | EC2 t3.micro (2 vCPU burstable, 1 GB), listeners on the private address: 27016 to cluster 1, 27026 to cluster 2 |
| Simulator host | EC2 c6i.2xlarge: the simulator (`simengine`, up to 600 apps), `tools/writeload`, Prometheus 3.16.0 and Grafana 13.3.3 |
| Local | A laptop with Docker: three standalone servers for the unit tests, a three-node replica set (`tools/replicaset`) for routing and failover tests, and `tools/driver-matrix` |

## Automated tests

`make test` runs the unit and integration tests (about 206 tests) with `-race`. CI runs tests, lint, `govulncheck`, a job with a three-node replica set, and Salus (Salus fails: its bundled Go cannot read `go 1.26.0`). The replica-set tests (`tools/replicaset`) cover reads served by secondaries, tag sets, cursors with `batchSize=1`, `primaryPreferred` with no primary, and a step-down. The tests that need `mongo1/2/3` use `upstreamURI()`, which is `localhost` on a laptop and `mongo1` in CI (a test that used `localhost` failed in CI until 2026-12-13). `TestProxyWithDynamicConfig` fails very rarely (about 1 run in 60, also with upstream's code). Verified by running the compiled tests in a container on a network with `mongo1/2/3` and `CI=true`.

## Compatibility suite (157 cases)

[mongo-api-compatibility-test](../mongo-api-compatibility-test/README.md) runs the same driver calls directly and through the proxy and compares answers, errors and state.

* On Atlas 8.0.40 (last run, before the driver upgrade and secondary reads): 156 identical, 1 known difference (I07, a secondary read that needs a second member).
* Against the branch with listener hardening, on a local single-node replica set: 155 passed, 2 skipped (I02 and I07 need a second member), none failed, with default settings and with TLS and SCRAM login.
* It found two gaps that were fixed on 2026-12-11: the proxy reported a fixed wire version 8 (snapshot sessions refused), and clients with the Stable API failed because the proxy forwarded `hello` over a connection that had already done its handshake.

## Driver matrix

[tools/driver-matrix](../tools/driver-matrix/README.md): one battery of 39 checks (CRUD, bulk writes, cursors, transactions, retryable writes by failpoint, change streams, GridFS, 10 MB documents, 32 concurrent workers, secondary reads, URI options, logins, TLS, options that must be refused) with 56 driver versions on MongoDB 8.0.40, through the proxy and, as a control, straight to the replica set; a failure counts against the proxy only if the control passes. Eleven of the drivers also ran on 4.4.30, 5.0.33, 6.0.28 and 7.0.50 with the same results (only `serverApi` fails on 4.4, with and without the proxy). The compatible and incompatible versions are in the README's [Driver and server compatibility](../README.md#driver-and-server-compatibility); every check and failure is in `tools/driver-matrix/results/matrix.md`.

| Finding | Versions | Cause |
|---|---|---|
| Throws on `bulkWrite` and on `getMore` of a batched aggregate | Node.js 3.5.0 to 3.5.11 (Mongoose 5.9.x) | The proxy's own `hello` reply has no `$clusterTime`; the driver reads it from there. A patched copy of 3.5.9 and a real `mongos` pass. |
| Cannot log in when logins are required | Java 3.11.3 and 3.12.14 | They send `buildInfo` before login; the proxy answers error 13. |
| "Malformed authentication command" | Java 4.0.5 | The SCRAM exchange differs from what `auth/sasl.go` accepts (not analysed). |

The three findings are outside the drivers the apps use (Node.js, Python or Java versions that support MongoDB 8 and 9; plan decision D11), so they are recorded and not planned for. Documented refusals were confirmed with every driver (`replicaSet=`, SCRAM-SHA-1, no client certificate; `loadBalanced=true` is refused by new drivers and ignored by old ones); `compressors=` is accepted with no effect. pymongo 3.6.1 cannot talk to servers 5.1 and later, with or without the proxy; Ruby 2.14 sends no `$readPreference` for `secondaryPreferred`. The 157-case suite was not rerun on 6.0 and 7.0 and the shells ran on 8.0 only.

## Secondary reads

* **Local three-node replica set** (`tools/replicaset`): a `secondary` read ran only on secondaries (checked from each node's counters), tags chose the tagged node, a cursor opened on a secondary finished there with `batchSize=1`, `primaryPreferred` was served by a secondary while there was no primary, and 2,000 writes through a step-down failed none. Routing costs 0.16 µs for a read without a preference and 0.3 to 0.4 µs with one (benchmark).
* **Atlas, through the simulator:** 200 apps, 600 requests/s, 5 minutes, cluster 1. 20 apps with `readPreference=secondaryPreferred` in the connection string and 20 with it on single operations. 180,003 requests, 0 errors, p50 3.3 ms, p95 33.6 ms, p99 68.1 ms. Reads served by a secondary: 97% of the reads of the 20 URL apps, 25% of the 20 per-operation apps (10% to 57% depending on how many endpoints qualify), **0%** of the other 160 apps. Overall 8.3% of requests and 14% of all reads were served by secondaries. The tail latency of the apps that use secondaries was no worse and probably lower than the same apps on the primary only (one pair of runs).
* **Not measured:** load and lag on the Atlas secondaries (the collector samples only the primary; no Atlas Admin API access), stale reads, connections to the secondaries. MongoDB's mirrored reads (1% sample to secondaries) can make a few reads appear on a secondary even with the flag off; Atlas's setting was not checked.

## Throttling

* **Atlas, through the simulator:** 200 apps, 600 requests/s, 10 minutes. Default 50 ops/s for every app (nobody near it); 20 apps (10%) at 0.5 ops/s, burst 1, mode `reject`, each sending about 4 requests/s. 359,980 requests. The 20 limited apps: 49,023 requests, 43,120 refused (88.0%), p50 1.0 ms. The other 180: 310,957 requests, **0 errors**, p50 6.9 ms, p99 16.9 ms. The proxy's refusal count equalled the simulator's error count for every one of the 20 apps. A limit of 0.5 ops/s over 600 s plus a burst of 1 allows 301 commands; each limited app was admitted at most 282. On the t3.micro: proxy CPU 21.6% of a core (max 23.9%), 70.6 MB, the same as before throttling.
* **Driver behaviour on a refusal** (`tools/driver-check`: a refused `insert`, `find`, `update`, `aggregate` and `count`, counting how many times the proxy saw the request): with the labels `SystemOverloadedError` and `RetryableError`, pymongo 4.20, Node.js 7.10 and mongosh 2.9.2 make 3 tries and the error reaches the app after about 0.5 s; with `SystemOverloadedError` alone every driver measured (pymongo 4.9 and 4.20, Node.js 6.8 and 7.10, mongosh, Go 1.14) makes one try and raises the error, writes included. With `NoWritesPerformed`, the Go driver 1.14 reports a refused insert as a success (10 inserts, 2 stored). That is why the refusal carries `SystemOverloadedError` only (decision D4 of the plan).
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

`tools/writeload`: an open-loop generator (500 workers, `insertOne` 85% and `updateOne` 15%, 300-byte documents, retryable writes off), two instances at once, one per cluster, 2 minutes per level after a ramp, at 1,500, 2,000, 2,500 and 3,000 operations per second per app, that is 3,000 to 6,000 into the proxy. Tuned for the test and reverted: `maxPoolSize=400&minPoolSize=100`, `-statsd off`, the test apps exempt from the default limit.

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

Prometheus and Grafana were installed on the simulator host (`tools/dashboard`), the proxy's admin listener moved to the private address behind a bearer token, and each Atlas URI given a `label=` (without one every series has an empty `cluster`). 300 apps (app-0301 to app-0600) for 5 minutes at 563 requests/s to cluster 1, with a second simulator instance at 78 requests/s to cluster 2, and throttling enforcing: 30 apps in mode `reject` at 1 op/s, 15 in mode `delay` at 1.5 ops/s (300 ms), default 50 ops/s. They send about 3 ops/s.

* **Run:** cluster 1 168,843 requests, 22,140 errors (13.11%), 0 dropped; cluster 2 23,368 requests, 43 errors. Proxy host 147 MB, 14% of a core on average, load 0.07, one expected warning in the log.
* **Dashboard checks:** every query of the 52-panel dashboard was sent through Grafana's own query API: 51 panels returned data, 0 query errors; the one empty panel ("Would be refused/s") counts observe-mode decisions and the limiter was enforcing. The dashboard was also opened in a headless browser. `tools/dashboard/validate.py` repeats the API check.
* **Dashboard against the truth:** the limiter's `rejected` counter for cluster 1 over the run was 22,140, equal to the simulator's error count and to the code 463 count. The apps that were refused or delayed were exactly the 45 limited ones, none outside and none missing; each reject-tier app was refused 566 to 573 times and admitted 1.1 to 1.3 ops/s. Prometheus counted 3.5% more operations than the simulator (the proxy counts commit, abort and the statements inside transactions as commands) and 1,646 more errors, all code 251 (see Throttling).
* **Cost:** one scrape of `/metrics` takes 0.08 to 1.2 s and carries about 50,000 samples for 300 apps; Prometheus used about 1 GB with about 200,000 series (the proxy keeps every app it has ever seen).
* **Not shown:** the "primary or secondary" panel has only `primary`, because none of apps 301 to 600 use secondary reads.

## Not tested

MongoDB 9 (servers up to 8.0.40 were used) and the driver versions that support it; how Java drivers react to a refusal (`tools/driver-check` has probes for Node.js, Python and mongosh only); ODMs; the suite on Atlas with the current build; the p99 overhead target; the proxy under enforced authentication and TLS on EC2; more than one proxy instance; a 24-hour soak; failover on Atlas (the step-down test ran on the local replica set); the proxy's CPU credit balance; load on the Atlas secondaries.
