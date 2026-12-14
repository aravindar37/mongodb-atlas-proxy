# writeload

A small app that writes to MongoDB at a fixed rate with high concurrency. It loads the proxy (or a cluster) without the simulation engine.

- 100% writes: `insertOne` (85% by default) and `updateOne` by `_id` (15%), one request per operation, documents of about 300 bytes.
- **Open loop**: a scheduler releases operations on a timetable (a 5 ms tick), whatever the state of the earlier ones. A target that cannot keep up shows as latency (`svc`: send to reply; `lag`: scheduled to sent), errors, and `dropped` operations (the queue of waiting operations is full), and not as a lower offered rate.
- Concurrency is `-workers` (default 400), which is also the size of the client's connection pool.
- It rises from 20% to 100% of the target over `-ramp`, then holds the target for `-duration`. The summary covers the steady phase only.
- **A guard** stops it (exit code 3) when more than `-stop-error-rate` (5%) of the operations fail, or fewer than `-stop-min-ratio` (50%) of the target is acknowledged, for `-stop-windows` (5) one-second windows in a row. `-stop-file` (exit 4) lets a script stop it; SIGINT does too.
- It samples `serverStatus` of the target every 5 seconds with a second small client (`<app>-monitor`): write rates, connections, queues and the cache (`target_samples.csv`).
- Retryable writes are off by default, so that a failure is visible and one operation is one request.

```bash
go build -o writeload ./tests/load/writeload
./writeload -uri 'mongodb://proxy-host:27016/' -app writer-c1 -tps 1500 -duration 2m -ramp 15s -workers 500 -coll events1500 -out out/c1
./writeload -uri 'mongodb://proxy-host:27016/' -coll events1500 -cleanup   # drops writeload.events1500
```

Output in `-out`: `windows.csv` (one row per second), `summary.json`, `target_samples.csv`.
