# Dashboard: Prometheus and Grafana for the proxy

A Grafana dashboard of the proxy's own metrics (`/metrics` of the admin listener): requests, errors, latency, throttling and the
apps, per cluster and per app. Prometheus and Grafana run on one host; the proxy host gets no new software.

```
proxy host (10.0.19.11)                         dashboard host (the simulator host in the test setup)
 mongodb-atlas-proxy                             Prometheus  127.0.0.1:9090   scrapes every 10 s, keeps 15 days
   -admin 10.0.19.11:9100 -admin-token ...  <--- (bearer token from /etc/prometheus/proxy-token)
                                                 Grafana     127.0.0.1:3000   dashboard "MongoDB Atlas Proxy: clusters and apps"
```

## Set it up

1. **The proxy.** Start it with `-admin <private address>:9100 -admin-token "${ADMIN_TOKEN}"` (the token in the service's
   environment file, not in the command line) and let the security group allow port 9100 from the dashboard host only. The admin
   listener has no other protection than the token and has no TLS; keep it on a private network. Give every Atlas URI a
   `label=` (for example `mongodb+srv://.../?label=cluster-1`): without it every series has an empty `cluster` and the clusters
   cannot be told apart.
2. **The dashboard host**, as root, with the same token in `/etc/prometheus/proxy-token`:

   ```
   sudo install -d /etc/prometheus && sudo install -m 0640 /path/to/token /etc/prometheus/proxy-token
   sudo PROXY_ADMIN=10.0.19.11:9100 ./install-sim-host.sh
   ```

   It installs Prometheus (checks the checksum of the download) and Grafana OSS (checks the checksum of the RPM), puts both on
   `127.0.0.1`, writes a random Grafana admin password to `/etc/grafana/admin-password` (root only), and provisions the data
   source and the dashboard. Versions are set at the top of the script.
3. **Open it** through an SSH tunnel: `ssh -L 3000:127.0.0.1:3000 ec2-user@<dashboard host>`, then http://localhost:3000 and the
   user `admin` with the password from that file. Wrong passwords block the user for a few minutes.

## The dashboard

`build_dashboard.py` writes `mongodb-atlas-proxy.json`; edit the script and run it again rather than the JSON.

| Row | Shows |
|---|---|
| Clusters | requests/s, error rate, p99, active apps, connections; requests by cluster, command, class and target (primary or secondary); latency p50/p95/p99 and where the time goes (total, Atlas round trip, waiting for a connection); errors by code; documents per write batch; bytes; proxy refusals; scrape health |
| Throttling | refused, delayed and would-be-refused per second; decisions by outcome; top apps by refusals and by delay added; code 463 against the limiter's own refusals; latency of throttled apps against the others; a table of the throttled apps |
| Apps | top 8 apps by requests, p99, errors, documents written, connections and bytes; a table with every app |
| One app | the same numbers for the app chosen in the `App` variable at the top |

Handshake traffic (`hello`, `ping`, logins, session clean-up) is left out of request counts and latencies. The `Cluster` variable
filters everything. Percentiles come from the proxy's histograms, which have 13 buckets on `/metrics` (1 ms to 10 s), so they are
coarse near the bucket edges.

## Check it

`validate.py` runs every query of the dashboard through Grafana's query API and lists the panels that return nothing:

```
sudo python3 validate.py --app app-0301 --from 2026-12-13T14:16:00Z --to 2026-12-13T14:23:00Z
```

## What it cannot show

* Slow requests and the size of write batches one by one: the proxy records those only in its NDJSON file or log (level
  `requests`), not on `/metrics`. Average batch size and documents per second are on the dashboard.
* The configured limits per app: they are in the proxy's `/status`, not in `/metrics`.
* `Would be refused/s` is zero while the limiter enforces; it fills in observe mode.
