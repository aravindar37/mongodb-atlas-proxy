#!/usr/bin/env python3
"""Runs every query of the provisioned dashboard through Grafana's own query API (the path the browser uses) and reports, for
each panel, whether it returned data. Run it on the host that runs Grafana:

  sudo python3 validate.py --app app-0301 [--from 2026-12-13T14:20:00Z --to 2026-12-13T14:26:00Z]

The dashboard variables are replaced the way Grafana does it ($cluster by all clusters, $app by --app); $__rate_interval and
$__range come out of Grafana's Prometheus data source itself. Exit status 1 if a query fails, or if a panel that should have data
has none (the panels that are empty by design are listed in EXPECTED_EMPTY).
"""
import argparse
import base64
import datetime as dt
import json
import sys
import urllib.request

GRAFANA = "http://127.0.0.1:3000"
DASHBOARD = "/var/lib/grafana/dashboards/mongodb-atlas-proxy.json"
# Empty by design: nothing refused by the proxy itself, no observe-mode decisions while enforcing, no telemetry loss.
EXPECTED_EMPTY = {"Would be refused/s", "Proxy refusals by reason"}


def parse(t):
    return dt.datetime.strptime(t, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)


def call(auth, path, body=None):
    req = urllib.request.Request(GRAFANA + path, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Authorization": "Basic " + auth, "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--app", required=True, help="the app that the 'One app' row shows")
    ap.add_argument("--from", dest="t0")
    ap.add_argument("--to", dest="t1")
    ap.add_argument("--password-file", default="/etc/grafana/admin-password")
    a = ap.parse_args()
    pw = open(a.password_file).read().strip()
    auth = base64.b64encode(f"admin:{pw}".encode()).decode()
    now = dt.datetime.now(dt.timezone.utc)
    t1 = parse(a.t1) if a.t1 else now
    t0 = parse(a.t0) if a.t0 else t1 - dt.timedelta(minutes=15)
    ms = lambda t: str(int(t.timestamp() * 1000))

    dash = json.load(open(DASHBOARD))
    ds = call(auth, "/api/datasources/uid/prometheus-proxy")
    print(f"Grafana data source '{ds['name']}' ({ds['type']}) at {ds['url']}; window {t0:%H:%M:%S}..{t1:%H:%M:%S}Z")
    bad = 0
    rows = []
    for p in dash["panels"]:
        if p["type"] == "row":
            continue
        n_series = n_points = 0
        err = ""
        for t in p["targets"]:
            expr = t["expr"].replace("$cluster", ".*").replace("$app", a.app)
            q = {"refId": t["refId"], "datasource": t["datasource"], "expr": expr, "legendFormat": t.get("legendFormat", ""),
                 "instant": bool(t.get("instant")), "range": not t.get("instant"), "intervalMs": 10000, "maxDataPoints": 600,
                 "format": t.get("format", "time_series")}
            try:
                res = call(auth, "/api/ds/query", {"queries": [q], "from": ms(t0), "to": ms(t1)})
            except Exception as e:  # noqa: BLE001
                err = f"{t['refId']}: {e}"
                break
            r = res["results"][t["refId"]]
            if r.get("error"):
                err = f"{t['refId']}: {r['error'][:160]}"
                break
            for f in r.get("frames", []):
                vals = f["data"]["values"]
                if vals and len(vals[0]) and any(any(v not in (None,) for v in col) for col in vals[1:]):
                    n_series += 1
                    n_points += len(vals[0])
        rows.append((p["title"], p["type"], n_series, n_points, err))
        if err:
            bad += 1
    w = max(len(r[0]) for r in rows)
    print(f"{'panel':<{w}}  type        series  points  result")
    for title, typ, s, pts, err in rows:
        if err:
            res = "QUERY ERROR " + err
        elif s == 0:
            res = "empty (expected)" if title in EXPECTED_EMPTY else "EMPTY"
            if title not in EXPECTED_EMPTY:
                bad += 1
        else:
            res = "ok"
        print(f"{title:<{w}}  {typ:<10}  {s:>6}  {pts:>6}  {res}")
    print(f"\n{len(rows)} panels, {sum(1 for r in rows if r[2] > 0 and not r[4])} with data, problems: {bad}")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
