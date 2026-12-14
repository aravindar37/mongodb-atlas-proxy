#!/usr/bin/env python3
"""Writes mongodb-atlas-proxy.json, the Grafana dashboard for the proxy's /metrics.

  python3 proxy/dashboard/build_dashboard.py

Four rows: the clusters, throttling, every app, and one chosen app. Everything comes from the series that the proxy's admin
listener exposes (atlasproxy_*); nothing else is needed. The variables `cluster` (several allowed) and `app` (one) filter it.
Handshake traffic that drivers send on their own (hello, ping, ...) is left out of the request counts and latencies, so the
numbers are what the apps asked for.
"""
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
DS = {"type": "prometheus", "uid": "prometheus-proxy"}
HS = ("isMaster|ismaster|hello|ping|endSessions|saslStart|saslContinue|buildInfo|buildinfo|whatsmyuri|hostInfo|getParameter|"
      "killSessions|refreshSessions")
C = 'cluster=~"$cluster"'
RI = "$__rate_interval"

# One colour per entity, in a fixed order (it never depends on what is shown).
CMD_COLORS = {"find": "#4E79A7", "insert": "#59A14F", "update": "#F28E2B", "delete": "#B07AA1", "aggregate": "#76B7B2",
              "getMore": "#EDC948", "count": "#9C755F", "other": "#BAB0AC"}
THROTTLE_COLORS = {"rejected": "#E15759", "delayed": "#F28E2B", "would_reject": "#8E6C8A", "would_delay": "#BAB0AC",
                   "overrun": "#9C755F", "exempt": "#9AA6B2"}
TARGET_COLORS = {"primary": "#4E79A7", "secondary": "#59A14F"}
CLASS_COLORS = {"read": "#4E79A7", "write": "#F28E2B", "txn": "#B07AA1", "other": "#BAB0AC"}

_next_id = [0]


def pid():
    _next_id[0] += 1
    return _next_id[0]


def target(expr, legend="", ref="A", instant=False, table=False):
    t = {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref, "editorMode": "code"}
    if instant:
        t["instant"] = True
        t["range"] = False
    if table:
        t["format"] = "table"
    return t


def overrides(colors):
    return [{"matcher": {"id": "byName", "options": name},
             "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": col}}]} for name, col in colors.items()]


class Layout:
    def __init__(self):
        self.x = 0
        self.y = 0
        self.row_h = 0

    def row(self):
        if self.x:
            self.y += self.row_h
        self.x, self.row_h = 0, 0

    def place(self, w, h):
        if self.x + w > 24:
            self.row()
        pos = {"x": self.x, "y": self.y, "w": w, "h": h}
        self.x += w
        self.row_h = max(self.row_h, h)
        return pos


L = Layout()


def row_panel(title):
    L.row()
    p = {"type": "row", "title": title, "id": pid(), "collapsed": False, "panels": [], "gridPos": {"x": 0, "y": L.y, "w": 24, "h": 1}}
    L.y += 1
    return p


def stat(title, expr, unit="short", w=4, desc="", thresholds=None, decimals=None):
    steps = thresholds or [{"color": "text", "value": None}]
    d = {"unit": unit, "thresholds": {"mode": "absolute", "steps": steps}, "color": {"mode": "thresholds"}}
    if decimals is not None:
        d["decimals"] = decimals
    return {"type": "stat", "title": title, "id": pid(), "datasource": DS, "description": desc, "gridPos": L.place(w, 4),
            "targets": [target(expr)], "fieldConfig": {"defaults": d, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}, "colorMode": "value",
                        "graphMode": "area", "textMode": "auto", "justifyMode": "auto"}}


def ts(title, queries, unit="short", w=8, h=8, desc="", stack=False, colors=None, legend="list", fill=10, minimum=0):
    """queries: list of (expr, legend format)."""
    custom = {"lineWidth": 2, "fillOpacity": 40 if stack else fill, "showPoints": "never", "spanNulls": False,
              "stacking": {"mode": "normal" if stack else "none", "group": "A"}}
    d = {"unit": unit, "custom": custom, "color": {"mode": "palette-classic"}}
    if minimum is not None:
        d["min"] = minimum
    leg = {"displayMode": "table" if legend == "table" else "list", "placement": "bottom", "showLegend": True}
    if legend == "table":
        leg["calcs"] = ["mean", "max"]
    return {"type": "timeseries", "title": title, "id": pid(), "datasource": DS, "description": desc,
            "gridPos": L.place(w, h),
            "targets": [target(e, lf, chr(65 + i)) for i, (e, lf) in enumerate(queries)],
            "fieldConfig": {"defaults": d, "overrides": overrides(colors or {})},
            "options": {"legend": leg, "tooltip": {"mode": "multi", "sort": "desc"}}}


def table(title, queries, columns, sort_by, w=24, h=10, desc="", filter_field=None, zero=()):
    """queries: list of (expr, refId); columns: {"Value #A": ("Requests/s", unit, decimals)}."""
    tr = [{"id": "joinByField", "options": {"byField": "app", "mode": "outer"}}]
    if filter_field:
        tr.append({"id": "filterByValue", "options": {"type": "include", "match": "all",
                                                       "filters": [{"fieldName": filter_field, "config": {"id": "greater", "options": {"value": 0}}}]}})
    rename = {k: v[0] for k, v in columns.items()}
    rename["app"] = "App"
    exclude = {k: True for k in ["Time"] + ["Time %d" % i for i in range(1, 12)] + ["cluster", "cluster 1", "cluster 2"]}
    tr.append({"id": "organize", "options": {"excludeByName": exclude, "renameByName": rename}})
    tr.append({"id": "sortBy", "options": {"sort": [{"field": columns[sort_by][0], "desc": True}]}})
    ov = []
    for k, (name, unit, dec) in columns.items():
        props = [{"id": "unit", "value": unit}]
        if k in zero:
            props.append({"id": "noValue", "value": "0"})
        if dec is not None:
            props.append({"id": "decimals", "value": dec})
        ov.append({"matcher": {"id": "byName", "options": name}, "properties": props})
    return {"type": "table", "title": title, "id": pid(), "datasource": DS, "description": desc, "gridPos": L.place(w, h),
            "targets": [target(e, "", ref, instant=True, table=True) for e, ref in queries],
            "transformations": tr,
            "fieldConfig": {"defaults": {"custom": {"align": "auto", "filterable": True}}, "overrides": ov},
            "options": {"showHeader": True, "footer": {"show": False}, "cellHeight": "sm"}}


def top_table(title, expr, value_name, unit="short", w=8, h=10, desc="", decimals=None, color="#4E79A7"):
    """The top apps over the selected time range: one instant query, sorted, with a bar in the value column."""
    prop = [{"id": "unit", "value": unit}, {"id": "custom.cellOptions", "value": {"type": "gauge", "mode": "basic"}}, {"id": "min", "value": 0},
            {"id": "color", "value": {"mode": "fixed", "fixedColor": color}}]
    if decimals is not None:
        prop.append({"id": "decimals", "value": decimals})
    return {"type": "table", "title": title, "id": pid(), "datasource": DS, "description": desc, "gridPos": L.place(w, h),
            "targets": [target(expr, "", "A", instant=True, table=True)],
            "transformations": [
                {"id": "organize", "options": {"excludeByName": {"Time": True, "cluster": True}, "renameByName": {"app": "App", "Value": value_name}}},
                {"id": "sortBy", "options": {"sort": [{"field": value_name, "desc": True}]}}],
            "fieldConfig": {"defaults": {"custom": {"align": "auto"}},
                            "overrides": [{"matcher": {"id": "byName", "options": value_name}, "properties": prop}]},
            "options": {"showHeader": True, "footer": {"show": False}, "cellHeight": "sm"}}


def pct(q, expr):
    return f"histogram_quantile({q}, sum by (le) (rate(atlasproxy_app_request_seconds_bucket{{{expr}}}[{RI}])))"


def build():
    panels = []

    # ---------------------------------------------------------------------------------------------- the clusters
    panels.append(row_panel("Clusters"))
    ops = f'sum(rate(atlasproxy_app_operations_total{{{C}}}[{RI}]))'
    panels += [
        stat("Requests/s", ops, "reqps", desc="What the apps sent, without the drivers' own handshake traffic (atlasproxy_app_operations_total)."),
        stat("Error rate", f'sum(rate(atlasproxy_app_errors_total{{{C}}}[{RI}])) / {ops}', "percentunit", decimals=2,
             thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 0.05}, {"color": "red", "value": 0.2}],
             desc="Failed requests, whatever the cause (Atlas errors, refusals by the throttle). atlasproxy_app_errors_total."),
        stat("p99 latency", pct(0.99, f'{C},class!="handshake"'), "s", decimals=3,
             desc="Request arrives at the proxy to reply written, from the latency histogram. Resolution is about 12% per bucket, and Prometheus buckets are coarser."),
        stat("Active apps", f'count(sum by (app) (rate(atlasproxy_app_operations_total{{{C}}}[{RI}])) > 0)', "short", desc="Apps with requests in the last minutes."),
        stat("Client connections", f'sum(atlasproxy_app_connections{{{C}}})', "short", desc="Open connections from apps to the proxy."),
        stat("Requests in flight", f'sum(atlasproxy_app_inflight{{{C}}})', "short", desc="Requests being served right now."),
    ]
    panels += [
        ts("Requests/s by cluster", [(f'sum by (cluster) (rate(atlasproxy_app_operations_total{{{C}}}[{RI}]))', "{{cluster}}")], "reqps", legend="table"),
        ts("Requests/s by command", [(f'sum by (cmd) (rate(atlasproxy_app_ops_total{{{C},cmd!~"{HS}"}}[{RI}]))', "{{cmd}}")], "reqps", stack=True,
           colors=CMD_COLORS, legend="table", desc="insert, update and delete are write batches; getMore continues a cursor."),
        ts("Reads and writes (requests/s by class)", [(f'sum by (class) (rate(atlasproxy_app_request_seconds_count{{{C},class!="handshake"}}[{RI}]))', "{{class}}")],
           "reqps", stack=True, colors=CLASS_COLORS, legend="table"),
        ts("Latency, all selected clusters", [(pct(0.5, f'{C},class!="handshake"'), "p50"), (pct(0.95, f'{C},class!="handshake"'), "p95"),
                                              (pct(0.99, f'{C},class!="handshake"'), "p99")], "s", legend="table"),
        ts("p95 latency by cluster", [(f'histogram_quantile(0.95, sum by (le, cluster) (rate(atlasproxy_app_request_seconds_bucket{{{C},class!="handshake"}}[{RI}])))', "{{cluster}}")],
           "s", legend="table"),
        ts("Where the time goes (p95)", [(pct(0.95, f'{C},class!="handshake"'), "total (client sees)"),
                                         (f'histogram_quantile(0.95, sum by (le) (rate(atlasproxy_app_upstream_seconds_bucket{{{C},class!="handshake"}}[{RI}])))', "on the Atlas connection"),
                                         (f'histogram_quantile(0.95, sum by (le) (rate(atlasproxy_app_wait_seconds_bucket{{{C},class!="handshake"}}[{RI}])))', "waiting for a connection")],
           "s", legend="table", desc="Total minus Atlas round trip is the proxy's own share: choosing a server, waiting for a pooled connection, and any throttle delay."),
        ts("Served by primary or secondary", [(f'sum by (target) (rate(atlasproxy_app_ops_total{{{C},cmd!~"{HS}",target!="local"}}[{RI}]))', "{{target}}")],
           "reqps", stack=True, colors=TARGET_COLORS, legend="table", desc="Reads that ask for a secondary are sent to one (secondary reads)."),
        ts("Errors/s by MongoDB code", [(f'sum by (code) (rate(atlasproxy_app_errors_total{{{C}}}[{RI}]))', "code {{code}}")], "ops", legend="table",
           desc="463 is the overload error: Atlas's own, or the proxy's throttle refusal (see the Throttling row to tell them apart). -1 is a transport failure."),
        ts("Documents/s in write batches", [(f'sum by (cmd) (rate(atlasproxy_app_docs_total{{{C}}}[{RI}]))', "{{cmd}}")], "ops", stack=True,
           colors=CMD_COLORS, legend="table", desc="Documents (insert) or statements (update, delete) carried by successful write batches. Divide by requests for the average batch size."),
        ts("Average documents per write batch", [(f'sum by (cmd) (rate(atlasproxy_app_docs_total{{{C}}}[{RI}])) / sum by (cmd) (rate(atlasproxy_app_ops_total{{{C},result="ok",cmd=~"insert|update|delete"}}[{RI}]))', "{{cmd}}")],
           "short", colors=CMD_COLORS, legend="table"),
        ts("Traffic (bytes/s)", [(f'sum by (dir) (rate(atlasproxy_app_bytes_total{{{C}}}[{RI}]))', "{{dir}}")], "Bps", legend="table"),
        ts("Connections and in-flight requests", [(f'sum(atlasproxy_app_connections{{{C}}})', "client connections"), (f'sum(atlasproxy_app_inflight{{{C}}})', "in flight")],
           "short", legend="table"),
        ts("Proxy refusals by reason", [('sum by (reason) (rate(atlasproxy_rejected_total[%s]))' % RI, "{{reason}}")], "ops", legend="table",
           desc="Connections and requests the proxy itself refused (limits, logins, timeouts). Zero is normal."),
        ts("Scrape health", [('up{job="mongodb-atlas-proxy"}', "proxy scrape up"), ('scrape_duration_seconds{job="mongodb-atlas-proxy"}', "scrape duration (s)"),
                              ('atlasproxy_telemetry_dropped_total', "telemetry records dropped")], "short", legend="table", w=16,
           desc="Whether Prometheus reaches the proxy, how long /metrics takes, and records the proxy could not write."),
    ]

    # ---------------------------------------------------------------------------------------------- throttling
    panels.append(row_panel("Throttling"))
    thr = f'atlasproxy_app_throttle_total{{{C}'
    THR_APPS = f'(sum by (app) (rate({thr},outcome=~"rejected|delayed"}}[{RI}])) > 0)'
    panels += [
        stat("Refused/s", f'sum(rate({thr},outcome="rejected"}}[{RI}]))', "ops", w=4, desc="Requests answered with the overload error (code 463) by the proxy's limiter.",
             thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}]),
        stat("Delayed/s", f'sum(rate({thr},outcome="delayed"}}[{RI}]))', "ops", w=4, desc="Requests held back by the limiter (apps in mode delay)."),
        stat("Refused share", f'sum(rate({thr},outcome="rejected"}}[{RI}])) / {ops}', "percentunit", w=4, decimals=2),
        stat("Apps being throttled", f'count(sum by (app) (rate({thr},outcome=~"rejected|delayed"}}[{RI}])) > 0)', "short", w=4),
        stat("Hold-back time", f'sum(rate(atlasproxy_app_throttle_delay_seconds_total{{{C}}}[{RI}]))', "s", w=4, decimals=2,
             desc="Seconds of delay added per second, summed over all requests."),
        stat("Would be refused/s", f'sum(rate({thr},outcome="would_reject"}}[{RI}]))', "ops", w=4,
             desc="Only in observe mode (enforce off): what enforcing would have refused. Zero while enforcing."),
    ]
    panels += [
        ts("Decisions/s by outcome", [(f'sum by (outcome) (rate({thr},outcome!="exempt"}}[{RI}]))', "{{outcome}}")], "ops", stack=True,
           colors=THROTTLE_COLORS, legend="table", desc="exempt (handshake, getMore, the rest of a transaction) is never limited and left out here."),
        ts("Code 463 errors and throttle refusals", [(f'sum(rate(atlasproxy_app_errors_total{{{C},code="463"}}[{RI}]))', "463 errors reported"),
                                                       (f'sum(rate({thr},outcome="rejected"}}[{RI}]))', "refused by the limiter")], "ops", legend="table",
           desc="When both lines agree, every 463 came from the proxy's limiter and none from Atlas."),
        ts("Latency of throttled apps vs the others (p95)",
           [(f'histogram_quantile(0.95, sum by (le) (rate(atlasproxy_app_request_seconds_bucket{{{C},class!="handshake"}}[{RI}]) and on (app) {THR_APPS}))', "throttled apps"),
            (f'histogram_quantile(0.95, sum by (le) (rate(atlasproxy_app_request_seconds_bucket{{{C},class!="handshake"}}[{RI}]) unless on (app) {THR_APPS}))', "other apps")],
           "s", legend="table", w=8, desc="Throttled = apps the limiter refused or delayed in the same interval. A refusal is answered by the proxy at once, without calling Atlas; a delayed request waits up to the app's max delay, which is why apps in mode delay show the higher latency."),
    ]
    panels += [
        top_table("Top 8 apps by refused requests", f'topk(8, sum by (app) (increase({thr},outcome="rejected"}}[$__range])))', "Refused", "short", decimals=0,
                  desc="Over the selected time range.", color="#E15759"),
        top_table("Top 8 apps by delay added", f'topk(8, sum by (app) (increase(atlasproxy_app_throttle_delay_seconds_total{{{C}}}[$__range])))', "Delay added", "s",
                  decimals=1, desc="Total seconds that the limiter held the app's requests back, over the selected time range.", color="#F28E2B"),
        top_table("Top 8 apps by share of requests refused",
                  f'topk(8, sum by (app) (increase({thr},outcome="rejected"}}[$__range])) / sum by (app) (increase(atlasproxy_app_operations_total{{{C}}}[$__range])))',
                  "Refused share", "percentunit", decimals=1, color="#E15759"),
    ]
    panels.append(table(
        "Throttled apps in the selected time range",
        [(f'sum by (app) (increase(atlasproxy_app_operations_total{{{C}}}[$__range]))', "A"),
         (f'sum by (app) (increase({thr},outcome="rejected"}}[$__range]))', "B"),
         (f'sum by (app) (increase({thr},outcome="delayed"}}[$__range]))', "C"),
         (f'sum by (app) (increase(atlasproxy_app_throttle_delay_seconds_total{{{C}}}[$__range]))', "D"),
         (f'sum by (app) (increase({thr},outcome=~"rejected|delayed"}}[$__range])) / sum by (app) (increase(atlasproxy_app_operations_total{{{C}}}[$__range]))', "E")],
        {"Value #A": ("Requests", "short", 0), "Value #B": ("Refused", "short", 0), "Value #C": ("Delayed", "short", 0),
         "Value #D": ("Delay added (s)", "s", 1), "Value #E": ("Throttled share", "percentunit", 1)},
        "Value #E", h=9, desc="Apps with at least one refused or delayed request in the time range, worst first.", filter_field="Value #E",
        zero=("Value #B", "Value #C", "Value #D")))

    # ---------------------------------------------------------------------------------------------- all apps
    panels.append(row_panel("Apps"))
    panels += [
        top_table("Top 8 apps by requests/s", f'topk(8, sum by (app) (rate(atlasproxy_app_operations_total{{{C}}}[$__range])))', "Requests/s", "reqps", decimals=2),
        top_table("Top 8 apps by p99 latency", f'topk(8, histogram_quantile(0.99, sum by (le, app) (rate(atlasproxy_app_request_seconds_bucket{{{C},class!="handshake"}}[$__range]))))',
                  "p99 latency", "s", decimals=3),
        top_table("Top 8 apps by errors/s", f'topk(8, sum by (app) (rate(atlasproxy_app_errors_total{{{C}}}[$__range])))', "Errors/s", "ops", decimals=2, color="#E15759"),
        top_table("Top 8 apps by documents/s written", f'topk(8, sum by (app) (rate(atlasproxy_app_docs_total{{{C}}}[$__range])))', "Docs/s", "ops", decimals=1),
        top_table("Top 8 apps by client connections", f'topk(8, sum by (app) (atlasproxy_app_connections{{{C}}}))', "Connections", "short", decimals=0),
        top_table("Top 8 apps by bytes/s", f'topk(8, sum by (app) (rate(atlasproxy_app_bytes_total{{{C}}}[$__range])))', "Bytes/s", "Bps", decimals=0),
    ]
    panels.append(table(
        "All apps over the selected time range",
        [(f'sum by (app) (rate(atlasproxy_app_operations_total{{{C}}}[$__range]))', "A"),
         (f'sum by (app) (rate(atlasproxy_app_errors_total{{{C}}}[$__range])) / sum by (app) (rate(atlasproxy_app_operations_total{{{C}}}[$__range]))', "B"),
         (f'histogram_quantile(0.99, sum by (le, app) (rate(atlasproxy_app_request_seconds_bucket{{{C},class!="handshake"}}[$__range])))', "C"),
         (f'sum by (app) (rate(atlasproxy_app_docs_total{{{C}}}[$__range]))', "D"),
         (f'sum by (app) (rate(atlasproxy_app_ops_total{{{C},target="secondary",cmd!~"{HS}"}}[$__range])) / sum by (app) (rate(atlasproxy_app_ops_total{{{C},target!="local",cmd!~"{HS}"}}[$__range]))', "E"),
         (f'sum by (app) (atlasproxy_app_connections{{{C}}})', "F"),
         (f'sum by (app) (increase({thr},outcome="rejected"}}[$__range]))', "G")],
        {"Value #A": ("Requests/s", "reqps", 2), "Value #B": ("Error rate", "percentunit", 1), "Value #C": ("p99 latency", "s", 3),
         "Value #D": ("Docs/s written", "ops", 1), "Value #E": ("From secondary", "percentunit", 0), "Value #F": ("Connections", "short", 0),
         "Value #G": ("Refused", "short", 0)},
        "Value #A", h=12, desc="One row per app. Click a column heading to sort. The cluster filter at the top applies.", zero=("Value #B", "Value #E", "Value #G")))

    # ---------------------------------------------------------------------------------------------- one app
    A = f'{C},app="$app"'
    panels.append(row_panel("One app: $app"))
    ops_a = f'sum(rate(atlasproxy_app_operations_total{{{A}}}[{RI}]))'
    panels += [
        stat("Requests/s", ops_a, "reqps", w=4),
        stat("Error rate", f'sum(rate(atlasproxy_app_errors_total{{{A}}}[{RI}])) / {ops_a}', "percentunit", w=4, decimals=2,
             thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 0.05}, {"color": "red", "value": 0.2}]),
        stat("p99 latency", pct(0.99, f'{A},class!="handshake"'), "s", w=4, decimals=3),
        stat("Refused share", f'sum(rate(atlasproxy_app_throttle_total{{{A},outcome="rejected"}}[{RI}])) / {ops_a}', "percentunit", w=4, decimals=1),
        stat("Connections", f'sum(atlasproxy_app_connections{{{A}}})', "short", w=4),
        stat("Docs/s written", f'sum(rate(atlasproxy_app_docs_total{{{A}}}[{RI}]))', "ops", w=4, decimals=1),
    ]
    panels += [
        ts("Requests/s by command", [(f'sum by (cmd) (rate(atlasproxy_app_ops_total{{{A},cmd!~"{HS}"}}[{RI}]))', "{{cmd}}")], "reqps", stack=True,
           colors=CMD_COLORS, legend="table"),
        ts("Latency", [(pct(0.5, f'{A},class!="handshake"'), "p50"), (pct(0.95, f'{A},class!="handshake"'), "p95"), (pct(0.99, f'{A},class!="handshake"'), "p99")],
           "s", legend="table"),
        ts("Errors/s by code", [(f'sum by (code) (rate(atlasproxy_app_errors_total{{{A}}}[{RI}]))', "code {{code}}")], "ops", legend="table"),
        ts("Throttle decisions/s", [(f'sum by (outcome) (rate(atlasproxy_app_throttle_total{{{A},outcome!="exempt"}}[{RI}]))', "{{outcome}}")], "ops", stack=True,
           colors=THROTTLE_COLORS, legend="table"),
        ts("Primary or secondary", [(f'sum by (target) (rate(atlasproxy_app_ops_total{{{A},cmd!~"{HS}",target!="local"}}[{RI}]))', "{{target}}")], "reqps",
           stack=True, colors=TARGET_COLORS, legend="table"),
        ts("Documents/s and bytes/s", [(f'sum by (cmd) (rate(atlasproxy_app_docs_total{{{A}}}[{RI}]))', "docs/s {{cmd}}"),
                                       (f'sum by (dir) (rate(atlasproxy_app_bytes_total{{{A}}}[{RI}])) / 1024', "KiB/s {{dir}}")], "short", legend="table"),
    ]

    var_cluster = {"name": "cluster", "label": "Cluster", "type": "query", "datasource": DS, "multi": True, "includeAll": True, "allValue": ".*",
                   "query": {"query": "label_values(atlasproxy_app_operations_total, cluster)", "refId": "cluster"}, "refresh": 2, "sort": 1,
                   "current": {"selected": True, "text": "All", "value": "$__all"}}
    var_app = {"name": "app", "label": "App", "type": "query", "datasource": DS, "multi": False, "includeAll": False,
               "query": {"query": 'label_values(atlasproxy_app_operations_total{cluster=~"$cluster"}, app)', "refId": "app"}, "refresh": 2, "sort": 1}
    return {
        "uid": "mongodb-atlas-proxy", "title": "MongoDB Atlas Proxy: clusters and apps", "tags": ["mongodb-atlas-proxy"],
        "timezone": "browser", "schemaVersion": 39, "version": 1, "editable": True, "graphTooltip": 1, "refresh": "10s",
        "time": {"from": "now-15m", "to": "now"}, "timepicker": {"refresh_intervals": ["5s", "10s", "30s", "1m"]},
        "templating": {"list": [var_cluster, var_app]},
        "annotations": {"list": []}, "links": [], "panels": panels,
    }


if __name__ == "__main__":
    d = build()
    with open(os.path.join(HERE, "mongodb-atlas-proxy.json"), "w") as f:
        json.dump(d, f, indent=1)
        f.write("\n")
    print("panels:", sum(1 for p in d["panels"] if p["type"] != "row"), "rows:", sum(1 for p in d["panels"] if p["type"] == "row"))
