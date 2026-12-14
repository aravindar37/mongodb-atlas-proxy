#!/usr/bin/env python3
"""Writes docs/compatibility/driver-matrix-results.md from results/server-*.json (made by run.py).

  python3 tests/driver-matrix/report.py

For every driver version: the checks that passed through the proxy, and what each failure is: a failure of the proxy (the same check
passes against the primary without the proxy), a failure that the driver or the server has too (it fails without the proxy as well), or
a check that exists only for the proxy.
"""
import glob, json, os, re

HERE = os.path.dirname(os.path.abspath(__file__))

DESCRIPTION = {
    "connect.ping": "connects, completes the handshake, `ping`",
    "connect.hello_is_mongos": "`hello` says `isdbgrid` and carries no `setName` (the proxy looks like a `mongos`)",
    "connect.buildinfo": "`buildInfo` reaches the server and returns its version",
    "crud.insert": "`insertOne`, `insertMany` of 2,000 documents",
    "crud.find_count_distinct": "`find` with sort, skip, limit and projection; `countDocuments`; `estimatedDocumentCount`; `distinct`",
    "crud.update_replace_delete": "update, replace, upsert, `findOneAnd*`, delete",
    "bulk.ordered_and_unordered": "`bulkWrite`: mixed operations, a duplicate key in an ordered and in an unordered bulk (error index and code)",
    "cursor.getmore_and_close": "a cursor read in batches of 7 (`getMore`), a cursor closed early (`killCursors`), batched `aggregate`",
    "aggregate.group_out_lookup": "`$group`, `$out`, `$lookup`",
    "index.create_unique_dupkey": "create, list and drop an index; duplicate key error 11000",
    "errors.codes_pass_through": "error codes reach the app unchanged: 59 CommandNotFound, 2 BadValue, 50 MaxTimeMSExpired",
    "writeconcern.majority_and_w0": "`w: majority, j: true`, and an unacknowledged `w: 0` write that still arrives",
    "txn.commit_abort_callback": "multi-document transaction: commit, abort, the driver's callback API; snapshot read concern",
    "session.causal_secondary_preferred": "causally consistent session: a write then a read from `secondaryPreferred` sees it",
    "retry.write_after_error_6": "retryable write: the server fails one insert with a retryable error (code 6); the driver retries; the document is stored once",
    "retry.write_after_connection_closed": "retryable write: the server closes the connection on one insert; the driver retries; the document is stored once",
    "changestream.watch_resume": "change stream with `updateLookup`, then resume from a token",
    "gridfs.1mb_roundtrip": "GridFS upload and download of 1 MB, delete",
    "large.10mb_doc_and_60mb_batch": "a 10 MB document; 60 documents of 1 MB (split into several write batches); a cursor over them",
    "concurrency.32_threads": "32 threads (or tasks) with 100 inserts and 100 reads each over one client",
    "secondary_reads.uri_collection_preferred": "reads with `readPreference` in the URI, on the collection, `secondaryPreferred`, and a primary control (the proxy's own counts must show the secondary reads, see `proxy.secondary_reads_routed`)",
    "uri.directConnection": "`directConnection=true`",
    "uri.two_hosts": "two hosts in the URI (both the proxy)",
    "uri.compressors_zlib": "`compressors=zlib` in the URI",
    "uri.serverApi_v1": "Stable API (`serverApi` version 1)",
    "uri.readConcern_writeConcern_retry_options": "`retryReads`, `w=majority`, `readConcernLevel`, pool size and idle options in the URI",
    "refused.replicaSet_in_uri": "`replicaSet=` in the URI: documented as unsupported; must not work",
    "refused.loadBalanced_true": "`loadBalanced=true`: documented as unsupported; must not work",
    "auth.scram_sha256_explicit": "login with `authMechanism=SCRAM-SHA-256`",
    "auth.default_mechanism_negotiated": "login with no mechanism named (the driver picks SCRAM-SHA-256 from the `hello` reply)",
    "auth.wrong_password_rejected": "a wrong password is rejected (code 18)",
    "auth.no_login_is_unauthorized": "no login on a proxy that needs one: error 13",
    "auth.scram_sha1_refused": "SCRAM-SHA-1 is refused (documented)",
    "tls.server_tls": "TLS to the proxy, server certificate checked against the CA",
    "tls.client_certificate": "TLS with a client certificate (the proxy takes the app name from the certificate)",
    "refused.mtls_without_client_certificate": "no client certificate on the listener that needs one: refused",
    "proxy.appname_seen": "the proxy's own count shows the app under the `appName` the driver sent",
    "proxy.secondary_reads_routed": "the proxy's own count shows the secondary reads were sent to a secondary",
    "proxy.injected_failures_seen": "the proxy's own count shows the injected failures (the retried writes)",
    "auth.scram_sha256_default": "login (shells)",
}
REFUSAL = re.compile(r"^(refused\.|auth\.scram_sha1_refused)")
# failures through the proxy that are the driver's own behavior (shown to the reader as such, not as a failure of the proxy)
KNOWN_DRIVER = {
    ("ruby", "2.14.0", "proxy.secondary_reads_routed"): "the driver sends no `$readPreference` for `secondaryPreferred` (the modes `secondary` and `nearest` are routed), so those reads stay on the primary",
}
LANG = {"python": "Python (pymongo)", "node": "Node.js (mongodb)", "java": "Java (mongodb-driver-sync)", "go": "Go (mongo-driver)",
        "ruby": "Ruby (mongo)", "shell": "Shells"}


def vkey(v):
    return [int(x) if x.isdigit() else x for x in re.split(r"[.\-]", v.lstrip("v"))]


def judge(run, ctl):
    """-> (verdict, ok, total, proxy_failures, driver_failures, notes)"""
    cmap = {c["check"]: c["status"] for c in (ctl or {}).get("checks", [])}
    ok = total = 0
    proxy_f, driver_f, notes, skipped = [], [], [], []
    for c in run["checks"]:
        n, st = c["check"], c["status"]
        if st == "skip":
            skipped.append(n)
            continue
        total += 1
        if st == "pass" or (st == "refused" and REFUSAL.match(n)):
            ok += 1
        elif st == "worked":
            notes.append((n, "worked although documented as unsupported: " + c.get("detail", "")[:80]))
            ok += 1
        elif st == "fail":
            if (run["lang"], run["version"], n) in KNOWN_DRIVER:
                driver_f.append((n, KNOWN_DRIVER[(run["lang"], run["version"], n)]))
            elif ctl and n in cmap and cmap[n] != "pass":
                driver_f.append((n, c["detail"]))
            else:
                proxy_f.append((n, c["detail"]))
        else:
            proxy_f.append((n, c["detail"]))
    ping = next((c["status"] for c in run["checks"] if c["check"] == "connect.ping"), None)
    ctl_ping = cmap.get("connect.ping")
    finished = bool(run["meta"].get("driver")) and "error" not in run
    if ping == "fail" and ctl and ctl_ping == "fail":
        verdict = "unusable with this server (fails without the proxy too)"
        proxy_f = []
    elif proxy_f:
        verdict = "INCOMPATIBLE"
    elif not finished and not run["checks"]:
        verdict = "did not run"
    elif not finished:
        verdict = "did not finish"
    elif driver_f or skipped:
        verdict = "compatible"
    else:
        verdict = "compatible"
    return verdict, ok, total, proxy_f, driver_f, notes, skipped


def main():
    files = sorted(glob.glob(HERE + "/results/server-*.json"))
    out = ["# Driver compatibility matrix", "",
           "Generated by `tests/driver-matrix/report.py` from `results/server-*.json`. How it is made: [README](../../tests/driver-matrix/README.md).", ""]
    data = [json.load(open(f)) for f in files]
    data.sort(key=lambda d: vkey(d["server"]))
    if len(data) > 1:
        out += ["## Summary by server version", "", "Checks ok / checks that apply, through the proxy (the same battery; documented refusals count as ok).", ""]
        servers = [d["server"] for d in data]
        drivers = sorted({(r["lang"], r["version"]) for d in data for r in d["runs"] if r["mode"] == "proxy"},
                         key=lambda k: (list(LANG).index(k[0]), vkey(k[1])))
        out += ["| Driver | " + " | ".join(servers) + " |", "|---|" + "---|" * len(servers)]
        for lang, v in drivers:
            row = []
            seen = False
            for d in data:
                pr = next((r for r in d["runs"] if (r["lang"], r["version"], r["mode"]) == (lang, v, "proxy")), None)
                if not pr:
                    row.append("-")
                    continue
                seen = True
                ctl = next((r for r in d["runs"] if (r["lang"], r["version"], r["mode"]) == (lang, v, "control")), None)
                verdict, ok, total, pf, df, notes, skipped = judge(pr, ctl)
                row.append(f"{ok}/{total}" + ("" if not pf else f" ({len(pf)} proxy)"))
            if seen and sum(c != "-" for c in row) > 1:
                out.append(f"| {LANG[lang].split(' ')[0]} {v} | " + " | ".join(row) + " |")
        out += ["", "`(n proxy)` marks checks that fail through the proxy and pass without it; see the details of each server version below.", ""]
    for d in data:
        runs = d["runs"]
        by = {}
        for r in runs:
            by.setdefault((r["lang"], r["version"]), {})[r["mode"]] = r
        out += [f"## MongoDB server {d['server']}", "", f"Run: {d.get('when', '?')}. `ok/total` counts the checks that apply to the driver, "
                "through the proxy; documented refusals (a driver told to use `replicaSet=` and the like) count as ok when they are refused.", "",
                "| Driver | Version | Checks ok | Verdict | Fails through the proxy only | Fails without the proxy as well, or the driver has no such feature |", "|---|---|---|---|---|---|"]
        details = []
        for lang in LANG:
            for (l, v) in sorted([k for k in by if k[0] == lang], key=lambda k: vkey(k[1])):
                pr = by[(l, v)].get("proxy")
                if not pr:
                    continue
                verdict, ok, total, pf, df, notes, skipped = judge(pr, by[(l, v)].get("control"))
                drv = pr["meta"].get("driver", f"{l} {v}")
                cell = ", ".join(f"`{n}`" for n, _ in pf) or "-"
                dfc = ", ".join([f"`{n}`" for n, _ in df] + [f"`{n}` (no such feature)" for n in skipped]) or "-"
                out.append(f"| {LANG[l]} | {v} | {ok}/{total} | {verdict} | {cell} | {dfc} |")
                for n, det in pf:
                    details.append(f"- **{drv}** `{n}` fails through the proxy and passes without it: {det}")
                for n, det in df:
                    if (l, v, n) in KNOWN_DRIVER:
                        details.append(f"- {drv} `{n}`: {det}")
                    else:
                        details.append(f"- {drv} `{n}` also fails without the proxy (driver or server side, not the proxy): {det[:200]}")
                for n, det in notes:
                    details.append(f"- {drv} `{n}`: {det}")
                if "error" in pr and not pr["checks"]:
                    details.append(f"- {drv}: the battery did not run: {pr['error'][:200]}")
        out += [""]
        if details:
            out += ["### Details", ""] + details + [""]
    out += ["## What the checks are", "", "| Check | What it does |", "|---|---|"]
    for k, v in DESCRIPTION.items():
        out.append(f"| `{k}` | {v} |")
    out.append("")
    dst = os.path.join(HERE, "..", "..", "docs", "compatibility", "driver-matrix-results.md")
    open(dst, "w").write("\n".join(out))
    print("written", os.path.normpath(dst))


if __name__ == "__main__":
    main()
