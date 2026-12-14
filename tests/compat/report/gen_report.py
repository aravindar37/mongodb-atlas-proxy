#!/usr/bin/env python3
"""Builds compatibility-report.html and compatibility-report.md from the suite's result files and case sources.

    go run .. -catalog catalog.json          # case metadata, straight from the harness
    python3 gen_report.py                    # writes compatibility-report.html and .md to docs/compatibility/

Inputs (all relative to this file): catalog.json, ../results/*.json, ../cases_*.go, and ../../../docs/compatibility/test-plan.md.
Nothing is fetched and the page has no external dependencies.
"""
import html
import json
import re
from collections import Counter, OrderedDict
from pathlib import Path

HERE = Path(__file__).resolve().parent
SUITE = HERE.parent  # tests/compat
DOCS = HERE.parents[2] / "docs" / "compatibility"  # where the reports are written

ENVS = [
    # key, file, short label, long label
    ("e50", "mongo-5.0-replset.json", "5.0 · 1 node", "MongoDB 5.0.31, 1-node replica set (local Docker), proxy build from before the fix"),
    ("e80", "mongo-8.0-single-node.json", "8.0 · 1 node", "MongoDB 8.0.40, 1-node replica set (local Docker), proxy build from before the fix"),
    ("e83", "mongo-8.0-three-nodes.json", "8.0 · 3 nodes", "MongoDB 8.0.40, 3-node replica set (local Docker), proxy build from before the fix"),
    ("eat", "atlas-8.0.40-via-ec2.json", "Atlas · before", "Atlas MongoDB 8.0.40, 3 nodes, from EC2 through the proxy build deployed before the fix (2026-12-10)"),
    ("epx", "mongo-8.0-single-node-wire-fix-prototype.json", "8.0 · patched", "MongoDB 8.0.40, 1-node replica set (local Docker), proxy with the wire-version / hello fix (first test of the fix)"),
    ("eaf", "atlas-8.0.40-ec2-wire-fix.json", "Atlas · fixed", "Atlas MongoDB 8.0.40, 3 nodes, from EC2 through the proxy build with the fix, as deployed (2026-12-11)"),
]

# Differences that the fix removed. Their cases no longer carry a Known text, so the old text is kept here to
# explain the KNOWN results recorded before the fix.
FIXED_KNOWN = {
    "A03": "the proxy answered isMaster itself with a fixed reply (maxWireVersion 8, MongoDB 4.2)",
    "W05": "the proxy reported maxWireVersion 8, so the driver refused snapshot reads (\"snapshot reads require MongoDB 5.0 or later\")",
    "K02": "a Stable API client sends hello with client metadata; the proxy forwarded it over an already handshaken pooled connection and the server rejected it (ClientMetadataCannotBeMutated), so the driver never selected the server",
}
STATUSES = ["PASS", "KNOWN", "WARN", "FAIL", "ERROR", "SKIP"]
ICON = {"PASS": "✓", "KNOWN": "◆", "WARN": "▲", "FAIL": "✕", "ERROR": "!", "SKIP": "–"}
MEANING = {
    "PASS": "identical result, error and database state",
    "KNOWN": "different, and the case carries a written reason (a documented gap)",
    "WARN": "identical except for the text of an error message",
    "FAIL": "different, with no documented reason",
    "ERROR": "the case itself failed on both sides (a problem with the test or the server)",
    "SKIP": "the server is too old, or lacks a replica set or enough members",
}

AREA_TITLES = OrderedDict([
    ("admin", "Admin and server commands"), ("crud-insert", "Insert"), ("crud-find", "Find"), ("crud-update", "Update and replace"),
    ("crud-delete", "Delete"), ("crud-findAndModify", "findAndModify"), ("crud-concern", "Read and write concerns"),
    ("bulkWrite", "bulkWrite"), ("aggregate", "Aggregation"), ("cursor", "Cursors and getMore"), ("index", "Indexes"),
    ("ddl", "Collections, views and databases"), ("transaction", "Multi-document transactions"), ("session", "Sessions and read preference"),
    ("types", "BSON types"), ("protocol", "Protocol and large messages"), ("concurrency", "Concurrency"), ("gridfs", "GridFS"),
    ("wire-version", "Features gated by wire version"),
])

# driver and command names worth showing as "operations exercised"
API = """InsertOne InsertMany Find FindOne FindOneAndUpdate FindOneAndReplace FindOneAndDelete UpdateOne UpdateMany ReplaceOne
DeleteOne DeleteMany BulkWrite Aggregate CountDocuments EstimatedDocumentCount Distinct Watch CreateOne CreateMany DropOne DropAll
CreateCollection Drop RunCommand ListCollectionNames ListCollections ListDatabaseNames StartSession WithTransaction StartTransaction
CommitTransaction AbortTransaction OpenUploadStream OpenDownloadStream UploadFromStream DownloadToStream SetCursorType Rename""".split()
API_RE = re.compile(r"\.(" + "|".join(API) + r")\(")
CMD_RE = re.compile(r'(?:Cmd|CmdOn|RunCommand)\((?:[^,()]*(?:\([^()]*\))?[^,()]*,\s*)?D\("(\w+)"')
OP_RE = re.compile(r'"(\$[A-Za-z]\w*)"')

REG_RE = re.compile(r'^\s*(?:add\(Case\{ID:\s*"([A-Z]\d{2})"|\w+\("([A-Z]\d{2})")')


def block_end(lines, i):
    """Index of the line that closes the call opened on line i (brace/paren matching, strings skipped)."""
    depth, started = 0, False
    in_raw = False
    for j in range(i, len(lines)):
        s = lines[j]
        k, n = 0, len(s)
        while k < n:
            ch = s[k]
            if in_raw:
                if ch == "`":
                    in_raw = False
            elif ch == "`":
                in_raw = True
            elif ch == '"':
                k += 1
                while k < n and s[k] != '"':
                    k += 2 if s[k] == "\\" else 1
            elif ch == "'":
                k += 1
                while k < n and s[k] != "'":
                    k += 2 if s[k] == "\\" else 1
            elif ch == "/" and k + 1 < n and s[k + 1] == "/":
                break
            elif ch in "({":
                depth += 1
                started = True
            elif ch in ")}":
                depth -= 1
            k += 1
        if started and depth <= 0:
            return j
    return i


def load_sources():
    out = {}
    for f in sorted(SUITE.glob("cases_*.go")):
        lines = f.read_text().split("\n")
        for i, line in enumerate(lines):
            m = REG_RE.match(line)
            if not m:
                continue
            cid = m.group(1) or m.group(2)
            j = block_end(lines, i)
            body = lines[i : j + 1]
            # strip the common indent
            ind = min(len(x) - len(x.lstrip("\t")) for x in body if x.strip())
            text = "\n".join(x[ind:] for x in body)
            out[cid] = {"file": f.name, "line": i + 1, "src": text}
    return out


def plan_area_intros():
    text = (DOCS / "test-plan.md").read_text()
    intros = {}
    for m in re.finditer(r"^### ([\w-]+)\n\n(.+?)\n\n\|", text, re.M | re.S):
        intros[m.group(1)] = m.group(2).strip()
    return intros


def esc(s):
    return html.escape(str(s), quote=True)


def md_inline(s):
    s = esc(s)
    return re.sub(r"`([^`]+)`", r"<code>\1</code>", s)


def main():
    catalog = json.loads((HERE / "catalog.json").read_text())
    sources = load_sources()
    intros = plan_area_intros()
    missing = [c["ID"] for c in catalog if c["ID"] not in sources]
    assert not missing, f"no source found for {missing}"

    results = {}
    meta = {}
    for key, fn, short, long_ in ENVS:
        d = json.loads((SUITE / "results" / fn).read_text())
        results[key] = {c["ID"]: c for c in d["cases"]}
        meta[key] = {"server": d["server"], "replicaSet": d["replicaSet"], "counts": d["counts"], "short": short, "long": long_}
        assert len(results[key]) == len(catalog), (fn, len(results[key]), len(catalog))

    areas = OrderedDict((a, []) for a in AREA_TITLES)
    for c in catalog:
        areas.setdefault(c["Area"], []).append(c)

    # ---- per-case enrichment
    for c in catalog:
        src = sources[c["ID"]]["src"]
        c["src"] = src
        c["srcfile"] = sources[c["ID"]]["file"]
        c["srcline"] = sources[c["ID"]]["line"]
        c["api"] = sorted(set(API_RE.findall(src)) | set(CMD_RE.findall(src)))
        c["ops"] = sorted(set(OP_RE.findall(src)))
        c["status"] = {k: results[k][c["ID"]]["Status"] for k in results}

    totals = {k: Counter(results[k][i]["Status"] for i in results[k]) for k in results}
    n_cases = len(catalog)

    # ---- html pieces
    def chip(st, small=False):
        return f'<span class="st st-{st}{" sm" if small else ""}"><span aria-hidden="true">{ICON[st]}</span> {st}</span>'

    def bar(counts):
        total = sum(counts.values())
        segs = []
        for st in STATUSES:
            n = counts.get(st, 0)
            if n:
                segs.append(f'<span class="seg seg-{st}" style="flex:{n}" title="{st}: {n}"></span>')
        return f'<div class="bar" role="img" aria-label="{", ".join(f"{st} {counts.get(st, 0)}" for st in STATUSES if counts.get(st, 0))}">{"".join(segs)}</div>'

    env_rows = []
    for key, _, short, long_ in ENVS:
        t = totals[key]
        cells = "".join(f'<td class="num">{t.get(st, 0) or "·"}</td>' for st in STATUSES)
        env_rows.append(
            f'<tr><th scope="row"><span class="envname">{esc(long_)}</span><span class="envbar">{bar(t)}</span></th>{cells}</tr>'
        )
    env_table = (
        '<div class="tablewrap"><table class="results"><thead><tr><th>Environment</th>'
        + "".join(f'<th class="num">{chip(st, True)}</th>' for st in STATUSES)
        + "</tr></thead><tbody>" + "".join(env_rows) + "</tbody></table></div>"
    )

    # area coverage table
    area_rows = []
    for a, cs in areas.items():
        if not cs:
            continue
        ids = f'{cs[0]["ID"]}–{cs[-1]["ID"]}' if len(cs) > 1 else cs[0]["ID"]
        stat_cells = ""
        for key, *_ in ENVS:
            cnt = Counter(c["status"][key] for c in cs)
            stat_cells += f'<td class="areabar">{bar(cnt)}</td>'
        area_rows.append(
            f'<tr><th scope="row"><a href="#area-{esc(a)}">{esc(AREA_TITLES.get(a, a))}</a><span class="sub">{ids}</span></th><td class="num">{len(cs)}</td>{stat_cells}</tr>'
        )
    area_table = (
        '<div class="tablewrap"><table class="areas"><thead><tr><th>Area</th><th class="num">Cases</th>'
        + "".join(f'<th>{esc(m["short"])}</th>' for m in meta.values())
        + "</tr></thead><tbody>" + "".join(area_rows) + "</tbody></table></div>"
    )

    # case catalogue
    def req_text(c):
        r = []
        if c.get("MinVer"):
            r.append(f'server ≥ {c["MinVer"]}')
        if c.get("ReplSet"):
            r.append("replica set")
        if c.get("MinNodes"):
            r.append(f'≥ {c["MinNodes"]} nodes')
        return ", ".join(r) if r else "none"

    case_html = []
    for a, cs in areas.items():
        if not cs:
            continue
        intro = intros.get(a, "")
        case_html.append(f'<section class="area" id="area-{esc(a)}" data-area="{esc(a)}"><h3>{esc(AREA_TITLES.get(a, a))} <span class="cnt">{len(cs)} case{"" if len(cs) == 1 else "s"}</span></h3>')
        if intro:
            case_html.append(f'<p class="areaintro">{md_inline(intro)}</p>')
        for c in cs:
            sts = c["status"]
            worst = next((s for s in ["FAIL", "ERROR", "WARN", "KNOWN", "SKIP", "PASS"] if s in sts.values()), "PASS")
            dots = "".join(
                f'<span class="dot dot-{sts[k]}" title="{esc(meta[k]["short"])}: {sts[k]}"><span aria-hidden="true">{ICON[sts[k]]}</span><span class="sr">{esc(meta[k]["short"])} {sts[k]}</span></span>'
                for k, *_ in ENVS
            )
            # details: per-environment table
            rows = []
            for key, _, short, long_ in ENVS:
                r = results[key][c["ID"]]
                det = r.get("Detail", "")
                kn = c.get("Known") or FIXED_KNOWN.get(c["ID"])
                if kn:  # results recorded before a reason was corrected carry the old text
                    det = re.sub(r"\(known difference: .*\)\s*$", "(known difference: " + kn + ")", det, flags=re.S)
                tm = f'{r.get("DirectMs", 0)} / {r.get("ProxyMs", 0)} ms' if (r.get("DirectMs") or r.get("ProxyMs")) else "–"
                rows.append(
                    f'<tr><th scope="row">{esc(short)}</th><td>{chip(r["Status"], True)}</td><td class="tm">{tm}</td><td class="det">{esc(det) if det else "—"}</td></tr>'
                )
            chips = "".join(f'<span class="op api">{esc(x)}</span>' for x in c["api"]) + "".join(f'<span class="op">{esc(x)}</span>' for x in c["ops"])
            known = f'<p class="known"><strong>Documented difference:</strong> {esc(c["Known"])}</p>' if c.get("Known") else ""
            if not known and c["ID"] in FIXED_KNOWN:
                known = f'<p class="known"><strong>Fixed.</strong> Until 2026-12-10 this case was a documented difference: {esc(FIXED_KNOWN[c["ID"]])}. It now passes with the fix and guards it.</p>'
            compared = "Return values and errors, and the state of every collection, index and view in the case's database." if not c.get("NoSnap") else "Return values and errors. The database state is <strong>not</strong> compared (the server returns this state in a varying order)."
            tmo = f' · timeout {c["TimeoutSeconds"]} s per side' if c.get("TimeoutSeconds") else ""
            search = " ".join([c["ID"], c["Name"], c["Area"], " ".join(c["api"]), " ".join(c["ops"])]).lower()
            case_html.append(
                f'<details class="case" id="case-{c["ID"]}" data-worst="{worst}" data-search="{esc(search)}" data-st="{" ".join(sorted(set(sts.values())))}">'
                f'<summary><span class="cid">{c["ID"]}</span><span class="cname">{esc(c["Name"])}</span><span class="dots">{dots}</span></summary>'
                f'<div class="cbody">{known}'
                f'<dl class="kv"><dt>Operations exercised</dt><dd class="chips">{chips or "—"}</dd>'
                f'<dt>Needs</dt><dd>{esc(req_text(c))}{tmo}</dd>'
                f'<dt>Compared</dt><dd>{compared}</dd></dl>'
                f'<table class="envres"><thead><tr><th>Environment</th><th>Result</th><th title="time of the direct side / the proxy side">Direct / proxy</th><th>Detail</th></tr></thead><tbody>{"".join(rows)}</tbody></table>'
                f'<div class="srchead"><span>Test code · {esc(c["srcfile"])}:{c["srcline"]}</span></div>'
                f'<pre class="src"><code>{esc(c["src"])}</code></pre></div></details>'
            )
        case_html.append("</section>")

    area_filter = "".join(f'<option value="{esc(a)}">{esc(AREA_TITLES.get(a, a))} ({len(cs)})</option>' for a, cs in areas.items() if cs)

    legend = "".join(f'<li>{chip(st, True)} <span>{esc(MEANING[st])}</span></li>' for st in STATUSES)

    kpi = f"""
    <div class="kpis">
      <div class="kpi"><div class="kv1">{n_cases}</div><div class="kl">test cases in {len([a for a in areas.values() if a])} areas</div></div>
      <div class="kpi"><div class="kv1">0</div><div class="kl">FAIL or ERROR in the final runs, on any environment</div></div>
      <div class="kpi"><div class="kv1">4</div><div class="kl">documented differences (3 fixed and deployed, 1 not built)</div></div>
      <div class="kpi"><div class="kv1">{totals['eaf'].get('PASS', 0)}/{n_cases - totals['eaf'].get('SKIP', 0)}</div><div class="kl">runnable cases pass on Atlas with the fix deployed (the other is I07)</div></div>
    </div>"""

    doc = TEMPLATE
    doc = doc.replace("{{KPI}}", kpi)
    doc = doc.replace("{{ENVTABLE}}", env_table)
    doc = doc.replace("{{AREATABLE}}", area_table)
    doc = doc.replace("{{LEGEND}}", legend)
    doc = doc.replace("{{AREAOPTIONS}}", area_filter)
    doc = doc.replace("{{CASES}}", "\n".join(case_html))
    doc = doc.replace("{{STATUSOPTIONS}}", "".join(f'<option value="{s}">{s}</option>' for s in STATUSES))
    out = DOCS / "compatibility-report.html"
    out.write_text(doc)
    print(f"wrote {out} ({len(doc) // 1024} KiB, {n_cases} cases)")

    md = build_markdown(catalog, areas, results, meta, totals, intros, n_cases)
    out_md = DOCS / "compatibility-report.md"
    out_md.write_text(md)
    print(f"wrote {out_md} ({len(md) // 1024} KiB)")


def build_markdown(catalog, areas, results, meta, totals, intros, n_cases):
    """The same report as the HTML page, as Markdown: no test code (it is in cases_*.go, with file and line given)."""
    def cell(s):
        return str(s).replace("|", "\\|").replace("\n", " ")

    def sym(st):
        return ICON[st]

    L = []
    w = L.append
    w("# MongoDB API compatibility test report\n")
    w("Does an application get the same answers, the same errors and the same data through the proxy "
      "(`mongodb-atlas-proxy`, built on top of [mongobetween](https://github.com/coinbase/mongobetween)) as it gets from "
      f"MongoDB directly? {n_cases} cases run once on each path, on identical data, and compared field by field.\n")
    w("* Runs: 2026-12-10 and 2026-12-11")
    w("* Suite: `tests/compat/` (Go, driver 1.14.0)")
    w("* Proxy: telemetry build v2 (before) and the same build with the wire-version fix (deployed to EC2 on 2026-12-11)")
    w("* The same report as an interactive page, with the test code of every case: [compatibility-report.html](compatibility-report.html)\n")

    w("## Summary\n")
    w("No case failed on any server or on Atlas. Four differences were found and each has a case in the suite. Three of them "
      "came from how the proxy answers the connection handshake. The fix for those three is now deployed on EC2 and, on Atlas, "
      f"{totals['eaf'].get('PASS', 0)} of {n_cases} cases pass. The fourth, secondary reads, is a feature the proxy does not have yet, "
      "so it stays a documented difference.\n")
    w("### Results by environment\n")
    w("| Environment | " + " | ".join(f"{sym(s)} {s}" for s in STATUSES) + " |")
    w("|---|" + "---:|" * len(STATUSES))
    for key, _, short, long_ in ENVS:
        t = totals[key]
        w(f"| {cell(long_)} | " + " | ".join(str(t.get(s, 0) or "·") for s in STATUSES) + " |")
    w("\nCounts are cases. The first four rows ran on the proxy build from before the fix (the three handshake differences show as "
      "KNOWN there). The last two rows ran with the fix: first against a local server, then on Atlas through the proxy deployed on EC2.\n")
    w("### What the statuses mean\n")
    for s in STATUSES:
        w(f"* **{sym(s)} {s}**: {MEANING[s]}")
    w("\n**Read these before relying on the numbers.**\n")
    w("* The first Atlas run (before the fix) recorded one WARN (G10, an error message that contained a transaction number). The "
      "comparison was fixed afterwards, and the second Atlas run, which covers the whole suite, has no WARN. Both runs are shown.")
    w("* The 5.0 run recorded one WARN of the same kind; it was fixed in the comparison and the transaction cases pass when rerun.")
    w("* SKIPs are cases the server cannot run: on 5.0 they need a newer server, and on one node the secondary read cases need more members.")
    w("* Timings in the case details are a by-product of the runs, not a performance measurement.\n")

    w("## Differences found\n")
    w("The first three are fixed and their cases now guard the fix. I07 stays KNOWN with its reason.\n")
    w("| Case | What differed | Cause | Effect on an application | Status |")
    w("|---|---|---|---|---|")
    w("| A03 | `isMaster` reports `maxWireVersion` 8. The server reports 13 (MongoDB 5.0) or 25 (8.0). | The proxy answers the legacy handshake itself with a fixed reply (`proxy/mongo/ismaster.go`). | Drivers treat the server as MongoDB 4.2 and do not enable newer features. | Fixed, passes on Atlas |")
    w("| W05 | Snapshot sessions fail on the client with \"snapshot reads require MongoDB 5.0 or later\". | Same fixed wire version: the driver checks it before sending anything. | `snapshot: true` sessions cannot be used. | Fixed, passes on Atlas |")
    w("| K02 | A client that sets the Stable API (`serverApi`) cannot use the proxy at all. | Such a driver handshakes and monitors with `hello`. The proxy forwards it unchanged, with the client metadata, over a pooled connection that has already done its handshake. The server answers `ClientMetadataCannotBeMutated`. **This is not a wire-version problem**; it was first attributed to it by mistake. | Every operation fails with a server selection timeout after 20 s. | Fixed, passes on Atlas |")
    w("| I07 | A read with a secondary read preference is served by the primary. | Replica set routing is not built (listed as not built in the README). | Reads never use secondaries. The answers are still correct. | Not built (skipped on one node) |")
    w("\nHeld up: multi-document transactions (commit, abort, write conflicts and retries, 20 at once, 10,000 inserts in one), bulk writes "
      "of 45,000 operations with partial failure, cursors with thousands of `getMore` calls and 40 open at once, change streams with "
      "resume, tailable cursors, unacknowledged writes, 60 MB messages, retryable write replay, GridFS and every BSON type.\n")

    w("## What change fixes the wire-version issue\n")
    w("Two changes in the proxy, both in how it answers the handshake. They are part of this repository (`proxy/mongo/ismaster.go`, "
      "`proxy/mongo/command.go`), were tested before the rename to mongodb-atlas-proxy, and were deployed to the EC2 proxy on 2026-12-11.\n")
    w("> **Correction.** An earlier version of this report said that A03, K02 and W05 had one cause, the fixed `maxWireVersion` 8. That is "
      "true for A03 and W05 only. K02 was reproduced locally and fails for the reason below; a wire version of 8 plays no part in it.\n")
    w("### 1. Report the servers' real wire versions (fixes A03, W05)\n")
    w("`proxy/mongo/ismaster.go` hard-coded `maxWireVersion: 8` and `minWireVersion: 0`. Drivers gate features on that number, for example "
      "snapshot reads (13), the retryable-error labels (9), sending the read preference in the command (13). The numbers now come from "
      "the proxy's own view of the upstream servers:\n")
    w("* `maxWireVersion` = the lowest `maxWireVersion` among the discovered servers, because a client can be routed to any of them.")
    w("* `minWireVersion` = the highest `minWireVersion` among them.")
    w("* If no server has been discovered yet, the old 0 / 8 is kept, so behaviour at start-up does not change.\n")
    w("The call site in `proxy/server/connection.go` already has the topology (`client.Description()`), so it passes the whole description "
      "instead of only its `Kind`. The values follow the cluster: after an Atlas version change the proxy reports the new range on the "
      "next topology update, and clients pick it up at their next heartbeat (every 10 s by default).\n")
    w("### 2. Answer `hello` in the proxy, the way `isMaster` is answered (fixes K02)\n")
    w("The proxy recognised only `isMaster` and `ismaster` as a handshake (`IsIsMasterDoc` in `proxy/mongo/command.go`). A driver using the "
      "Stable API or load balancing sends `hello` instead, so the proxy forwarded it. The pooled connection to the server has already "
      "done its own handshake, and the server refuses a second one that carries client metadata. Changes:\n")
    w("* `IsIsMasterDoc` also accepts `hello`.")
    w("* `IsMasterResponse` takes the request, and replies in its format: OP_REPLY for the legacy OP_QUERY handshake, OP_MSG for an OP_MSG `isMaster` or `hello` (the old code always sent OP_REPLY).")
    w("* The reply never contains `topologyVersion`. Without it drivers poll the proxy every heartbeat interval instead of opening a streaming (awaitable) heartbeat, which the proxy cannot relay.")
    w("* The reply also gains `isWritablePrimary` and `readOnly`, so the fields a client reads from `hello` match the server's.\n")
    w("**Why not only strip the `client` field and keep forwarding?** That was tried first and K02 passed. But a forwarded `hello` also "
      "carries `topologyVersion` and `maxAwaitTimeMS`, which ask the server to hold the reply for up to 10 s. During testing one "
      "long-running proxy returned a stale `hello` reply to a later `listCollections`. It could not be reproduced in four retries and "
      "the cause is not proven, but answering `hello` locally removes that path, so that was chosen.\n")
    w("### Files changed\n")
    w("| File | Change |\n|---|---|")
    w("| `proxy/mongo/ismaster.go` | `wireVersions(topology)` added. `IsMasterResponse(request, topology)` replaces `(responseTo, kind)` and returns OP_MSG or OP_REPLY. `isWritablePrimary` and `readOnly` added to the mongos-style document. |")
    w("| `proxy/mongo/command.go` | `IsIsMasterDoc` treats `hello` as a handshake. |")
    w("| `proxy/server/connection.go` | Passes `msg.Op` and `client.Description()` to `IsMasterResponse`. |")
    w("| `proxy/mongo/ismaster_test.go` | Updated for the new signature. New tests: wire versions follow the servers, the lowest maximum wins, nothing discovered gives 0 / 8, and `hello` is answered locally in OP_MSG, without `topologyVersion`, addressed to the request. |")
    w("\n### How it was checked\n")
    w("* Unit tests in `mongo/` pass.")
    w("* Against a fresh container (MongoDB 8.0.40), a Stable API client through the original proxy never connects (repeated `ClientMetadataCannotBeMutated` heartbeats, then a server selection timeout). Through the patched proxy it connects, reports `maxWireVersion` 25, and inserts.")
    w("* The whole suite through the patched proxy, 8.0.40 one-node replica set: **155 PASS, 2 SKIP** (the secondary-read cases need three nodes). A03, K02 and W05 pass.")
    w("* The whole suite on Atlas (8.0.40, 3 nodes) from EC2, through the deployed proxy with the fix: **156 PASS, 1 KNOWN** (I07). The `Known` text had been removed from A03, K02 and W05 beforehand, so a failure there would have shown as FAIL. K02 took 55 ms through the proxy; on the old proxy it spent about 80 s on timeouts. No scratch database was left on the cluster afterwards.\n")
    w("> **Not yet done.** The patched proxy has not been run on MongoDB 5.0 or on the local three-node set. The stale `hello` reply seen once "
      "on a long-running prototype has not been explained and did not appear in the Atlas run. The existing Go tests "
      "`TestRoundTripProcessError` and `TestProxyWithDynamicConfig` failed on the machine where this was tested, and failed identically on "
      "the unmodified upstream code, so they said nothing about the patch. Both were made robust later in this repository (see `NOTICE` in "
      "the repository root); the compatibility results were not repeated afterwards.\n")
    w("Side effects to expect: a `hello` sent to the `admin` database, which is what drivers send, now gets the proxy's own reply, as "
      "`isMaster` already did. **Sent to any other database** (for example `mongosh`'s `db.hello()` from a non-admin database) it is still "
      "forwarded, and the tool receives the real replica-set reply including `setName` and the member list. This was found on 2026-12-11 "
      "and is not fixed. The telemetry counts the locally answered handshake as a locally answered request.\n")
    w("Operational note found during the deployment: the proxy exits at start-up when its first ping to Atlas fails, and systemd then "
      "restarts it about every 30 s. It recovered by itself once the cluster was reachable again.\n")

    w("## Coverage by area\n")
    w("Each cell shows the number of cases per status in that environment, in the order " + ", ".join(f"{sym(s)} {s}" for s in STATUSES) + "; zero counts are left out.\n")
    w("| Area | Cases | " + " | ".join(cell(m["short"]) for m in meta.values()) + " |")
    w("|---|---:|" + "---|" * len(meta))
    for a, cs in areas.items():
        if not cs:
            continue
        ids = f'{cs[0]["ID"]}–{cs[-1]["ID"]}' if len(cs) > 1 else cs[0]["ID"]
        cols = []
        for key in meta:
            cnt = Counter(c["status"][key] for c in cs)
            cols.append(" ".join(f"{sym(s)}{cnt[s]}" for s in STATUSES if cnt.get(s)))
        w(f"| {cell(AREA_TITLES.get(a, a))} ({ids}) | {len(cs)} | " + " | ".join(cols) + " |")

    w(f"\n## All {n_cases} test cases\n")
    w("Each case is one Go function, run once on a direct client and once on a proxy client against separate scratch databases. "
      "The status columns are the environments, in the order of the results table: " + "; ".join(f"**{m['short']}**" for m in meta.values()) +
      ". The source column gives the file and line of the test code.\n")
    for a, cs in areas.items():
        if not cs:
            continue
        w(f"### {AREA_TITLES.get(a, a)} ({len(cs)})\n")
        if intros.get(a):
            w(intros[a] + "\n")
        w("| ID | Case | " + " | ".join(cell(m["short"]) for m in meta.values()) + " | Source |")
        w("|---|---|" + ":-:|" * len(meta) + "---|")
        for c in cs:
            w(f'| {c["ID"]} | {cell(c["Name"])} | ' + " | ".join(sym(c["status"][k]) for k in meta) + f' | `{c["srcfile"]}:{c["srcline"]}` |')
        w("")
    w("Legend: " + ", ".join(f"{sym(s)} {s}" for s in STATUSES) + ".\n")

    w("## Cases that are not a plain PASS\n")
    w("Every case whose result in at least one environment is something other than PASS, with the detail recorded for it.\n")
    shown = 0
    for c in catalog:
        if all(v == "PASS" for v in c["status"].values()):
            continue
        shown += 1
        w(f'### {c["ID"]}: {c["Name"]}\n')
        kn = c.get("Known")
        if kn:
            w(f"**Documented difference:** {kn}\n")
        elif c["ID"] in FIXED_KNOWN:
            w(f"**Fixed.** Until 2026-12-10 this case was a documented difference: {FIXED_KNOWN[c['ID']]}. It now passes with the fix and guards it.\n")
        w("| Environment | Result | Detail |\n|---|---|---|")
        for key, _, short, long_ in ENVS:
            r = results[key][c["ID"]]
            det = r.get("Detail", "")
            k2 = c.get("Known") or FIXED_KNOWN.get(c["ID"])
            if k2:
                det = re.sub(r"\(known difference: .*\)\s*$", "(known difference: " + k2 + ")", det, flags=re.S)
            w(f'| {cell(short)} | {sym(r["Status"])} {r["Status"]} | {cell(det) if det else "—"} |')
        w("")
    w(f"({shown} cases.)\n")

    w("## Method\n")
    w("1. A case is a Go function that makes MongoDB calls through the official driver and returns what an application would observe.")
    w("2. The harness runs it twice with the same inputs: on a client connected to the server, and on a client connected to the proxy. Each side uses its own scratch database (`pc<run>_<case>_d` and `_p`), dropped before and after. The server behind both sides is the same, so any difference comes from the proxy.")
    w("3. Results and the final state of the database (documents, indexes, options, views) become ordered BSON trees. Values that change on every run are normalised: generated ids are numbered by first appearance, database names become `<db>`, and cursor ids, session ids, timestamps and transaction numbers are masked.")
    w("4. The trees are compared field by field, in order, and the first difference is printed with its path. A difference only in an error message is a WARN.\n")
    w("Checks on the harness itself:\n")
    w("* **Controls that must fail:** two cases built to differ (one in a returned value, one only in database state) both reported FAIL.")
    w("* **Noise floor:** with the same server on both sides, 155 cases PASS and 2 SKIP, with no difference.")
    w("* Two cases were unstable by themselves and were fixed in the test: a time-series collection returns fields in a varying order (its state is not compared, G07), and a secondary read was stale unless the seed waited for all nodes (I02).\n")
    w("### Environments\n")
    w("| Environment | Server | Purpose |\n|---|---|---|")
    w("| Local Docker | MongoDB 5.0.31, 1-node replica set | Oldest server version we care about; transactions and change streams. |")
    w("| Local Docker | MongoDB 8.0.40, 1-node replica set | Same version as the Atlas cluster. Also used for the first test of the fix. |")
    w("| Local Docker | MongoDB 8.0.40, 3-node replica set | Secondary reads, replication, write concern `w:3`. |")
    w("| EC2, ap-south-1 | Atlas, MongoDB 8.0.40, 3 nodes | The real target, through the deployed proxy. Run twice: 2026-12-10 on the build from before the fix, 2026-12-11 on the build with the fix. Scratch databases were dropped afterwards (0 left after each run). |\n")

    w("## Not covered, and why\n")
    w("| Area | Reason |\n|---|---|")
    for a, b in [
        ("Authentication and TLS between application and proxy", "The proxy accepts plain connections and holds the Atlas credentials itself."),
        ("Sharded clusters", "Atlas M10 is a replica set."),
        ("Client-side field level encryption, Queryable Encryption", "Needs a key vault and libmongocrypt."),
        ("Atlas Search and Vector Search", "Needs Atlas and a search index."),
        ("`mapReduce`, `$where`, `$function`, `$accumulator`", "Server-side JavaScript: deprecated and often disabled."),
        ("`maxTimeMS` expiry, TTL expiry, `transactionLifetimeLimitSeconds`", "Needs a long or failure-injected run."),
        ("Failover or a proxy restart during a cursor, transaction or change stream", "Needs fault injection; belongs in a resilience test."),
        ("Wire compression in use", "The proxy's handshake reply does not offer it, so drivers do not use it (K01 shows the client still works)."),
        ("Exhaust cursors and streaming `hello`", "Not used by current drivers against a server that answers like the proxy does."),
        ("Performance overhead", "Measured by the simulator runs, not here."),
    ]:
        w(f"| {a} | {b} |")
    w("\nEach Atlas run also added load to the cluster: about 150,000 inserted documents, one 60 MB write and about 150 connections, all in scratch databases.\n")

    w("## Reproduce\n")
    w("```\n# local server and proxy\ncd tests/compat\n"
      "COMPAT_DIRECT_URI='mongodb://localhost:27117/?replicaSet=rs0' go run . -proxy mongodb://127.0.0.1:27116/\n\n"
      "# options: -only <regexp>  -skip <regexp>  -list  -v  -report file.json  -keep  -selftest  -catalog file.json\n\n"
      "# Atlas, from the EC2 host (reads the URI from the proxy's root-only env file; credentials never appear on a command line)\n"
      "bash ec2/compat_atlas.sh\n\n"
      "# rebuild both reports\ngo run . -catalog report/catalog.json && python3 report/gen_report.py\n```\n")
    w("Files: [test-plan.md](test-plan.md) (the plan), [`tests/compat/`](../../tests/compat/) (the suite), [`tests/compat/results/*.json`](../../tests/compat/results/) (the raw results behind the reports).\n")
    w("_Generated from `results/*.json`, the case catalogue and the test sources by `report/gen_report.py`._")
    return "\n".join(L) + "\n"


TEMPLATE = (HERE / "template.html").read_text() if (HERE / "template.html").exists() else ""

if __name__ == "__main__":
    main()
