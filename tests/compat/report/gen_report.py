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
    ("atlas", "atlas-8.0.40.json", "Atlas 8.0.40", "MongoDB Atlas 8.0.40, 3-node replica set, through the proxy"),
]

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


def lede_text(t, n):
    bad = t.get("FAIL", 0) + t.get("ERROR", 0)
    s = f"On MongoDB Atlas 8.0.40 (3 nodes), through the proxy, {t.get('PASS', 0)} of {n} cases give the same answers, errors and data as a direct connection."
    if bad:
        s += f" {bad} case{'s' if bad != 1 else ''} failed."
    else:
        s += " No case failed."
    if t.get("KNOWN"):
        s += f" {t['KNOWN']} documented difference{'s' if t['KNOWN'] != 1 else ''} remain{'s' if t['KNOWN'] == 1 else ''}."
    return s


def not_pass(catalog, res):
    return [c for c in catalog if res[c["ID"]]["Status"] not in ("PASS", "SKIP")]


def diffs_html(catalog, res):
    rows = not_pass(catalog, res)
    if not rows:
        return "<p>No case differs: every runnable case passes.</p>"
    body = "".join(
        f'<tr><td><a href="#case-{c["ID"]}">{c["ID"]}</a></td><td>{esc(c["Name"])}</td><td>{esc(res[c["ID"]]["Status"])}</td>'
        f'<td>{esc(c.get("Known") or res[c["ID"]].get("Detail", ""))}</td></tr>'
        for c in rows
    )
    return f'<div class="tablewrap"><table class="diffs"><thead><tr><th>Case</th><th>What</th><th>Status</th><th>Reason or detail</th></tr></thead><tbody>{body}</tbody></table></div>'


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
                kn = c.get("Known")
                if kn:  # a result recorded before a reason was reworded carries the old text
                    det = re.sub(r"\(known difference: .*\)\s*$", "(known difference: " + kn + ")", det, flags=re.S)
                tm = f'{r.get("DirectMs", 0)} / {r.get("ProxyMs", 0)} ms' if (r.get("DirectMs") or r.get("ProxyMs")) else "–"
                rows.append(
                    f'<tr><th scope="row">{esc(short)}</th><td>{chip(r["Status"], True)}</td><td class="tm">{tm}</td><td class="det">{esc(det) if det else "—"}</td></tr>'
                )
            chips = "".join(f'<span class="op api">{esc(x)}</span>' for x in c["api"]) + "".join(f'<span class="op">{esc(x)}</span>' for x in c["ops"])
            known = f'<p class="known"><strong>Documented difference:</strong> {esc(c["Known"])}</p>' if c.get("Known") else ""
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

    t0 = totals["atlas"]
    n_known = t0.get("KNOWN", 0)
    kpi = f"""
    <div class="kpis">
      <div class="kpi"><div class="kv1">{n_cases}</div><div class="kl">test cases in {len([a for a in areas.values() if a])} areas</div></div>
      <div class="kpi"><div class="kv1">{t0.get("FAIL", 0) + t0.get("ERROR", 0)}</div><div class="kl">FAIL or ERROR</div></div>
      <div class="kpi"><div class="kv1">{n_known}</div><div class="kl">documented differences</div></div>
      <div class="kpi"><div class="kv1">{t0.get("PASS", 0)}/{n_cases - t0.get("SKIP", 0)}</div><div class="kl">runnable cases pass on Atlas</div></div>
    </div>"""
    lede = lede_text(totals["atlas"], n_cases)
    diffs = diffs_html(catalog, results["atlas"])

    doc = TEMPLATE
    doc = doc.replace("{{KPI}}", kpi)
    doc = doc.replace("{{LEDE}}", esc(lede))
    doc = doc.replace("{{DIFFS}}", diffs)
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

    res = results["atlas"]
    L = []
    w = L.append
    w("# MongoDB API compatibility test report\n")
    w("Does an application get the same answers, the same errors and the same data through the proxy "
      "(`mongodb-atlas-proxy`, built on top of [mongobetween](https://github.com/coinbase/mongobetween)) as it gets from "
      f"MongoDB directly? {n_cases} cases run once on each path, on identical data, and compared field by field.\n")
    w("* Server: MongoDB Atlas 8.0.40, 3-node replica set")
    w("* Suite: `tests/compat/` (Go, driver 1.14.0)")
    w("* The same report as an interactive page, with the test code of every case: [compatibility-report.html](compatibility-report.html)\n")

    w("## Summary\n")
    w(lede_text(totals["atlas"], n_cases) + "\n")
    w("### Results\n")
    w("| | " + " | ".join(f"{sym(s)} {s}" for s in STATUSES) + " |")
    w("|---|" + "---:|" * len(STATUSES))
    for key, _, short, long_ in ENVS:
        t = totals[key]
        w(f"| {cell(long_)} | " + " | ".join(str(t.get(s, 0) or "·") for s in STATUSES) + " |")
    w("\nCounts are cases.\n")
    w("### What the statuses mean\n")
    for s in STATUSES:
        w(f"* **{sym(s)} {s}**: {MEANING[s]}")
    w("\nTimings in the case details are a by-product of the run, not a performance measurement.\n")

    w("## Differences found\n")
    rows = not_pass(catalog, res)
    if rows:
        w("| Case | What | Status | Reason or detail |")
        w("|---|---|---|---|")
        for c in rows:
            w(f'| {c["ID"]} | {cell(c["Name"])} | {res[c["ID"]]["Status"]} | {cell(c.get("Known") or res[c["ID"]].get("Detail", ""))} |')
        w("")
    else:
        w("No case differs: every runnable case passes.\n")
    w("Held up: multi-document transactions (commit, abort, write conflicts and retries, 20 at once, 10,000 inserts in one), bulk writes "
      "of 45,000 operations with partial failure, cursors with thousands of `getMore` calls and 40 open at once, change streams with "
      "resume, tailable cursors, unacknowledged writes, 60 MB messages, retryable write replay, GridFS and every BSON type.\n")

    w("## Coverage by area\n")
    w("Each cell shows the number of cases per status, in the order " + ", ".join(f"{sym(s)} {s}" for s in STATUSES) + "; zero counts are left out.\n")
    w("| Area | Cases | Result |")
    w("|---|---:|---|")
    for a, cs in areas.items():
        if not cs:
            continue
        ids = f'{cs[0]["ID"]}–{cs[-1]["ID"]}' if len(cs) > 1 else cs[0]["ID"]
        cnt = Counter(c["status"]["atlas"] for c in cs)
        w(f"| {cell(AREA_TITLES.get(a, a))} ({ids}) | {len(cs)} | " + " ".join(f"{sym(s)}{cnt[s]}" for s in STATUSES if cnt.get(s)) + " |")

    w(f"\n## All {n_cases} test cases\n")
    w("Each case is one Go function, run once on a direct client and once on a proxy client against separate scratch databases. "
      "The source column gives the file and line of the test code.\n")
    for a, cs in areas.items():
        if not cs:
            continue
        w(f"### {AREA_TITLES.get(a, a)} ({len(cs)})\n")
        if intros.get(a):
            w(intros[a] + "\n")
        w("| ID | Case | Result | Source |")
        w("|---|---|:-:|---|")
        for c in cs:
            w(f'| {c["ID"]} | {cell(c["Name"])} | {sym(c["status"]["atlas"])} | `{c["srcfile"]}:{c["srcline"]}` |')
        w("")
    w("Legend: " + ", ".join(f"{sym(s)} {s}" for s in STATUSES) + ".\n")

    shown = [c for c in catalog if c["status"]["atlas"] != "PASS"]
    if shown:
        w("## Cases that are not a plain PASS\n")
        for c in shown:
            r = res[c["ID"]]
            det = r.get("Detail", "")
            if c.get("Known"):
                det = re.sub(r"\(known difference: .*\)\s*$", "(known difference: " + c["Known"] + ")", det, flags=re.S)
            w(f'### {c["ID"]}: {c["Name"]}\n')
            if c.get("Known"):
                w(f"**Documented difference:** {c['Known']}\n")
            w(f'{sym(r["Status"])} {r["Status"]}: {cell(det) if det else "—"}\n')

    w("## Method\n")
    w("1. A case is a Go function that makes MongoDB calls through the official driver and returns what an application would observe.")
    w("2. The harness runs it twice with the same inputs: on a client connected to the server, and on a client connected to the proxy. Each side uses its own scratch database (`pc<run>_<case>_d` and `_p`), dropped before and after. The server behind both sides is the same, so any difference comes from the proxy.")
    w("3. Results and the final state of the database (documents, indexes, options, views) become ordered BSON trees. Values that change on every run are normalised: generated ids are numbered by first appearance, database names become `<db>`, and cursor ids, session ids, timestamps and transaction numbers are masked.")
    w("4. The trees are compared field by field, in order, and the first difference is printed with its path. A difference only in an error message is a WARN.\n")
    w("Checks on the harness itself:\n")
    w("* **Controls that must fail:** two cases built to differ (one in a returned value, one only in database state) both report FAIL (`-selftest`).")
    w("* **Noise floor:** run with the same server on both sides, every runnable case must PASS.\n")
    w("### Environment\n")
    w("| Server | Purpose |\n|---|---|")
    w("| MongoDB Atlas 8.0.40, 3 nodes | The real target, through the proxy. The scratch databases of the run are dropped afterwards. |\n")

    w("## Not covered, and why\n")
    w("| Area | Reason |\n|---|---|")
    for a, b in [
        ("Authentication and TLS between application and proxy", "Not part of this suite; the unit and integration tests and the driver matrix cover them."),
        ("Sharded clusters", "Atlas M10 is a replica set."),
        ("Client-side field level encryption, Queryable Encryption", "Needs a key vault and libmongocrypt."),
        ("Atlas Search and Vector Search", "Needs Atlas and a search index."),
        ("`mapReduce`, `$where`, `$function`, `$accumulator`", "Server-side JavaScript: deprecated and often disabled."),
        ("`maxTimeMS` expiry, TTL expiry, `transactionLifetimeLimitSeconds`", "Needs a long or failure-injected run."),
        ("Failover or a proxy restart during a cursor, transaction or change stream", "Needs fault injection; belongs in a resilience test."),
        ("Wire compression in use", "The proxy's handshake reply does not offer it, so drivers do not use it (K01 shows the client still works)."),
        ("Exhaust cursors and streaming `hello`", "Not used by current drivers against a server that answers like the proxy does."),
        ("Performance overhead", "Measured separately; see the test results."),
    ]:
        w(f"| {a} | {b} |")
    w("\nA run adds load to the cluster: about 150,000 inserted documents, one 60 MB write and about 150 connections, all in scratch databases.\n")

    w("## Reproduce\n")
    w("```\n# a local server and proxy\ncd tests/compat\n"
      "COMPAT_DIRECT_URI='mongodb://localhost:27117/?replicaSet=rs0' go run . -proxy mongodb://127.0.0.1:27116/\n\n"
      "# options: -only <regexp>  -skip <regexp>  -list  -v  -report file.json  -keep  -selftest  -catalog file.json\n\n"
      "# Atlas, through a running proxy (the URI is read from the environment, never from a command line)\n"
      "ATLAS_URI='mongodb+srv://...' bash run_atlas.sh mongodb://proxy-host:27016/\n\n"
      "# rebuild both reports\ngo run . -catalog report/catalog.json && python3 report/gen_report.py\n```\n")
    w("Files: [test-plan.md](test-plan.md) (the plan), [`tests/compat/`](../../tests/compat/) (the suite), [`tests/compat/results/`](../../tests/compat/results/) (the raw results behind the reports).\n")
    w("_Generated from `results/*.json`, the case catalogue and the test sources by `report/gen_report.py`._")
    return "\n".join(L) + "\n"


TEMPLATE = (HERE / "template.html").read_text() if (HERE / "template.html").exists() else ""

if __name__ == "__main__":
    main()
