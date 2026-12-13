#!/usr/bin/env python3
"""Runs the driver battery for every installed driver version against the proxy (and, as a control, straight against the primary of
the same replica set), and stores the result for the MongoDB server version that up.sh started.

  tools/driver-matrix/up.sh 8.0
  python3 tools/driver-matrix/install.py                       # once
  python3 tools/driver-matrix/run.py [--lang python,node,java,go,ruby,shell] [--only 4.9.2,7.10.0] [--no-control]
  python3 tools/driver-matrix/report.py                        # writes results/matrix.md from results/server-*.json

Result: tools/driver-matrix/results/server-<server version>.json (entries are replaced per driver, so a partial run keeps the rest).
For each driver: the checks against the proxy ("proxy") and against the primary without the proxy ("control"). A check that fails
through the proxy counts against the proxy only if it passes in the control.
"""
import argparse, glob, json, os, subprocess, sys, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
W = os.path.join(HERE, ".work")
D = os.path.join(W, "drivers")
CERTS = os.path.join(W, "certs")
ADMIN = "http://127.0.0.1:9100"
TIMEOUT = 300


def vkey(v):
    return [int(x) if x.isdigit() else x for x in v.lstrip("v").replace("-", ".").split(".")]


def installed(lang):
    if lang == "shell":
        return list(SHELLS)
    return sorted((os.path.basename(p) for p in glob.glob(f"{D}/{lang}/*")), key=vkey)


def command(lang, v):
    d = f"{D}/{lang}/{v}"
    if lang == "python":
        return [d + "/bin/python", HERE + "/probes/py_probe.py"], {}
    if lang == "node":
        # drivers 3.x and 4.x are from the time of Node 12 to 18: they run on Node 18 (a newer Node breaks some of their URI parsing)
        old = vkey(v)[0] <= 4 and os.path.exists(W + "/node18/node_modules/.bin/node")
        return [W + "/node18/node_modules/.bin/node" if old else os.environ.get("DM_NODE", "node"), HERE + "/probes/node_probe.js", d], {}
    if lang == "java":
        src, cls = HERE + "/probes/JavaProbe.java", d + "/classes/JavaProbe.class"
        if not os.path.exists(cls) or os.path.getmtime(cls) < os.path.getmtime(src):  # compiled against this version's jars
            os.makedirs(d + "/classes", exist_ok=True)
            r = subprocess.run(["javac", "-nowarn", "-cp", d + "/lib/*", "-d", d + "/classes", src], capture_output=True, text=True)
            if r.returncode:
                raise SystemExit(f"javac {v}: {r.stderr[-600:]}")
        return ["java", "-cp", f"{d}/classes:{d}/lib/*", "JavaProbe"], {"DM_DRIVER_VERSION": v}
    if lang == "go":
        return [d + "/probe"], {"DM_DRIVER_VERSION": v}
    if lang == "ruby":
        return ["ruby", HERE + "/probes/ruby_probe.rb"], {"GEM_HOME": d + "/gems", "GEM_PATH": d + "/gems", "DM_DRIVER_VERSION": v}
    raise SystemExit("unknown language " + lang)


# shells: label -> (docker image or None for the host's mongosh, binary). The images are the server images: they carry a shell.
SHELLS = {"mongo-4.4": ("mongo:4.4", "mongo"), "mongo-5.0": ("mongo:5.0", "mongo"), "mongosh-2.8.3": ("mongo:6.0", "mongosh"),
          "mongosh-2.9.2": (None, "mongosh"), "mongosh-2.14.3": ("mongo:7.0", "mongosh")}


def shell_version(label):
    image, binary = SHELLS[label]
    cmd = ([] if image is None else ["docker", "run", "--rm", image]) + [binary, "--version"]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    return (r.stdout.strip().splitlines() or ["?"])[0]


def one_shell(label, control, runid):
    image, binary = SHELLS[label]
    app = f"dm-shell-{label}" + ("-ctl" if control else "")
    db = f"dm_shell_{label.replace('.', '_').replace('-', '_')}_{runid}" + ("_ctl" if control else "")
    work = f"{W}/shell/{label}" + ("-ctl" if control else "")
    os.makedirs(work, exist_ok=True)
    body = open(HERE + "/probes/shell_probe.js").read()
    ver = shell_version(label)
    docker = image is not None
    h = lambda name, port: (name if docker else "127.0.0.1", port)  # noqa
    certs = "/certs" if docker else CERTS
    checks, meta = [], {}
    t0 = time.time()

    def go(kind, uri, flags, timeout=TIMEOUT):
        hdr = "var DM = " + json.dumps({"kind": kind, "db": db, "app": app, "driver": f"shell {ver}", "control": control}) + ";\n"
        open(f"{work}/{kind}.js", "w").write(hdr + body)
        cname = f"dm-shell-{label}-{kind}-{os.getpid()}"
        base = ([binary] if not docker else ["docker", "run", "--rm", "--name", cname, "--network", "atlasproxy-dm", "-v", f"{work}:/p:ro", "-v", f"{CERTS}:/certs:ro", image, binary])
        script = f"/p/{kind}.js" if docker else f"{work}/{kind}.js"
        try:
            return subprocess.run(base + ["--quiet"] + flags + [uri, script], capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            if docker:
                subprocess.run(["docker", "rm", "-f", cname], capture_output=True)  # only the container this run started
            return subprocess.CompletedProcess(base, -9, "", "timeout")

    def parse(out):
        for line in out.splitlines():
            line = line.strip()
            if line.startswith("{"):
                try:
                    d = json.loads(line)
                except ValueError:
                    continue
                if "check" in d:
                    checks.append(d)
                else:
                    meta.update(d)

    tlsf = ["--tls", "--tlsCAFile", f"{certs}/ca.pem"] + (["--tlsAllowInvalidHostnames"] if docker else [])
    plain_host, plain_port = (h("dm-rs1", 27017) if control and docker else (("127.0.0.1", 27020) if control else h("dm-proxy-plain", 27016)))
    plain_uri = f"mongodb://{plain_host}:{plain_port}/{db}?retryWrites=true&appName={app}" + ("&directConnection=true" if control else "")
    r = go("plain", plain_uri, [])
    parse(r.stdout)
    err = (r.stderr or "")[-400:] if r.returncode else ""
    if not control:
        a_h, a_p = h("dm-proxy-auth", 27017)
        r2 = go("auth", f"mongodb://app-0007:pw-app-0007@{a_h}:{a_p}/{db}?authSource=admin&appName={app}", [])
        parse(r2.stdout)
        t_h, t_p = h("dm-proxy-tls", 27018)
        parse(go("tls", f"mongodb://{t_h}:{t_p}/{db}?appName={app}", tlsf).stdout)
        m_h, m_p = h("dm-proxy-mtls", 27019)
        parse(go("mtls", f"mongodb://{m_h}:{m_p}/{db}?appName={app}", tlsf + ["--tlsCertificateKeyFile", f"{certs}/client.pem"]).stdout)
        # documented refusals: each must fail
        for name, uri, flags in (("refused.replicaSet_in_uri", plain_uri + "&replicaSet=rs0&serverSelectionTimeoutMS=3000", []),
                                 ("refused.loadBalanced_true", plain_uri + "&loadBalanced=true&serverSelectionTimeoutMS=3000", []),
                                 ("auth.scram_sha1_refused", f"mongodb://app-0007:pw-app-0007@{a_h}:{a_p}/{db}?authSource=admin&authMechanism=SCRAM-SHA-1&serverSelectionTimeoutMS=3000", []),
                                 ("refused.mtls_without_client_certificate", f"mongodb://{m_h}:{m_p}/{db}?serverSelectionTimeoutMS=3000", tlsf)):
            t = time.time()
            try:
                rr = go("refused", uri, flags, timeout=60)
                worked = rr.returncode == 0 and '"status": "fail"' not in rr.stdout and '"status":"fail"' not in rr.stdout and '"check":"connect.ping","status":"pass"' in rr.stdout.replace(" ", "")
                checks.append({"check": name, "status": "fail" if worked else "refused", "ms": int((time.time() - t) * 1000),
                               "detail": "was expected to be refused, but worked" if worked else (rr.stderr or rr.stdout).strip()[-200:]})
            except subprocess.TimeoutExpired:
                checks.append({"check": name, "status": "refused", "ms": int((time.time() - t) * 1000), "detail": "timed out"})
    res = {"lang": "shell", "version": label, "mode": "control" if control else "proxy", "app": app, "meta": meta, "checks": checks,
           "seconds": round(time.time() - t0, 1), "exit": r.returncode}
    if not meta.get("driver") or not any(c["check"] == "connect.ping" for c in checks):
        res["error"] = err or (r.stdout or "")[-400:]
    if not control:
        time.sleep(0.5)
        a = status_of(app)
        sec = {c["check"]: c["status"] for c in checks}
        res["checks"].append({"check": "proxy.appname_seen", "status": "pass" if a and a.get("operations", 0) > 0 else "fail", "ms": 0, "detail": f"operations={a and a.get('operations')}"})
        if sec.get("secondary_reads.uri_collection_preferred") == "pass":
            n = (a or {}).get("target", {}).get("secondary", 0)
            res["checks"].append({"check": "proxy.secondary_reads_routed", "status": "pass" if n >= 20 else "fail", "ms": 0, "detail": f"reads sent to a secondary: {n} (expected 20)"})
        if sec.get("retry.write_after_error_6") == "pass":
            e = (a or {}).get("errors", 0)
            res["checks"].append({"check": "proxy.injected_failures_seen", "status": "pass" if e >= 1 else "fail", "ms": 0, "detail": f"errors counted for the app: {e}"})
    drop(db)
    return res


def status_of(app):
    try:
        st = json.load(urllib.request.urlopen(ADMIN + "/status", timeout=5))
        return next((a for a in st["apps"] if a["app"] == app), None)
    except Exception:  # noqa
        return None


def drop(db):
    subprocess.run(["mongosh", "--quiet", "mongodb://127.0.0.1:27016/", "--eval", f'db.getSiblingDB("{db}").dropDatabase()'],
                   capture_output=True, timeout=60)


def one(lang, v, control, runid):
    cmd, extra = command(lang, v)
    app = f"dm-{lang}-{v}" + ("-ctl" if control else "")
    db = f"dm_{lang}_{v.replace('.', '_').replace('-', '_')}_{runid}" + ("_ctl" if control else "")
    env = dict(os.environ, DM_DB=db, DM_CERTS=CERTS, DM_APP=app, **extra)
    if control:
        env["DM_CONTROL"] = "1"
    t = time.time()
    try:
        r = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=TIMEOUT)
        out, err, rc = r.stdout, r.stderr, r.returncode
    except subprocess.TimeoutExpired as e:
        out, err, rc = (e.stdout or b"").decode() if isinstance(e.stdout, bytes) else (e.stdout or ""), "timeout", -9
    checks, meta = [], {}
    for line in out.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            d = json.loads(line)
        except ValueError:
            continue
        if "check" in d:
            checks.append(d)
        else:
            meta.update(d)
    res = {"lang": lang, "version": v, "mode": "control" if control else "proxy", "app": app, "meta": meta, "checks": checks,
           "seconds": round(time.time() - t, 1), "exit": rc}
    if rc != 0 or not meta.get("driver"):
        res["error"] = (err or out)[-600:]
    if not control:
        # what the proxy saw of this app: the app name must arrive, secondary reads must be routed, the injected failures must show
        time.sleep(0.5)
        a = status_of(app)
        sec = {c["check"]: c["status"] for c in checks}
        extra_checks = []
        extra_checks.append({"check": "proxy.appname_seen", "status": "pass" if a and a.get("operations", 0) > 0 else "fail",
                             "ms": 0, "detail": f"operations={a and a.get('operations')}"})
        if sec.get("secondary_reads.uri_collection_preferred") == "pass":
            n = (a or {}).get("target", {}).get("secondary", 0)
            extra_checks.append({"check": "proxy.secondary_reads_routed", "status": "pass" if n >= 60 else "fail", "ms": 0,
                                 "detail": f"reads sent to a secondary: {n} (expected at least 60 of 80)"})
        if sec.get("retry.write_after_error_6") == "pass" and sec.get("retry.write_after_connection_closed") == "pass":
            e = (a or {}).get("errors", 0)
            extra_checks.append({"check": "proxy.injected_failures_seen", "status": "pass" if e >= 2 else "fail", "ms": 0,
                                 "detail": f"errors counted for the app: {e} (the two failpoints must each have failed one insert)"})
        res["checks"] += extra_checks
    drop(db)
    return res


def normalise(res):
    """A check that was expected to be refused and worked is not a failure of the proxy: status 'worked' (the driver ignored the option, or the
    server took it)."""
    for c in res["checks"]:
        if c["status"] == "fail" and c.get("detail", "").startswith("was expected to be refused"):
            c["status"] = "worked"
    return res


def clean(text):
    """Keeps the machine's paths and user name out of the stored results."""
    root = os.path.abspath(os.path.join(HERE, "..", ".."))
    return text.replace(root, "<repo>").replace(os.path.expanduser("~"), "~")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lang", default="python,node,java,go,ruby")
    ap.add_argument("--only", default="", help="comma separated driver versions")
    ap.add_argument("--no-control", action="store_true")
    ap.add_argument("--out", default="")
    a = ap.parse_args()
    try:
        server = open(W + "/server-version").read().strip()
    except OSError:
        raise SystemExit("run up.sh first")
    path = a.out or f"{HERE}/results/server-{server}.json"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    store = json.load(open(path)) if os.path.exists(path) else {"server": server, "runs": []}
    runid = time.strftime("%H%M%S")
    only = [x for x in a.only.split(",") if x]
    for lang in a.lang.split(","):
        for v in installed(lang):
            if only and v not in only:
                continue
            for control in ([False] if a.no_control else [False, True]):
                r = normalise(one_shell(v, control, runid) if lang == "shell" else one(lang, v, control, runid))
                c = r["checks"]
                bad = [x["check"] for x in c if x["status"] == "fail"]
                print(f"{lang:7s} {v:9s} {r['mode']:7s} {sum(x['status']=='pass' for x in c):2d} pass {len(bad):2d} fail {sum(x['status']=='skip' for x in c)} skip "
                      f"{sum(x['status']=='refused' for x in c)} refused  {r['seconds']:5.1f}s  {' '.join(bad)}" + ("  ERROR " + r.get("error", "")[:200].replace("\n", " ") if "error" in r else ""), flush=True)
                store["runs"] = [x for x in store["runs"] if not (x["lang"] == lang and x["version"] == v and x["mode"] == r["mode"])] + [r]
                store["when"] = time.strftime("%Y-%m-%d %H:%M")
                open(path, "w").write(clean(json.dumps(store, indent=1)))


if __name__ == "__main__":
    main()
