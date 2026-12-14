#!/usr/bin/env python3
"""Runs one step of the many-apps test: two proxies and a load host, all through ssh.

Each step: (re)starts a transient proxy unit on both proxy hosts (own ports, so a production unit is not touched; stop it
first if memory matters), starts a sampler of CPU, memory, descriptors and connections for each proxy, runs `appscale run` on
the load host with both proxies in the seed list of every client, stops the samplers and saves everything under --out/NAME.

  scale_test.py --ssh-config ssh_config --topology topology.json --out results/scale run NAME --apps 5000 --rate 1500 --duration 180
  scale_test.py ... idle NAME --seconds 150        (no load: the proxies only, for the cost of a store poll)
  scale_test.py ... scrape NAME                    (what a /metrics scrape costs, for the apps seen by the running proxies)
  scale_test.py ... stop                           (stop the transient units)

--topology names the machines; nothing about them is in this file. A JSON file:

  {"bin": "path of the mongodb-atlas-proxy binary on the proxy hosts",
   "load": {"ssh": "ssh alias of the load host", "user": "its login user", "home": "its home directory"},
   "proxies": {"proxy1": {"ssh": "ssh alias", "ip": "address the clients use", "id": "proxy-1", "unit": "scale-run",
                          "env": "environment file", "user": "service user", "state": "state directory"}, "proxy2": {...}},
   "load_host_proxies": {"proxy1": {...}, "proxy2": {...}}}

--on-sim runs both proxies on the load host instead (the "load_host_proxies" entries: for example the addresses 127.0.0.1 and
127.0.0.2, "home" set to the load host's home directory), for sizes the proxy hosts cannot hold. An entry with a "home" runs
as the load user from that directory; one without it runs as its service user with a systemd state directory.
Each environment file must define ATLAS_URI, ATLAS_URI_2, METADATA_URI and ADMIN_TOKEN. The load host needs
<home>/appscale and <home>/.scpw (APPSCALE_PASSWORD=...).
"""
import argparse
import json
import os
import shlex
import subprocess
import time

TOPO = {}  # filled from --topology
PORTS = (28016, 28026)
ADMIN = 9101
HERE = os.path.dirname(os.path.abspath(__file__))

def sh(a, host, cmd, check=True, timeout=900, stdin=None):
    p = subprocess.run(["ssh", "-F", a.ssh_config, host, cmd], capture_output=True, text=True, timeout=timeout, input=stdin)
    if check and p.returncode != 0:
        raise RuntimeError("%s: %s\n%s" % (host, cmd[:160], p.stderr[-600:]))
    return p.stdout


def scp(a, src, host, dst):
    subprocess.run(["scp", "-F", a.ssh_config, "-q", src, "%s:%s" % (host, dst)], check=True)


def pull(a, host, src, dst):
    subprocess.run(["scp", "-F", a.ssh_config, "-q", "%s:%s" % (host, src), dst], check=True)


def proxy_flags(a, p):
    tele = ["-telemetry", "-telemetry-level", a.telemetry_level, "-telemetry-window", "10s", "-telemetry-no-log"] if a.telemetry_level != "off" else []
    flags = ["-network", "tcp4", "-ping", "-loglevel", "warn", "-statsd", "off"] + tele + [
        "-admin", "%s:%d" % (p["ip"], ADMIN), "-admin-token", "$${ADMIN_TOKEN}",
        "-auth-metadata-users", "-enforce-db", "-throttle",
        "-max-apps", str(a.max_apps), "-max-connections", "200000",
        "-metadata-uri", "$${METADATA_URI}", "-metadata-db", a.meta_db, "-proxy-id", p["id"],
        "-metadata-cache", "%s/cache.json" % p["state"], "-metadata-poll-interval", a.poll] + (shlex.split(a.proxy_flags) if a.proxy_flags else [])
    return flags + ["%s:%d=$${ATLAS_URI}" % (p["ip"], PORTS[0]), "%s:%d=$${ATLAS_URI_2}" % (p["ip"], PORTS[1])]


def stop_proxy(a, p):
    sh(a, p["ssh"], "sudo systemctl stop %s 2>/dev/null; sudo systemctl reset-failed %s 2>/dev/null; true" % (p["unit"], p["unit"]), check=False)


def start_proxy(a, p):
    stop_proxy(a, p)
    q = " ".join(shlex.quote(f) for f in proxy_flags(a, p))
    state = "-p WorkingDirectory=%s" % p["home"] if p.get("home") else "-p StateDirectory=scale-run"
    pre = "mkdir -p %s; " % p["state"] if p.get("home") else ""
    cmd = ("%ssudo systemd-run --unit=%s --collect -p EnvironmentFile=%s -p User=%s -p LimitNOFILE=300000 -p MemoryHigh=%s -p MemoryMax=%s %s %s %s") % (
        pre, p["unit"], p["env"], p["user"], a.mem_high, a.mem_max, state, TOPO["bin"], q)
    sh(a, p["ssh"], cmd)
    for _ in range(90):
        time.sleep(1)
        if sh(a, p["ssh"], "ss -ltn | grep -c '%s:%d '" % (p["ip"], PORTS[0]), check=False).strip() == "1":
            return
    raise RuntimeError("proxy on %s did not start:\n%s" % (p["ssh"], sh(a, p["ssh"], "sudo journalctl -u %s --no-pager -n 15" % p["unit"], check=False)))


def main_pid(a, p):
    return sh(a, p["ssh"], "systemctl show -p MainPID --value %s" % p["unit"]).strip()


def start_sampler(a, name, p, tag):
    pid = main_pid(a, p)
    f = "/tmp/scale-%s-%s" % (name, tag)
    sh(a, p["ssh"], "sudo rm -f %s.stop %s.csv; sudo bash -c 'nohup python3 /tmp/sampler.py %s %s.csv %s.stop %s:%d,%s:%d >/dev/null 2>&1 &'; true" % (f, f, pid, f, f, p["ip"], PORTS[0], p["ip"], PORTS[1]))


def stop_sampler(a, name, p, tag, outdir):
    f = "/tmp/scale-%s-%s" % (name, tag)
    sh(a, p["ssh"], "sudo touch %s.stop; sleep 2.5; sudo chmod 644 %s.csv" % (f, f), check=False)
    pull(a, p["ssh"], f + ".csv", os.path.join(outdir, "%s-samples.csv" % name))


def admin(a, p, path, extra=""):
    return sh(a, p["ssh"], "source <(sudo grep ADMIN_TOKEN %s | sed 's/^/export /'); curl -s %s -H \"Authorization: Bearer $ADMIN_TOKEN\" http://%s:%d%s" % (p["env"], extra, p["ip"], ADMIN, path), timeout=300)


def digest_status(a, name, p, outdir):
    try:
        raw = admin(a, p, "/status")
    except Exception as e:  # the proxy may be gone
        return {"error": str(e)[:200]}
    open(os.path.join(outdir, "%s-status.json" % name), "w").write(raw)
    return {"status_bytes": len(raw)}


def summarize(samples, t0, t1):
    rows = []
    for l in open(samples).read().splitlines()[1:]:
        f = l.split(",")
        if len(f) == 10 and t0 <= float(f[0]) <= t1:
            rows.append([float(x) for x in f])
    if not rows:
        return {}
    col = lambda i: [r[i] for r in rows]
    mean = lambda v: sum(v) / len(v)
    return {"seconds": len(rows), "proc_cpu_pct_mean": round(mean(col(1)), 1), "proc_cpu_pct_max": round(max(col(1)), 1),
            "host_busy_pct_mean": round(mean(col(2)), 1), "host_steal_pct_mean": round(mean(col(3)), 1), "host_steal_pct_max": round(max(col(3)), 1),
            "rss_mb_end": round(rows[-1][4], 1), "rss_mb_max": round(max(col(4)), 1), "hwm_mb": round(max(col(5)), 1), "threads_max": int(max(col(6))),
            "fds_max": int(max(col(7))), "established_max": int(max(col(8))), "mem_avail_mb_min": round(min(col(9)))}


def prepare(a, proxies):
    for name, p in proxies.items():
        scp(a, os.path.join(HERE, "sampler.py"), p["ssh"], "/tmp/sampler.py")
        start_proxy(a, p)
    time.sleep(5)


def cmd_run(a, proxies):
    out = os.path.join(a.out, a.name)
    os.makedirs(out, exist_ok=True)
    prepare(a, proxies)
    for name, p in proxies.items():
        start_sampler(a, name, p, "run")
    time.sleep(a.settle)
    seeds = ",".join(p["ip"] for p in proxies.values())
    ports = "%d,%d" % PORTS
    lu, home = TOPO["load"]["user"], TOPO["load"]["home"]
    load = ("sudo systemd-run --collect --wait --pipe --uid=%s --gid=%s -p LimitNOFILE=500000 -p EnvironmentFile=%s/.scpw "
            "%s/appscale run -total %d -seeds %s -ports %s -apps %d -rate %s -duration %ds -connect-rate %d -max-inflight %d -out %s/scale/%s") % (
        lu, lu, home, home, a.total, seeds, ports, a.apps, a.rate, a.duration, a.connect_rate, a.max_inflight, home, a.name)
    print("== %s: %d apps, %s ops/s, %ds" % (a.name, a.apps, a.rate, a.duration), flush=True)
    try:
        p_ = subprocess.run(["ssh", "-F", a.ssh_config, TOPO["load"]["ssh"], "rm -rf ~/scale/%s; %s" % (a.name, load)], capture_output=True, text=True, timeout=a.duration + 3600)
        open(os.path.join(out, "load.log"), "w").write(p_.stdout + p_.stderr)
        time.sleep(a.settle)
        info = {name: {"after_run": digest_status(a, name, p, out)} for name, p in proxies.items()}
        alive = {name: sh(a, p["ssh"], "systemctl is-active %s" % p["unit"], check=False).strip() for name, p in proxies.items()}
    finally:
        for name, p in proxies.items():
            stop_sampler(a, name, p, "run", out)
    subprocess.run(["scp", "-F", a.ssh_config, "-q", "-r", "%s:~/scale/%s/." % (TOPO["load"]["ssh"], a.name), out], check=False)
    s = json.load(open(os.path.join(out, "summary.json")))
    m, b = s.get("measured") or {}, s["bring_up"]
    result = {"name": a.name, "apps": a.apps, "rate": a.rate, "where": "load host" if a.on_sim else "proxy hosts", "proxy_state_after": alive,
              "bring_up": {k: b[k] for k in ("requested", "ready", "failed", "seconds", "errors", "first_request_ms")}, "load": {}}
    if m:
        result["load"] = {k: m[k] for k in ("achieved_ok_per_sec", "ok", "errors", "dropped", "error_kinds", "service_ms", "from_schedule_ms", "max_service_ms", "cluster1_service_ms", "cluster2_service_ms",
                                            "loadgen_cpu_percent_of_one_core", "loadgen_rss_peak_mb")}
        for name in proxies:
            f = os.path.join(out, "%s-samples.csv" % name)
            result[name] = {"measured": summarize(f, m["start_unix"] + 10, m["end_unix"]), "bring_up": summarize(f, b["start_unix"], b["end_unix"])}
            result[name].update(info[name])
    json.dump(result, open(os.path.join(out, "result.json"), "w"), indent=1)
    print(json.dumps({k: result[k] for k in ("bring_up", "load", "proxy_state_after")}, indent=1)[:2500], flush=True)


def cmd_idle(a, proxies):
    out = os.path.join(a.out, a.name)
    os.makedirs(out, exist_ok=True)
    prepare(a, proxies)
    for name, p in proxies.items():
        start_sampler(a, name, p, "idle")
    t0 = time.time()
    time.sleep(a.seconds)
    t1 = time.time()
    res = {}
    for name, p in proxies.items():
        stop_sampler(a, name, p, "idle", out)
        res[name] = summarize(os.path.join(out, "%s-samples.csv" % name), t0, t1)
        res[name]["status"] = digest_status(a, name, p, out)
    json.dump(res, open(os.path.join(out, "result.json"), "w"), indent=1)
    print(json.dumps(res, indent=1))


def cmd_scrape(a, proxies):
    """what a /metrics scrape costs: three scrapes of each running proxy, with the proxy sampled meanwhile"""
    out = os.path.join(a.out, a.name)
    os.makedirs(out, exist_ok=True)
    res = {name: {} for name in proxies}
    for name, p in proxies.items():
        scp(a, os.path.join(HERE, "sampler.py"), p["ssh"], "/tmp/sampler.py")
        start_sampler(a, name, p, "scrape")
    time.sleep(8)
    t0 = time.time()
    for k in range(3):
        for name, p in proxies.items():
            r = admin(a, p, "/metrics", "-o /tmp/metrics-%s.out -w '%%{size_download} %%{time_total} %%{http_code}'" % name).split()
            lines = sh(a, p["ssh"], "wc -l < /tmp/metrics-%s.out" % name).strip()
            res[name]["scrape%d" % (k + 1)] = {"bytes": int(r[0]), "seconds": float(r[1]), "http": r[2], "lines": int(lines)}
        time.sleep(8)
    t1 = time.time()
    for name, p in proxies.items():
        stop_sampler(a, name, p, "scrape", out)
        res[name]["during"] = summarize(os.path.join(out, "%s-samples.csv" % name), t0, t1)
    json.dump(res, open(os.path.join(out, "result.json"), "w"), indent=1)
    print(json.dumps(res, indent=1))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ssh-config", required=True)
    ap.add_argument("--topology", required=True, help="JSON file that names the hosts (see the top of this file)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--on-sim", action="store_true", help="run both proxies on the load host (the load_host_proxies of the topology file)")
    ap.add_argument("--meta-db", default="proxy_meta_scale")
    ap.add_argument("--max-apps", type=int, default=0)
    ap.add_argument("--poll", default="1m")
    ap.add_argument("--telemetry-level", default="latency", help="counts, latency, requests or off")
    ap.add_argument("--mem-high", default="700M")
    ap.add_argument("--mem-max", default="800M")
    ap.add_argument("--proxy-flags", default="")
    ap.add_argument("--total", type=int, default=20000)
    ap.add_argument("--settle", type=int, default=15)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("name")
    r.add_argument("--apps", type=int, required=True)
    r.add_argument("--rate", type=float, default=1500)
    r.add_argument("--duration", type=int, default=180)
    r.add_argument("--connect-rate", type=int, default=150)
    r.add_argument("--max-inflight", type=int, default=3000)
    i = sub.add_parser("idle")
    i.add_argument("name")
    i.add_argument("--seconds", type=int, default=150)
    s = sub.add_parser("scrape")
    s.add_argument("name")
    sub.add_parser("stop")
    a = ap.parse_args()
    TOPO.update(json.load(open(a.topology)))
    proxies = TOPO["load_host_proxies" if a.on_sim else "proxies"]
    if a.cmd == "run":
        cmd_run(a, proxies)
    elif a.cmd == "idle":
        cmd_idle(a, proxies)
    elif a.cmd == "scrape":
        cmd_scrape(a, proxies)
    else:
        for p in proxies.values():
            stop_proxy(a, p)


if __name__ == "__main__":
    main()
