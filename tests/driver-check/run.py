#!/usr/bin/env python3
"""Starts the proxy in front of a MongoDB on 127.0.0.1:27017, with one app limited so that everything after its first
operation is refused, and runs each driver against it. For every operation it prints how many times the proxy saw (and
refused) the request, and what the driver raised.

  python3 tests/driver-check/run.py [--proxy bin/mongodb-atlas-proxy] [--labels '["SystemOverloadedError","RetryableError"]']
                                    [--python python3 ...] [--node-dir DIR ...]

A --python is any interpreter with pymongo installed; a --node-dir is a directory where `npm i mongodb[@version]` was run.
Needs the admin listener on 127.0.0.1:9100 to be free. Labels default to the proxy's default.
"""
import argparse, json, os, signal, subprocess, sys, tempfile, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ap = argparse.ArgumentParser()
ap.add_argument("--proxy", default=os.path.join(HERE, "..", "..", "bin", "mongodb-atlas-proxy"))
ap.add_argument("--upstream", default="mongodb://127.0.0.1:27017/")
ap.add_argument("--labels", help="JSON list for throttle.reject.labels (default: the proxy's default)")
ap.add_argument("--python", action="append", default=[], help="interpreter with pymongo (repeatable); default: this one")
ap.add_argument("--node-dir", action="append", default=[], help="directory with node_modules/mongodb (repeatable)")
args = ap.parse_args()
pythons = args.python or [sys.executable]

probes = [(py, [py, HERE + "/py_probe.py"]) for py in pythons] + [(d, ["node", HERE + "/node_probe.js", os.path.abspath(d)]) for d in args.node_dir]
apps = {f"lim{i}": {"ops_per_sec": 0.001, "burst": 1, "mode": "reject"} for i in range(len(probes) + 1)}
dyn = {"Telemetry": {"Enabled": True, "Level": "latency"},
       "throttle": {"enabled": True, "enforce": True, "default": {"ops_per_sec": 1000, "burst": 1000, "mode": "reject"}, "apps": apps}}
if args.labels:
    dyn["throttle"]["reject"] = {"labels": json.loads(args.labels)}
tmp = tempfile.mkdtemp()
json.dump(dyn, open(tmp + "/dyn.json", "w"))
p = subprocess.Popen([args.proxy, "-admin", "127.0.0.1:9100", "-dynamic", tmp + "/dyn.json", "-telemetry", "-throttle", "-throttle-enforce",
                      "-loglevel", "error", "127.0.0.1:27016=" + args.upstream], stdout=subprocess.DEVNULL)
try:
    for _ in range(50):
        try: urllib.request.urlopen("http://127.0.0.1:9100/healthz"); break
        except Exception: time.sleep(0.2)
    time.sleep(3)  # the proxy answers as a standalone server until it has discovered the upstream
    print("labels:", args.labels or "(the proxy's default)")
    for i, (name, cmd) in enumerate(probes):
        r = subprocess.run(cmd + ["27016", f"lim{i}"], capture_output=True, text=True, timeout=120)
        if r.returncode:
            print("FAILED", name, r.stderr[-300:]); continue
        d = json.loads(r.stdout.strip().splitlines()[-1]); print(d["driver"])
        for k, v in d["ops"].items():
            print(f"   {k:11s} tries at the proxy: {v['proxy_refusals']}  {v['ms']:4d} ms  {v['result']}")
    if subprocess.run(["which", "mongosh"], capture_output=True).returncode == 0:
        r = subprocess.run(["mongosh", "--quiet", f"mongodb://127.0.0.1:27016/?appName=lim{len(probes)}", "--file", HERE + "/mongosh_probe.js"], capture_output=True, text=True)
        st = json.load(urllib.request.urlopen("http://127.0.0.1:9100/status"))
        a = next((a for a in st["apps"] if a["app"] == f"lim{len(probes)}"), {})
        ops = a.get("ops", {})
        print("mongosh\n   " + "\n   ".join((r.stdout + r.stderr).strip().splitlines()) +
              f"\n   commands that the proxy saw: insert {ops.get('insert', 0)} (expected 1), find {ops.get('find', 0)} (expected 2: the warm-up and the find)" +
              "\n   (mongosh also sends commands of its own, such as an aggregate at start-up, which are refused too)")
finally:
    p.send_signal(signal.SIGTERM); p.wait(10)
