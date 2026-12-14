#!/usr/bin/env python3
"""featurecost: what each feature of the proxy costs, measured on the proxy's own host.

It runs the same open-loop load (tests/load/writeload: inserts, updates and reads by _id) through ONE proxy instance, once per
configuration, and records for each run what the client saw (rate, errors, latency percentiles) and what the proxy host
spent (CPU time of the proxy process per 1,000 operations, host CPU busy and steal, resident memory). The first run goes
straight to Atlas as a reference, the second is the proxy with every optional feature off, and the last repeats it to show
how much two identical runs differ (the noise that a difference has to exceed to mean something).

The proxy of each run is a transient systemd unit on the proxy host, on its own port, so the production unit is not
touched. Nothing is installed besides files in /tmp and a unit that is stopped at the end.

Needs: ssh access to a proxy host and a load host through an ssh config file (aliases given with --proxy and --sim), the
proxy binary on the proxy host, the writeload binary on the load host (GOOS=linux go build ./tests/load/writeload), openssl on
the proxy host (for the TLS runs), and an environment file on the proxy host (--env-file) that defines ATLAS_URI (or the variable of
--atlas-var; it is read there and passed to the load host through a mode-0600 file; it is never printed).

  featurecost.py --ssh-config ssh_config --proxy PROXY_ALIAS --proxy-ip PROXY_ADDRESS --sim LOAD_ALIAS \\
      --proxy-bin /path/to/mongodb-atlas-proxy --env-file /path/to/env --out results/featurecost
"""
import argparse
import json
import os
import shlex
import subprocess
import sys
import time

PORT = 28016
UNIT = "fc-run"
PASSWORD = "fc-password-1"


def sh(args, host, cmd, stdin=None, check=True, timeout=600):
    """Run a shell command on host through ssh; returns stdout."""
    p = subprocess.run(["ssh", "-F", args.ssh_config, "-o", "LogLevel=ERROR", host, cmd], input=stdin, capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError("%s: %s\n%s" % (host, cmd[:200], p.stderr[-800:]))
    return p.stdout


def configs(args):
    ip = args.proxy_ip
    plain = "mongodb://%s:%d/?appName=fcost" % (ip, PORT)
    def uri(extra=""):
        return plain + extra
    tele = ["-telemetry", "-telemetry-no-log"]
    users = ["-auth-users", "/var/lib/fc-run/users.json"]
    tls = ["-tls-cert", "/var/lib/fc-run/certs/server.pem", "-tls-key", "/var/lib/fc-run/certs/server.key"]
    return [
        # name, proxy flags (None: no proxy, straight to Atlas), URI of the load, what it measures
        ("direct-to-atlas", None, "DIRECT", "reference: the same load without the proxy"),
        ("baseline", [], uri(), "the proxy with every optional feature off"),
        ("telemetry-counts", tele + ["-telemetry-level", "counts"], uri(), "per-app counts"),
        ("telemetry-latency", tele + ["-telemetry-level", "latency"], uri(), "counts and latency histograms"),
        ("telemetry-requests", tele + ["-telemetry-level", "requests", "-telemetry-ndjson", "/var/lib/fc-run/telemetry.ndjson"], uri(), "plus a record for each error, slow request and a 1% sample"),
        ("throttle-observe", ["-throttle", "-throttle-ops-per-sec", "1000000"], uri(), "the limiter decides every request and lets all through"),
        ("throttle-enforce", ["-throttle", "-throttle-enforce", "-throttle-mode", "reject", "-throttle-ops-per-sec", "1000000"], uri(), "the limiter enforces a limit that is never reached"),
        ("telemetry-latency+throttle-observe", tele + ["-telemetry-level", "latency", "-throttle", "-throttle-ops-per-sec", "1000000"], uri(), "the usual production setting"),
        ("logins", users, uri("&authMechanism=SCRAM-SHA-256&authSource=admin").replace("mongodb://", "mongodb://fc-app:%s@" % PASSWORD), "SCRAM-SHA-256 login (paid per connection)"),
        ("logins+enforce-db", users + ["-enforce-db", "-app-db-pattern", "^unused$"], uri("&authMechanism=SCRAM-SHA-256&authSource=admin").replace("mongodb://", "mongodb://fc-app:%s@" % PASSWORD), "plus the database rules on every request"),
        ("tls", tls, uri("&tls=true&tlsInsecure=true"), "TLS on the listener"),
        ("tls+client-certificate", tls + ["-tls-client-ca", "/var/lib/fc-run/certs/ca.pem", "-auth-mtls"], uri("&tls=true&tlsCAFile=%s/fc-certs/ca.pem&tlsCertificateKeyFile=%s/fc-certs/client.pem&tlsAllowInvalidHostnames=true" % (args.sim_home, args.sim_home)), "TLS and the app named by its certificate"),
        ("secondary-reads-routed", [], uri("&readPreference=secondaryPreferred"), "reads that ask for a secondary go to one"),
        ("secondary-reads-forced-primary", ["-honor-read-preference=false"], uri("&readPreference=secondaryPreferred"), "the same reads, all sent to the primary"),
        ("baseline-again", [], uri(), "the baseline repeated: the noise between identical runs"),
    ]


def prepare(args):
    """certificates, users file, and the Atlas URI on the load host"""
    d = "/var/lib/fc-run"
    sh(args, args.proxy, "sudo mkdir -p %s/certs && sudo chown -R %s:%s %s" % (d, args.service_user, args.service_user, d))
    script = r"""
set -e
cd /var/lib/fc-run/certs
if [ ! -f ca.pem ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 3 -subj "/CN=fc-ca" 2>/dev/null
  openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr -subj "/CN=proxy" 2>/dev/null
  printf "subjectAltName=IP:%(ip)s\n" > san.ext
  openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out server.pem -days 3 -extfile san.ext 2>/dev/null
  openssl req -newkey rsa:2048 -nodes -keyout client.key -out client.csr -subj "/CN=fcost" 2>/dev/null
  openssl x509 -req -in client.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out client.crt -days 3 2>/dev/null
  cat client.crt client.key > client.pem
  chmod 644 *.pem *.key *.crt
fi
printf '%(pw)s\n' | %(bin)s hash-password -user fc-app -databases fcost -file /var/lib/fc-run/users.json
chown %(user)s:%(user)s /var/lib/fc-run/users.json
""" % {"ip": args.proxy_ip, "pw": PASSWORD, "bin": args.proxy_bin, "user": args.service_user}
    sh(args, args.proxy, "sudo bash -s", stdin=script)
    # client side files of the certificate run, and the direct URI of Atlas (a mode-0600 file on the load host)
    sh(args, args.sim, "mkdir -p ~/fc-certs && chmod 700 ~/fc-certs")
    for f in ("ca.pem", "client.pem"):
        data = sh(args, args.proxy, "sudo cat /var/lib/fc-run/certs/%s" % f)
        sh(args, args.sim, "umask 077; cat > ~/fc-certs/%s" % f, stdin=data)
    uri = sh(args, args.proxy, "sudo awk '/^%s=/{sub(/^%s=/,\"\"); print}' %s" % (args.atlas_var, args.atlas_var, shlex.quote(args.env_file))).strip()
    base = uri.split("?")[0]
    sh(args, args.sim, "umask 077; cat > ~/.fcenv", stdin="export FC_DIRECT_URI='%s?appName=fcost&maxPoolSize=400'\n" % base)
    # the proxy's own Atlas URI keeps its maxPoolSize=200 and label
    return uri


def start_proxy(args, flags):
    sh(args, args.proxy, "sudo systemctl stop %s 2>/dev/null; sudo systemctl reset-failed %s 2>/dev/null; true" % (UNIT, UNIT), check=False)
    cmd = ("sudo systemd-run --unit=%s --collect -p EnvironmentFile=%s -p User=%s "
           "-p LimitNOFILE=65536 -p StateDirectory=fc-run %s -network tcp4 -loglevel warn -statsd off %s "
           "'%s:%d=$${%s}'") % (UNIT, shlex.quote(args.env_file), args.service_user, args.proxy_bin, " ".join(shlex.quote(f).replace("$", "$$") for f in flags), args.proxy_ip, PORT, args.atlas_var)
    sh(args, args.proxy, cmd)
    for _ in range(60):
        time.sleep(1)
        if sh(args, args.proxy, "ss -ltn | grep -c ':%d '" % PORT, check=False).strip() == "1":
            return
    log = sh(args, args.proxy, "sudo journalctl -u %s --no-pager -n 15" % UNIT, check=False)
    raise RuntimeError("the proxy did not start:\n" + log[-1500:])


SAMPLER = r"""
import sys, time
pid, secs = sys.argv[1], float(sys.argv[2])
def proc():
    f = open("/proc/%s/stat" % pid).read().rsplit(")", 1)[1].split()
    return int(f[11]) + int(f[12])  # utime + stime, clock ticks
def cpu():
    v = list(map(int, open("/proc/stat").readline().split()[1:]))
    return sum(v), v[3] + v[4], v[7]  # total, idle+iowait, steal
tick = float(__import__("os").sysconf("SC_CLK_TCK"))
p0, c0 = proc(), cpu()
t0 = time.time()
rss = 0
while time.time() - t0 < secs:
    time.sleep(1)
    for l in open("/proc/%s/status" % pid):
        if l.startswith("VmHWM"):
            rss = max(rss, int(l.split()[1]))
p1, c1 = proc(), cpu()
el = time.time() - t0
tot = c1[0] - c0[0]
print('{"seconds": %.1f, "proxy_cpu_ms": %.0f, "proxy_cpu_percent_of_one_core": %.1f, "host_busy_percent": %.1f, "host_steal_percent": %.1f, "rss_peak_mb": %.0f}' % (
    el, (p1 - p0) / tick * 1000, 100.0 * (p1 - p0) / tick / el, 100.0 * (1 - (c1[1] - c0[1]) / tot), 100.0 * (c1[2] - c0[2]) / tot, rss / 1024.0))
"""


def run_one(args, name, flags, uri, note, outdir):
    print("== %s: %s" % (name, note), flush=True)
    direct = flags is None
    if not direct:
        start_proxy(args, flags)
        pid = sh(args, args.proxy, "systemctl show -p MainPID --value %s" % UNIT).strip()
    coll = "fc-" + name.replace("+", "-")
    wl = ("source ~/.fcenv; mkdir -p ~/fcout; ~/writeload -uri %s -app fcost -db fcost -coll %s -tps %d -duration %ds -ramp 15s -workers 400 "
          "-read-share %.2f -monitor=false -out ~/fcout/%s > ~/fcout/%s.log 2>&1; echo $? > ~/fcout/%s.exit") % (
        '"$FC_DIRECT_URI"' if uri == "DIRECT" else "'%s'" % uri, coll, args.tps, args.duration, args.read_share, name, name, name)
    load = subprocess.Popen(["ssh", "-F", args.ssh_config, "-o", "LogLevel=ERROR", args.sim, wl])
    sample = {}
    if not direct:
        time.sleep(15 + 20)  # past the ramp, into the steady phase
        window = max(args.duration - 40, 20)
        out = sh(args, args.proxy, "sudo python3 -c %s %s %d" % (shlex.quote(SAMPLER), pid, window), timeout=window + 60)
        sample = json.loads(out)
    load.wait()
    summary = json.loads(sh(args, args.sim, "cat ~/fcout/%s/summary.json" % name))
    if not direct:
        sh(args, args.proxy, "sudo systemctl stop %s; true" % UNIT, check=False)
    sh(args, args.sim, "source ~/.fcenv; ~/writeload -uri %s -db fcost -coll %s -cleanup -monitor=false > /dev/null 2>&1; true" % ('"$FC_DIRECT_URI"', coll), check=False)
    row = {"config": name, "note": note, "target_tps": args.tps, "ok_tps": round(summary["achieved_ok_tps"]), "errors": summary["errors"], "dropped": summary["dropped"],
           "p50_ms": round(summary["svc_ms"]["p50"], 2), "p95_ms": round(summary["svc_ms"]["p95"], 2), "p99_ms": round(summary["svc_ms"]["p99"], 2), "max_ms": round(summary["svc_ms"]["max"])}
    if sample:
        ops = summary["achieved_ok_tps"] * sample["seconds"]
        row.update({"proxy_cpu_us_per_op": round(sample["proxy_cpu_ms"] * 1000.0 / ops, 1) if ops else None, "proxy_cpu_percent_of_one_core": sample["proxy_cpu_percent_of_one_core"],
                    "host_busy_percent": sample["host_busy_percent"], "host_steal_percent": sample["host_steal_percent"], "rss_peak_mb": sample["rss_peak_mb"]})
    print("   ", json.dumps(row), flush=True)
    return row


def churn_configs(args):
    """new connections: a SCRAM login, a TLS handshake and a client certificate are paid once per connection"""
    by_name = {c[0]: c for c in configs(args)}
    plain = by_name["baseline"]
    return [
        ("connections: plain", plain[1], plain[2]),
        ("connections: logins", by_name["logins"][1], by_name["logins"][2]),
        ("connections: tls", by_name["tls"][1], by_name["tls"][2]),
        ("connections: tls+client-certificate", by_name["tls+client-certificate"][1], by_name["tls+client-certificate"][2]),
        ("connections: tls+logins", by_name["tls"][1] + ["-auth-users", "/var/lib/fc-run/users.json"],
         by_name["logins"][2].replace("authSource=admin", "authSource=admin&tls=true&tlsInsecure=true")),
    ]


def run_churn(args, name, flags, uri):
    """what a new client connection costs the proxy: CPU per cycle of connect, ping, disconnect (two connections each)"""
    print("== %s" % name, flush=True)
    start_proxy(args, flags)
    pid = sh(args, args.proxy, "systemctl show -p MainPID --value %s" % UNIT).strip()
    idle = json.loads(sh(args, args.proxy, "sudo python3 -c %s %s 15" % (shlex.quote(SAMPLER), pid), timeout=60))
    cmd = "~/connchurn -uri '%s' -rate %d -duration 45s" % (uri, args.churn_rate)
    load = subprocess.Popen(["ssh", "-F", args.ssh_config, "-o", "LogLevel=ERROR", args.sim, cmd], stdout=subprocess.PIPE, text=True)
    time.sleep(8)
    sample = json.loads(sh(args, args.proxy, "sudo python3 -c %s %s 30" % (shlex.quote(SAMPLER), pid), timeout=90))
    out, _ = load.communicate()
    res = json.loads(out.strip().splitlines()[-1])
    sh(args, args.proxy, "sudo systemctl stop %s; true" % UNIT, check=False)
    cycles = res["cycles_per_second"] * sample["seconds"]
    cpu_ms = sample["proxy_cpu_ms"] - idle["proxy_cpu_ms"] / idle["seconds"] * sample["seconds"]
    row = {"config": name, "cycles_per_second": round(res["cycles_per_second"]), "failed": res["failed"],
           "proxy_cpu_ms_per_100_cycles": round(cpu_ms / cycles * 100, 1) if cycles else None,
           "proxy_cpu_percent_of_one_core": sample["proxy_cpu_percent_of_one_core"], "idle_cpu_percent_of_one_core": idle["proxy_cpu_percent_of_one_core"], "rss_peak_mb": sample["rss_peak_mb"]}
    if res.get("first_error"):
        row["first_error"] = res["first_error"][:200]
    print("   ", json.dumps(row), flush=True)
    return row


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ssh-config", required=True)
    ap.add_argument("--proxy", required=True, help="ssh alias of the proxy host")
    ap.add_argument("--proxy-ip", required=True, help="private address of the proxy host (the load host connects to it)")
    ap.add_argument("--sim", required=True, help="ssh alias of the load host (has ~/writeload)")
    ap.add_argument("--proxy-bin", required=True, help="path of the mongodb-atlas-proxy binary on the proxy host")
    ap.add_argument("--env-file", required=True, help="environment file on the proxy host that defines the Atlas URI variable")
    ap.add_argument("--service-user", default="mongodb-atlas-proxy", help="user that the transient unit runs as on the proxy host")
    ap.add_argument("--atlas-var", default="ATLAS_URI", help="variable of the proxy host's env file that holds the Atlas URI to load (ATLAS_URI: cluster 1, ATLAS_URI_2: cluster 2)")
    ap.add_argument("--tps", type=int, default=3500)
    ap.add_argument("--duration", type=int, default=90, help="seconds at the target rate, after a 15 s ramp")
    ap.add_argument("--read-share", type=float, default=0.4)
    ap.add_argument("--only", default="", help="comma separated configuration names (default: all)")
    ap.add_argument("--stage", choices=["steady", "churn", "both"], default="both", help="steady: the cost per operation; churn: the cost of new connections (needs ~/connchurn on the load host)")
    ap.add_argument("--churn-rate", type=int, default=100, help="client connect cycles per second in the churn stage")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    args.sim_home = sh(args, args.sim, "echo $HOME").strip()
    prepare(args)
    want = [x for x in args.only.split(",") if x]
    rows = []
    if args.stage in ("churn", "both"):
        crows = []
        for name, flags, uri in churn_configs(args):
            if want and name not in want:
                continue
            try:
                crows.append(run_churn(args, name, flags, uri))
            except Exception as e:
                print("   FAILED:", e, flush=True)
                crows.append({"config": name, "error": str(e)[:300]})
            json.dump(crows, open(os.path.join(args.out, "results-connections.json"), "w"), indent=1)
        if crows:
            ccols = ["config", "cycles_per_second", "failed", "proxy_cpu_ms_per_100_cycles", "proxy_cpu_percent_of_one_core", "idle_cpu_percent_of_one_core", "rss_peak_mb"]
            with open(os.path.join(args.out, "results-connections.md"), "w") as f:
                f.write("| " + " | ".join(ccols) + " |\n|" + "---|" * len(ccols) + "\n")
                for r in crows:
                    f.write("| " + " | ".join(str(r.get(c, "")) for c in ccols) + " |\n")
            print(open(os.path.join(args.out, "results-connections.md")).read())
    for name, flags, uri, note in (configs(args) if args.stage in ("steady", "both") else []):
        if want and name not in want:
            continue
        try:
            rows.append(run_one(args, name, flags, uri, note, args.out))
        except Exception as e:  # keep going: one configuration that fails must not lose the others
            print("   FAILED:", e, flush=True)
            rows.append({"config": name, "note": note, "error": str(e)[:300]})
        json.dump(rows, open(os.path.join(args.out, "results.json"), "w"), indent=1)
    sh(args, args.proxy, "sudo systemctl stop %s; true" % UNIT, check=False)
    if args.stage == "churn":
        return
    cols = ["config", "ok_tps", "errors", "dropped", "p50_ms", "p95_ms", "p99_ms", "max_ms", "proxy_cpu_us_per_op", "proxy_cpu_percent_of_one_core", "host_busy_percent", "host_steal_percent", "rss_peak_mb"]
    with open(os.path.join(args.out, "results.md"), "w") as f:
        f.write("| " + " | ".join(cols) + " |\n|" + "---|" * len(cols) + "\n")
        for r in rows:
            f.write("| " + " | ".join(str(r.get(c, "")) for c in cols) + " |\n")
    print(open(os.path.join(args.out, "results.md")).read())


if __name__ == "__main__":
    sys.exit(main())
