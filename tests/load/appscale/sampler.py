#!/usr/bin/env python3
"""Samples one process and its host once a second until a stop file appears, and writes a CSV line per sample:
epoch, process CPU as percent of one core, host busy and steal percent, resident and peak resident MB of the process,
threads, open file descriptors, established TCP connections on the given ports, host MemAvailable MB.

  sampler.py PID OUT.csv STOPFILE ADDR:PORT[,ADDR:PORT...]  (or only ports)
"""
import os
import subprocess
import sys
import time

pid, out, stop, ports = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4].split(",")
tick = float(os.sysconf("SC_CLK_TCK"))


def proc_ticks():
    f = open("/proc/%s/stat" % pid).read().rsplit(")", 1)[1].split()
    return int(f[11]) + int(f[12])


def host():
    v = list(map(int, open("/proc/stat").readline().split()[1:]))
    return sum(v), v[3] + v[4], v[7]


def status():
    d = {}
    for l in open("/proc/%s/status" % pid):
        k, _, v = l.partition(":")
        d[k] = v.split()
    return d


def memavail():
    for l in open("/proc/meminfo"):
        if l.startswith("MemAvailable"):
            return int(l.split()[1]) / 1024.0
    return 0


def estab():
    flt = " or ".join("src %s" % p if ":" in p else "sport = :%s" % p for p in ports)
    r = subprocess.run(["ss", "-H", "-t", "state", "established", "( %s )" % flt], capture_output=True, text=True)
    return len(r.stdout.splitlines())


f = open(out, "w")
f.write("epoch,proc_cpu_pct,host_busy_pct,host_steal_pct,rss_mb,hwm_mb,threads,fds,established,mem_avail_mb\n")
p0, h0, t0 = proc_ticks(), host(), time.time()
n = 0
while not os.path.exists(stop):
    time.sleep(1)
    try:
        p1, h1, t1 = proc_ticks(), host(), time.time()
        st = status()
        tot = h1[0] - h0[0] or 1
        if n % 5 == 0:
            est = estab()
        fds = len(os.listdir("/proc/%s/fd" % pid))
        f.write("%.0f,%.1f,%.1f,%.1f,%.1f,%.1f,%s,%d,%d,%.0f\n" % (
            t1, 100.0 * (p1 - p0) / tick / (t1 - t0), 100.0 * (1 - (h1[1] - h0[1]) / tot), 100.0 * (h1[2] - h0[2]) / tot,
            int(st["VmRSS"][0]) / 1024.0, int(st["VmHWM"][0]) / 1024.0, st["Threads"][0], fds, est, memavail()))
        f.flush()
        p0, h0, t0 = p1, h1, t1
        n += 1
    except FileNotFoundError:  # the process is gone
        f.write("%.0f,0,0,0,0,0,0,0,0,%.0f\n" % (time.time(), memavail()))
        break
f.close()
