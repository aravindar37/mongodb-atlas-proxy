#!/usr/bin/env python3
"""Installs the driver versions the matrix runs, each in its own directory under .work/drivers/<language>/<version>/ so that
versions never share files. Needs network access (PyPI, npm, Maven Central, the Go module proxy, RubyGems).

  python3 tools/driver-matrix/install.py [python|node|java|go|ruby ...] [--only 4.9.2,6.8.0]

The versions to install are in VERSIONS below; add one and run again.
"""
import os, shutil, subprocess, sys, textwrap

HERE = os.path.dirname(os.path.abspath(__file__))
W = os.path.join(HERE, ".work", "drivers")

VERSIONS = {
    # pymongo version -> python used (older pymongo has no wheels for new pythons)
    "python": {"3.6.1": "3.8", "3.7.2": "3.8", "3.9.0": "3.8", "3.11.4": "3.9", "3.12.3": "3.10", "3.13.0": "3.10", "4.0.2": "3.10", "4.3.3": "3.10", "4.6.3": "3.12", "4.9.2": "3.13",
               "4.11.3": "3.13", "4.13.2": "3.13", "4.16.0": "3.13", "4.20.3": "3.13"},
    "node": ["3.3.5", "3.4.1", "3.5.0", "3.5.5", "3.5.9", "3.5.11", "3.6.12", "3.7.4", "4.1.4", "4.17.2", "5.9.2", "6.8.0", "6.22.0", "7.0.0", "7.10.0"],
    "java": ["3.11.3", "3.12.14", "4.0.5", "4.1.2", "4.2.3", "4.4.2", "4.8.2", "4.11.5", "5.0.1", "5.2.1", "5.5.1", "5.17.0"],
    "go": ["v1.7.5", "v1.8.4", "v1.11.9", "v1.14.1", "v1.17.10", "v2.0.0", "v2.11.0"],
    "ruby": ["2.14.0", "2.18.2", "2.19.3"],
}


def sh(cmd, cwd=None, check=True):
    r = subprocess.run(cmd, cwd=cwd, shell=isinstance(cmd, str), capture_output=True, text=True)
    if check and r.returncode:
        raise RuntimeError(f"{cmd}\n{r.stdout[-800:]}\n{r.stderr[-800:]}")
    return r


def fresh(path):
    shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path)
    return path


def want(only, v):
    return not only or v in only


def python(only):
    for v, py in VERSIONS["python"].items():
        if not want(only, v):
            continue
        d = os.path.join(W, "python", v)
        if os.path.exists(d + "/bin/python"):
            continue
        try:
            sh(["uv", "venv", "-q", "-p", py, d])
            sh(["uv", "pip", "install", "-q", "-p", d + "/bin/python", f"pymongo=={v}"])
            print("python", v, "ok", flush=True)
        except Exception as e:  # noqa
            print("python", v, "FAILED", str(e)[-300:], flush=True)


def node(only):
    for v in VERSIONS["node"]:
        if not want(only, v):
            continue
        d = os.path.join(W, "node", v)
        if os.path.exists(d + "/node_modules/mongodb"):
            continue
        try:
            fresh(d)
            open(d + "/package.json", "w").write('{"name":"dm","private":true}')
            sh(["npm", "install", "--silent", "--no-audit", "--no-fund", f"mongodb@{v}"], cwd=d)
            print("node", v, "ok", flush=True)
        except Exception as e:  # noqa
            print("node", v, "FAILED", str(e)[-300:], flush=True)


POM = textwrap.dedent("""\
    <project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>
    <groupId>dm</groupId><artifactId>dm</artifactId><version>1</version>
    <dependencies><dependency><groupId>org.mongodb</groupId><artifactId>mongodb-driver-sync</artifactId><version>%s</version></dependency></dependencies>
    </project>""")


def java(only):
    for v in VERSIONS["java"]:
        if not want(only, v):
            continue
        d = os.path.join(W, "java", v)
        if os.path.exists(d + "/lib") and os.listdir(d + "/lib"):
            continue
        try:
            fresh(d)
            open(d + "/pom.xml", "w").write(POM % v)
            sh(["mvn", "-q", "-B", "dependency:copy-dependencies", "-DoutputDirectory=lib"], cwd=d)
            print("java", v, "ok", sorted(os.listdir(d + "/lib")), flush=True)
        except Exception as e:  # noqa
            print("java", v, "FAILED", str(e)[-400:], flush=True)


def go(only):
    probes = os.path.join(HERE, "probes")
    for v in VERSIONS["go"]:
        if not want(only, v):
            continue
        d = os.path.join(W, "go", v)
        v2 = v.startswith("v2")
        src = os.path.join(probes, "go_probe_v2.go" if v2 else "go_probe.go")
        mod = "go.mongodb.org/mongo-driver/v2" if v2 else "go.mongodb.org/mongo-driver"
        try:
            fresh(d)
            text = open(src).read().replace("//go:build ignore\n\n", "", 1)  # the tag keeps these files out of the proxy's own `go build ./...`
            open(d + "/main.go", "w").write(text)
            open(d + "/go.mod", "w").write(f"module dmprobe\n\ngo 1.22\n")
            env = dict(os.environ, GOFLAGS="-mod=mod")
            subprocess.run(["go", "get", f"{mod}@{v}"], cwd=d, env=env, check=True, capture_output=True, text=True)
            r = subprocess.run(["go", "build", "-o", "probe", "."], cwd=d, env=env, capture_output=True, text=True)
            if r.returncode:
                raise RuntimeError(r.stderr[-600:])
            print("go", v, "ok", flush=True)
        except Exception as e:  # noqa
            print("go", v, "FAILED", str(getattr(e, 'stderr', '') or e)[-500:], flush=True)


def ruby(only):
    for v in VERSIONS["ruby"]:
        if not want(only, v):
            continue
        d = os.path.join(W, "ruby", v)
        if os.path.exists(d + "/gems"):
            continue
        try:
            fresh(d)
            sh(["gem", "install", "--no-document", "-i", d + "/gems", "mongo", "-v", v])
            print("ruby", v, "ok", flush=True)
        except Exception as e:  # noqa
            print("ruby", v, "FAILED", str(e)[-400:], flush=True)


if __name__ == "__main__":
    argv = sys.argv[1:]
    only = []
    if "--only" in argv:
        i = argv.index("--only")
        only = argv[i + 1].split(",")
        del argv[i:i + 2]
    args = [a for a in argv if not a.startswith("--")]
    for lang in args or ["python", "node", "java", "go", "ruby"]:
        globals()[lang](only)
