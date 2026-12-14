# Driver matrix

Tests which MongoDB drivers, driver versions and MongoDB server versions work through the proxy. The result is in
[driver-matrix-results.md](../../docs/compatibility/driver-matrix-results.md) (all numbers) and summarized in the [user guide](../../docs/user-guide.md#driver-and-server-compatibility).

## What it does

For each driver version the same **battery of 39 checks** runs twice:

* **through the proxy**, on four listeners of the proxy (no authentication, SCRAM-SHA-256 logins, TLS, TLS with client certificates);
* as a **control**, straight to the primary of the same replica set with no proxy.

A check that fails through the proxy and passes in the control is a failure of the proxy. A check that fails in both is a limit of the
driver or of the server (a driver that is too old for the server, an option the driver does not have). That is what makes a "does not
work" statement defensible. Checks that exist only for the proxy (`hello` says `mongos`, logins, TLS, secondary routing) have no control.

The checks are listed with their descriptions at the end of [driver-matrix-results.md](../../docs/compatibility/driver-matrix-results.md): connection and handshake, CRUD, bulk
writes, cursors and `getMore`, aggregation, indexes, error codes, write concerns and unacknowledged writes, transactions, causal
sessions, retryable writes (the server is told to fail one insert, or to close the connection, and the driver must retry and store the
document once), change streams with resume, GridFS, 10 MB documents and 60 MB batches, 32 concurrent workers, reads from secondaries,
URI options (`directConnection`, two hosts, `compressors`, `serverApi`, `retryReads`...), logins, TLS, and the options the README says
are not supported (`replicaSet=`, `loadBalanced=true`, SCRAM-SHA-1), which must be refused. After each run the proxy's own counts are
read from `/status`: the `appName` must have arrived, the secondary reads must have been sent to secondaries, and the injected failures
must show.

## Run it

```
cd tests/driver-matrix
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o ../../bin/mongodb-atlas-proxy-linux ../../proxy/cmd/mongodb-atlas-proxy   # the proxy for the containers
go build -o ../../bin/mongodb-atlas-proxy ../../proxy/cmd/mongodb-atlas-proxy                                               # the host binary (hash-password)
./up.sh 8.0                       # 3-node replica set of that server version + four proxies in Docker (127.0.0.1:27016-27019, admin 9100)
python3 install.py                # the driver versions listed in install.py, each in .work/drivers/<language>/<version>/
python3 run.py                    # every installed driver; --lang python,node,java,go,ruby,shell and --only 4.9.2,7.10.0 narrow it
python3 report.py                 # results/server-*.json -> docs/compatibility/driver-matrix-results.md
./down.sh
```

`install.py` needs `uv` (Python versions), Node and npm, Maven and a JDK, Go, Ruby (system Ruby 2.6 is enough for the gem versions
listed) and network access. The Node drivers 3.x and 4.x run on Node 18 (`npm i node@18` in `.work/node18`; newer Node breaks parts of
their URI parsing); the others run on the Node on the PATH. The shells are the ones in the MongoDB server images (`mongo` 4.4 and 5.0,
`mongosh` 2.8.3 and 2.14.3) and the `mongosh` on the PATH. To add a driver version, add it to `VERSIONS` in `install.py`. To add a
check, add it to every probe in `probes/` (`py_probe.py`, `node_probe.js`, `JavaProbe.java`, `go_probe.go`, `go_probe_v2.go`,
`ruby_probe.rb`, `shell_probe.js`) with the same name.

`run-servers.sh 7.0 6.0 5.0 4.4` does `up.sh`, `run.py` on a set of 11 representative driver versions and `down.sh` for each of those server versions. `up.sh` takes the server version as its argument (`4.4`, `5.0`, `6.0`, `7.0`, `8.0`); the results of each version are kept in
`results/server-<version>.json`, and a run only replaces the entries of the drivers it ran. The data of the servers is kept in
the containers, so nothing is left on the machine after `down.sh`. The certificates in `.work/certs` are throw-away files made by
`certs.sh`.

## Limits of this test

* The proxy runs in Docker in front of a replica set that `up.sh` starts; this tests behavior (wire protocol, handshake, errors,
  sessions), not performance or Atlas-specific features (SRV records, `mongodb+srv`, Atlas TLS, Atlas-only commands).
* Only the languages with a probe here are tested. C#/.NET, PHP, Rust, C++, Swift, Scala, Kotlin (which uses the Java driver) and the
  ODMs and frameworks on top of the drivers (Mongoose, Spring Data, Motor, Prisma and so on) are not. An ODM uses the driver in its
  dependencies, so the result of that driver version applies to the calls the ODM makes through it, but this has not been verified.
* A driver version is tested with one runtime (the Python, Node, JDK, Go or Ruby named in its result), not on every runtime it supports.
* The probes check that calls work and return the right values and error codes. They do not compare every field of every reply with
  a real server; for that, see [tests/compat](../../docs/compatibility/compat-suite.md).
