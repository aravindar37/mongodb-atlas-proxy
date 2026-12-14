# MongoDB API compatibility test

Shows that an application gets the same answers, the same errors and the same data whether it talks to MongoDB directly or
through mongodb-atlas-proxy. The harness runs each of its 157 cases twice, once on a client connected to the server and once on
a client connected to the proxy, and compares the return values, the errors and the final state of the database.

| | |
|---|---|
| [compatibility-report.html](compatibility-report.html) | The report: summary, differences found, every case with its result in every environment, and the test code. Download it and open it in a browser. |
| [compatibility-report.md](compatibility-report.md) | The same report as Markdown, without the test code. |
| [test-plan.md](test-plan.md) | What "compatible" means, the method, the environments, and every case by API area. |
| [`tests/compat/`](../../tests/compat/): `cases_*.go`, `main.go`, `env.go`, `normalize.go`, ... | The suite (Go, official MongoDB driver 1.14.0). It is a separate Go module, so it does not affect the proxy's own build. |
| [`tests/compat/results/*.json`](../../tests/compat/results/) | Raw results behind the reports: MongoDB 5.0 and 8.0 (local Docker) and Atlas 8.0.40 through EC2, before and after the wire-version fix. |
| [`tests/compat/ec2/compat_atlas.sh`](../../tests/compat/ec2/compat_atlas.sh) | How the Atlas run was started on the EC2 host. It reads the connection string from the proxy's root-only environment file, so credentials never appear on a command line. |

## Result

157 cases. No case fails on any server. On Atlas 8.0.40 (3 nodes), through the proxy with the wire-version fix, 156 pass and 1 is a
documented difference: reads with a secondary read preference are served by the primary, because the proxy does not route to
secondaries (see the Status section of the [user guide](../user-guide.md#status)). The three other differences found earlier (A03, W05, K02) were caused by how
the proxy answered the connection handshake and are fixed in this repository.

The runs were made on 2026-12-10 and 2026-12-11 with the proxy build as it was before the project was renamed to mongodb-atlas-proxy
(it was then still called mongobetween). The rename does not change the proxy's wire behaviour; the suite has not been rerun since.

## Run it

```
cd tests/compat

# a local replica set, and the proxy in front of it
COMPAT_DIRECT_URI='mongodb://localhost:27117/?replicaSet=rs0' go run . -proxy mongodb://127.0.0.1:27116/
```

Options: `-only <regexp>` (case id, area or name), `-skip <regexp>`, `-list`, `-v`, `-report file.json`, `-keep` (keep the scratch
databases), `-selftest` (two control cases that must FAIL), `-catalog file.json`. The exit status is 1 when any case is FAIL or ERROR.
Never put a connection string with credentials on the command line; set `COMPAT_DIRECT_URI` from a protected file or secret store.

The suite creates scratch databases named `pc<run>_<case>_d` and `_p` and drops them afterwards. A full run inserts about 150,000
documents and writes one 60 MB message, so think before pointing it at a shared or paid cluster.

## Rebuild the reports

```
go run . -catalog report/catalog.json
python3 report/gen_report.py       # writes docs/compatibility/compatibility-report.html and .md
```

`gen_report.py` needs only Python 3 and reads `report/catalog.json`, `results/*.json`, `cases_*.go`, `docs/compatibility/test-plan.md` and
`report/template.html`. Nothing is fetched from the network.
