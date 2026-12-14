# MongoDB API compatibility test

Shows that an application gets the same answers, the same errors and the same data whether it talks to MongoDB directly or
through mongodb-atlas-proxy. The harness runs each of its 157 cases twice, once on a client connected to the server and once on
a client connected to the proxy, and compares the return values, the errors and the final state of the database.

| | |
|---|---|
| [compatibility-report.html](compatibility-report.html) | The report: summary, differences found, every case with its result, and the test code. Download it and open it in a browser. |
| [compatibility-report.md](compatibility-report.md) | The same report as Markdown, without the test code. |
| [test-plan.md](test-plan.md) | What "compatible" means, the method, the environment, and every case by API area. |
| [`tests/compat/`](../../tests/compat/): `cases_*.go`, `main.go`, `env.go`, `normalize.go`, ... | The suite (Go, official MongoDB driver 1.14.0). It is a separate Go module, so it does not affect the proxy's own build. |
| [`tests/compat/results/atlas-8.0.40.json`](../../tests/compat/results/atlas-8.0.40.json) | Raw results behind the reports: the whole suite on Atlas 8.0.40, through the proxy. |
| [`tests/compat/run_atlas.sh`](../../tests/compat/run_atlas.sh) | Runs the suite against Atlas through a running proxy. It reads the connection string from the environment, so credentials never appear on a command line. |

## Result

157 cases. No case fails. On Atlas 8.0.40 (3 nodes), through the proxy, 156 pass and 1 is a documented difference (I07: the
`hello` probe of that case is answered as the primary, so it cannot show which member serves a read; routing of reads to secondaries is
covered by the replica set tests of the proxy).

## Run it

```
cd tests/compat

# a local replica set, and the proxy in front of it
COMPAT_DIRECT_URI='mongodb://localhost:27117/?replicaSet=rs0' go run . -proxy mongodb://127.0.0.1:27116/

# Atlas, through a running proxy
ATLAS_URI='mongodb+srv://...' ./run_atlas.sh mongodb://proxy-host:27016/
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

`gen_report.py` needs only Python 3 and reads `report/catalog.json`, `results/atlas-8.0.40.json`, `cases_*.go`, `docs/compatibility/test-plan.md` and
`report/template.html`. Nothing is fetched from the network.
