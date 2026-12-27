# Query a CSV with DuckDB or Apache Spark

[DuckDB pool](../../examples/analytics/duckdb.yaml) · [Spark pool](../../examples/analytics/spark.yaml) · [Python service](../../examples/analytics/server.py) · [Pool operations](../usage.md)

Both examples expose `GET /query` at the same URL and sum units by region. The first request starts a worker and waits for the engine to initialize. After five idle seconds the worker shuts down. The next request starts a fresh process locally or [restores an initialized VM](#run-in-a-vm).

## Run locally

From the repository root on Linux, build the binaries and activate a Python 3.10–3.12 virtual environment. The DuckDB example needs one package and the included [sales.csv](../../examples/analytics/sales.csv).

```bash
make build
python3 -m venv "$HOME/.venvs/stz-analytics"
. "$HOME/.venvs/stz-analytics/bin/activate"
python3 -m pip install duckdb==1.4.3
export PATH="$PWD/bin:$PATH"

stz up -f examples/analytics/duckdb.yaml
curl -fsS http://127.0.0.1:8080/query
stz wait --zero --timeout 30s
curl -fsS http://127.0.0.1:8080/query
stz down
```

Each response contains the same report.

```json
{"engine": "duckdb", "units": {"east": 7, "west": 5}}
```

For Spark, install Java 17 or 21 and the [example dependencies](../../examples/analytics/requirements.txt) in the same environment. PySpark downloads several hundred megabytes during installation. Allow extra time for the JVM and first query on each wake.

```bash
java -version
python3 -m pip install -r examples/analytics/requirements.txt
stz up -f examples/analytics/spark.yaml
curl -fsS http://127.0.0.1:8080/query
stz wait --zero --timeout 30s
curl -fsS http://127.0.0.1:8080/query
stz down
```

The Spark response reports `"engine": "spark"` with the same totals. The service runs PySpark in `local[2]` mode. Its driver and local execution threads share one machine and disappear together. [Distributed Spark scheduling](spark.md) is a separate design.

## Run in a VM

Use [DuckDB VM](../../examples/analytics/duckdb-vm.yaml) or [Spark VM](../../examples/analytics/spark-vm.yaml). On a Linux x86-64 host, install the [kernel and QEMU tools](../vm.md#build-the-guest), Docker and `ldd`. Activate the Python environment above with the full requirements installed. Spark also needs a local Java runtime. The [example builder](../../tests/analytics_image.py) packages the installed CPython, selected libraries, application and, for Spark, Java and its launcher tools into a local image. It was tested on Debian 13 with Python 3.12 and OpenJDK 21.

Run these commands at the repository root. Set `engine=spark` to run Spark instead. Image preparation is a one-time operation per build. Use a fresh output path for a new build and update `runtime.initrd` accordingly.

```bash
make build vm-kernel
export PATH="$PWD/bin:$PATH"
engine=duckdb
python3 -B tests/analytics_image.py "$engine" "stz-$engine:demo"
stz image build --image "stz-$engine:demo" --output "bin/vm/$engine.cpio.gz"

stz up -f "examples/analytics/$engine-vm.yaml"
curl -fsi http://127.0.0.1:8080/query
stz wait --zero --timeout 60s
stz status
curl -fsi http://127.0.0.1:8080/query
stz down
```

The first request pays for initialization and template capture. The service opens an in-memory DuckDB database or a local Spark session, executes `SELECT 1` and prepares the S3 client if configured. Only then does it listen for `/health`. The standard service adapter keeps admission closed while the VM runtime saves the initialized guest. No application data has been requested at this point.

At zero, the controller holds a [temporary VM image](../vm.md#snapshot-restore) and the proxy still listens. The second request restores that image into a new VM. The example's `X-Engine-Init` header stays the same across restores. Each worker UID changes. The controller has no SQL or engine-specific startup hooks. Set `startup.mode` to `cold` to force a fresh initialization on every wake. Stopping the controller discards the template.

Both YAML files select QEMU TCG so the example runs without KVM. Allow several minutes for Spark under emulation. The 2-vCPU guests use 1 GiB for DuckDB and 4 GiB for Spark. Allow extra host disk space for Docker, the packed guest, temporary build files and the snapshot.

## Read an S3 object

Place a UTF-8 CSV with header `region,units` and integer counts in a readable bucket. Install `boto3` from the requirements above. Set `SALES_URI` and configure standard AWS SDK credentials and region **before** starting a pool. For an S3-compatible store also set `AWS_ENDPOINT_URL_S3` to the service origin.

```bash
export SALES_URI=s3://my-bucket/inputs/sales.csv
stz up -f examples/analytics/duckdb.yaml
curl -fsS http://127.0.0.1:8080/query
stz down
unset SALES_URI
```

**For a VM**, the default YAML reads the bundled CSV. To select S3, also add the following list under the existing `engine` section before starting the pool. Export each listed variable on the host. Omit `AWS_ENDPOINT_URL_S3` for the default AWS endpoint. Include `AWS_SESSION_TOKEN` when using session credentials. The VM needs a guest-reachable endpoint. The tests reach a host loopback fixture via `10.0.2.2`.

```yaml
  env: [SALES_URI, AWS_DEFAULT_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_ENDPOINT_URL_S3]
```

Both engines use the same data path. Each request streams one object through boto3 to a temporary CSV, computes the report and discards the cached copy. Budget scratch space for the file and any engine spill. The response goes directly to the caller. No SQL service or distributed file system is required. The demo accepts one object per query and a fixed aggregation. For a custom report, change the query in `server.py`, rebuild the guest if using a VM and restart the pool.

## Verify the integration

Run `make analytics-test` with the full environment active. The [test](../../tests/analytics_e2e.py) runs both real engines against a local S3 HTTP fixture. It changes the data between requests, removes the object and checks recovery after it returns. It also verifies that the same endpoint works after the Python and JVM processes exit and their scratch directories are released.

The application has no ScaleToZero dependency. To debug it directly, run `python3 examples/analytics/server.py duckdb --port 8000` and request `http://127.0.0.1:8000/query`. In managed mode `compute_ctl` supplies the port via the `{port}` argument and probes `/health`.

### Local time to first result

One run of `make analytics-test` gave the following times from sending `GET /query` at zero workers to receiving and decoding the complete report. Each query started a fresh process. Between wakes the test changed the CSV, increasing the east total from 12 to 22.

| Local engine | First wake | Second wake |
| --- | ---: | ---: |
| DuckDB 1.4.3 | 1.43 s | 0.84 s |
| PySpark 4.0.1, `local[2]` | 28.58 s | 45.13 s |

These are individual observations on a shared Linux host with a four-core quota, Python 3.12, OpenJDK 21 and a three-row CSV served over loopback. The times include engine initialization, object download and aggregation. Both Spark wakes include a fresh JVM. Set client and startup deadlines with enough room for your own workload. The [VM snapshot benchmark](../testing.md#wake-latency) uses a different engine and timing boundary.

### VM time to first result

Run `make analytics-vm-test` in the same activated environment with the VM prerequisites above. It builds temporary images, runs both modes of each engine and removes the temporary tags and guest files. The default is two measured wakes per mode. For one engine or an existing build, use the [benchmark](../../tests/analytics_vm.py) directly.

```bash
make build vm-kernel
python3 -B tests/analytics_vm.py --engine duckdb --trials 3
python3 -B tests/analytics_vm.py --engine spark --image-dir bin/vm --trials 2
```

The timer starts when the client issues `GET /query` against an empty pool and stops after the complete HTTP body arrives. It includes admission, VM creation, boot or restore, readiness, the S3 download, SQL execution and the response. Image packaging, controller startup, client JSON validation and the idle interval are outside the timer. The first snapshot-enabled request includes both template creation and query execution. It is reported separately and excluded from the restore median.

Each trial starts with a live controller, a stable proxy URL and zero VMs. The fixture changes the CSV before each request. The test checks one fresh object read, the new totals, a new VM UID and the actual startup mode. A cold fallback fails the restore test. Each cold launch must return a new initialization marker. Restores must reuse the marker and template size from the first request.

The benchmark prints per-trial and median `phases_ms`. The controller measures [VM phases](../vm.md#startup-timing) with its own monotonic clock. The client and the fixture share a second monotonic clock. They record when the fixture receives the object GET and when the client has read the full response. The guest clock can change on restore and is never used to compare these events.

| Engine | Cold results (s) | First result with capture (s) | Restored results (s) | Restored median (s) |
| --- | --- | ---: | --- | ---: |
| DuckDB 1.4.3 | 36.211, 31.258, 30.328 | 30.715 | 2.486, 2.061, 2.319 | 2.319 |
| Spark 4.0.1, `local[2]` | 274.173 | 296.399 | 56.332, 47.830, 43.740 | 47.830 |

**One-time costs.** On the first snapshot-enabled request, the wait for the unassigned guest and engine to become ready took 27.45 s for DuckDB and 230.68 s for Spark. Freezing, capturing and resuming took another 1.91 s and 10.89 s respectively. The controller retained 257,853,981 bytes for DuckDB and 1,254,622,359 bytes for Spark at zero VMs. Each restored query reused this initialized state while the east total changed from 12 at capture to 13, 14 and 15.

**Restored requests, in milliseconds.** Each cell is the median of three [individual samples](../measurements/analytics.csv) for that measurement. A cumulative time already includes earlier phases. Independent medians need not add up to the median of the total.

| Measurement | DuckDB | Spark |
| --- | ---: | ---: |
| Open gateway | 63.9 | 113.9 |
| Launch paused VM and attach network | 42.8 | 96.2 |
| Enable incoming migration and connect | 28.2 | 40.2 |
| Load VM state through confirmed pause | 163.8 | 1,152.6 |
| Resume through confirmed running | 6.8 | 4.1 |
| **VM state restore, previous three phases** | **188.7** | **1,222.1** |
| Activate worker identity and clock | 407.4 | 484.0 |
| Verify engine readiness | 234.8 | 247.2 |
| Check CPU and memory | 63.8 | 74.8 |
| Gateway start to verified worker | 1,079.3 | 2,270.3 |
| Gateway start to first dispatch reservation | 1,116.2 | 2,342.3 |
| Client request to object GET | 1,412.9 | 3,038.5 |
| Object GET to complete client response | 741.2 | 45,036.5 |

Spark spent most of the restored request after the object GET. This interval includes the download, CSV processing, aggregation, sort and HTTP response. A faster VM restore alone has little effect on that part of the request.

**Restore comparison.** Earlier trials with the same guest images, before free-page reporting and local file streaming, took 409 ms for DuckDB (five restores) and 1,836 ms for Spark (two restores) to return QEMU to `running`. Template sizes were 285,491,156 and 1,800,131,000 bytes respectively. The optimized path reduced the stored state by about 10% and 30%. The runs had different host contention. Use the phase measurements to locate costs on your own host.

**Test environment.** These historical runs predate the incoming guest change in `1c0f788`. New multi-vCPU TCG restores use parallel translation while cold boots use one translation thread. Both original modes used the same packed guest per engine, Linux 6.12.60, Python 3.12, boto3 1.42.20 and QEMU 10.0.13 with single-threaded TCG. Spark used OpenJDK 21. The local S3 fixture served a three-row CSV over the VM gateway. The shared Linux host had a four-core quota and no accessible KVM device. The Spark groups ran concurrently on separate CPU sets. Other tests shared the host. These samples include only one cold Spark run. They cannot predict KVM latency, production storage costs or tail latency.

The script runs modes sequentially by default. Select `--mode cold` or `--mode snapshot` for an independent run. Use `STZ_TEST_ACCEL=kvm` on a host with KVM access or `STZ_TEST_QEMU` for a specific QEMU binary.
