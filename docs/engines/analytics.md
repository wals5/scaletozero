# Query a CSV with DuckDB or Apache Spark

[DuckDB pool](../../examples/analytics/duckdb.yaml) · [Spark pool](../../examples/analytics/spark.yaml) · [Python service](../../examples/analytics/server.py) · [Pool operations](../usage.md)

Both examples expose `GET /query` at the same URL. The first request starts a worker and waits for the engine to initialize. A query sums units by region. After five idle seconds the worker shuts down. The next request starts a fresh process.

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

## Read an S3 object

Place a UTF-8 CSV with header `region,units` and integer counts in a readable bucket. Install `boto3` from the requirements above. Set `SALES_URI` and configure standard AWS SDK credentials and region **before** starting a pool. For an S3-compatible store also set `AWS_ENDPOINT_URL_S3` to the service origin.

```bash
export SALES_URI=s3://my-bucket/inputs/sales.csv
stz up -f examples/analytics/duckdb.yaml
curl -fsS http://127.0.0.1:8080/query
stz down
unset SALES_URI
```

Both engines use the same data path. Each request streams one object through boto3 to a temporary CSV, computes the report and discards the cached copy. Budget scratch space for the file and any engine spill. The response goes directly to the caller. No SQL service or distributed file system is required. The demo accepts one object per query and a fixed aggregation. For a custom report, change the query in `server.py` and restart the pool.

## Verify the integration

Run `make analytics-test` with the full environment active. The [test](../../tests/analytics_e2e.py) runs both real engines against a local S3 HTTP fixture. It changes the data between requests, removes the object and checks recovery after it returns. It also verifies that the same endpoint works after the Python and JVM processes exit and their scratch directories are released.

The application has no ScaleToZero dependency. To debug it directly, run `python3 examples/analytics/server.py duckdb --port 8000` and request `http://127.0.0.1:8000/query`. In managed mode `compute_ctl` supplies the port via the `{port}` argument and probes `/health`.

### Time to the first result

One run of `make analytics-test` gave the following times from sending `GET /query` at zero workers to receiving and decoding the complete report. Each query started a fresh process. Between wakes the test changed the CSV, increasing the east total from 12 to 22.

| Local engine | First wake | Second wake |
| --- | ---: | ---: |
| DuckDB 1.4.3 | 1.38 s | 2.11 s |
| PySpark 4.0.1, `local[2]` | 28.81 s | 24.41 s |

These are individual observations on a shared Linux host with a four-core quota, Python 3.12, OpenJDK 21 and a three-row CSV served over loopback. The times include engine initialization, object download and aggregation. Both Spark wakes include a fresh JVM. Set client and startup deadlines with enough room for your own workload. The [VM snapshot benchmark](../testing.md#wake-latency) uses a different engine and timing boundary.
