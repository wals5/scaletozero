"""One read-only sales report, served by DuckDB or a local Spark driver."""
import argparse
import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import tempfile
import uuid
from urllib.parse import urlsplit


@contextlib.contextmanager
def sales_source(uri):
    """Prepare the SDK once. Each request still fetches the current object."""
    if uri is None:
        path = Path(__file__).with_name("sales.csv").resolve()
        yield lambda: contextlib.nullcontext(path)
        return

    import boto3

    source = urlsplit(uri)
    if source.scheme != "s3" or not source.netloc or not source.path.strip("/") or source.query or source.fragment:
        raise ValueError("SALES_URI must name one CSV object, e.g. s3://my-bucket/inputs/sales.csv")

    @contextlib.contextmanager
    def download():
        with tempfile.TemporaryDirectory() as cache:
            path = Path(cache) / "sales.csv"
            obj = s3.get_object(Bucket=source.netloc, Key=source.path[1:])
            with contextlib.closing(obj["Body"]) as stream, path.open("wb") as target:
                shutil.copyfileobj(stream, target)
            yield path

    with contextlib.closing(boto3.client("s3")) as s3:
        yield download


def start(engine):
    # Readiness means the SQL engine can execute a query. Never read the
    # user's object or leave a connection to an external service open here.
    if engine == "duckdb":
        import duckdb

        database = duckdb.connect()
        database.execute("SELECT 1").fetchone()

        def totals(path):
            # Each request uses a separate cursor on the resident database.
            with database.cursor() as db:
                return db.execute("""
                    SELECT region, sum(units)
                    FROM read_csv(?, header=true, types={'region':'VARCHAR', 'units':'BIGINT'})
                    GROUP BY region ORDER BY region
                """, [str(path)]).fetchall()

        return totals

    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[2]").appName("sales")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sql("SELECT 1").collect()

    def totals(path):
        sales = spark.read.csv(path.as_uri(), schema="region STRING, units LONG", header=True,
                               enforceSchema=False, mode="FAILFAST")
        return sales.groupBy("region").sum("units").orderBy("region").collect()

    return totals


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            self.send_response(200)
            self.end_headers()
            return
        if self.path != "/query":
            return self.send_error(404)
        try:
            with self.server.sales_csv() as path:
                values = dict(self.server.totals(path))
            data = json.dumps({"engine": self.server.engine, "units": values}).encode()
        except Exception as error:
            self.log_error("Query failed: %s", error)
            return self.send_error(500, "Could not read sales data")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("X-Engine-Init", self.server.initialization)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("engine", choices=["spark", "duckdb"])
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    print(f"Starting {args.engine}", flush=True)
    totals = start(args.engine)
    with sales_source(os.environ.get("SALES_URI")) as source, ThreadingHTTPServer(
        ("127.0.0.1", args.port), Handler
    ) as server:
        server.sales_csv = source
        server.engine, server.totals = args.engine, totals
        # A template and its restored copies share this diagnostic marker.
        server.initialization = uuid.uuid4().hex
        print(f"Ready {args.engine} {server.initialization}", flush=True)
        server.serve_forever()
