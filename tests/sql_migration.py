"""Test-only guest. The callback runs inside SQL, including in Spark's Python worker."""
import http.client
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
import sys
import time
import uuid


instance = uuid.uuid4().hex
gate = os.environ["SQL_GATE"]


def sleep(seconds):
    # Stay in the UDF for at least the requested interval and until the host
    # has verified the destination. A slow migration must still overlap SQL.
    start = time.monotonic()
    conn = http.client.HTTPConnection(gate, timeout=240)
    try:
        conn.request("POST", "/" + instance)
        if conn.getresponse().status != 204:
            raise RuntimeError("SQL gate failed")
    finally:
        conn.close()
    time.sleep(max(0, seconds - (time.monotonic() - start)))
    return 0


def connect(engine):
    if engine == "spark":
        from pyspark.sql import SparkSession

        spark = (SparkSession.builder.master("local[2]").appName("migration")
                 .config("spark.ui.enabled", "false")
                 .config("spark.ui.showConsoleProgress", "false")
                 .getOrCreate())
        spark.udf.register("sleep", sleep, "int")
        return spark.version, lambda query: list(spark.sql(query).collect()[0])
    if engine == "duckdb":
        import duckdb

        db = duckdb.connect()
        db.create_function("sleep", sleep, ["INTEGER"], "INTEGER", side_effects=True)
        version = duckdb.__version__
    elif engine == "sqlite":
        import sqlite3

        db = sqlite3.connect(":memory:")
        db.create_function("sleep", 1, sleep)
        version = sqlite3.sqlite_version
    else:
        raise ValueError(engine)
    return version, lambda query: db.execute(query).fetchone()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()

    def do_POST(self):
        query = self.rfile.read(int(self.headers["Content-Length"])).decode()
        if query == "SELECT ? + 3":
            conn = http.client.HTTPConnection(gate, timeout=15)
            try:
                conn.request("GET", "/inputs/units")
                response = conn.getresponse()
                if response.status != 200:
                    raise RuntimeError("input unavailable")
                query = f"SELECT {int(response.read())} + 3"
            finally:
                conn.close()
        elif query not in ("SELECT sleep(12), 6*7", "SELECT 40+3"):
            return self.send_error(400)
        self.server.queries += 1
        row = execute(query)
        data = json.dumps(dict(row=row, instance=instance, version=version,
                               queries=self.server.queries)).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    version, execute = connect(sys.argv[1])
    # Readiness means a query has run, including Spark's lazy initialization.
    if list(execute("SELECT 1")) != [1]:
        raise RuntimeError("engine initialization failed")
    address, port = os.environ["STZ_ENGINE_ADDR"].split(":")
    with HTTPServer((address, int(port)), Handler) as server:
        server.queries = 0
        server.serve_forever()
