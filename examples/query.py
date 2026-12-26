"""Plain HTTP example. GET /query sums the sample, POST /query sums a JSON array."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sqlite3
import sys


class Query(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, "ok")
        if self.path == "/query":
            return self.total([10, 12, 20])
        self.reply(404, "unknown route")

    def do_POST(self):
        if self.path != "/query":
            return self.reply(404, "unknown route")
        try:
            length = int(self.headers["Content-Length"])
            if not 0 < length <= 65536:
                raise ValueError()
            rows = json.loads(self.rfile.read(length))
            if not isinstance(rows, list) or not all(type(v) is int and abs(v) < 10**12 for v in rows):
                raise ValueError()
        except (ValueError, TypeError):
            return self.reply(400, "expected a small JSON array of integers")
        self.total(rows)

    def total(self, rows):
        db = sqlite3.connect(":memory:")
        try:
            db.execute("CREATE TABLE samples (value INTEGER)")
            db.executemany("INSERT INTO samples VALUES (?)", ((v,) for v in rows))
            value, = db.execute("SELECT coalesce(sum(value), 0) FROM samples").fetchone()
            self.reply(200, str(value))
        finally:
            db.close()

    def reply(self, status, text):
        data = (text + "\n").encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Query).serve_forever()
