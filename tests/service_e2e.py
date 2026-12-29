"""Exercise real clients, the fixed listener and process lifecycle with stz."""
from concurrent.futures import ThreadPoolExecutor
import contextlib
import errno
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit

from local_cluster import BIN, wait, worker_processes, check_exited

ENV = {k: v for k, v in os.environ.items() if not k.startswith(("STZ_", "AWS_"))}


class Fixture(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            Path("probed").touch()
            self.send_response(503 if Path("offline").exists() else 200)
            self.end_headers()
            return
        with open("arrivals", "a") as f:
            f.write(f"{os.getpid()} {self.path}\n")
        if self.path == "/hold":
            wait("unblock handler", Path("open").exists, bool)
        if self.path == "/lost":
            self.close_connection = True
            return
        if self.path == "/accepted":
            self.send_response(202)
            self.end_headers()
            return
        self.send_response(200)
        self.end_headers()
        self.wfile.write(str(os.getpid()).encode())


def cli(*args, error=None):
    result = subprocess.run([BIN / "stz", *args], capture_output=True, env=ENV, text=True, timeout=40)
    if error is None:
        assert result.returncode == 0, result
    else:
        assert result.returncode != 0 and error in result.stderr, result
    return result.stdout


def status():
    return json.loads(cli("status", "--json"))


def request(url, path="/query", code=200, data=None):
    conn = http.client.HTTPConnection(urlsplit(url).netloc, timeout=20)
    try:
        conn.request("POST" if data else "GET", path, data)
        res = conn.getresponse()
        content = res.read()
        assert res.status == code, (path, res.status, content)
        return content
    finally:
        conn.close()


@contextlib.contextmanager
def run(config):
    Path("pool.yaml").write_text(config)
    cli("doctor")
    with subprocess.Popen([BIN / "stz", "up", "--foreground"], env=ENV) as p:
        try:
            file = Path(".stz/run.json")
            wait("control plane", file.exists, bool)
            state = json.loads(file.read_text())
            yield status()["endpoint"], state["PID"]
        except BaseException:
            print(cli("logs"), file=sys.stderr)
            raise
        finally:
            Path("open").touch()
            cli("down")
            assert p.wait(timeout=10) == 0
    assert not list(Path().glob("*.db")), "service wrote a job database"


def example():
    samples = BIN.parent / "examples"
    shutil.copy(samples / "query.py", ".")
    config = (samples / "compute.yaml").read_text().replace(":8080", ":0").replace("5s", "500ms")
    with run("listen: 127.0.0.1:0\n" + config) as (url, session):
        assert not any(worker_processes(session, "python3"))
        cli("submit", "inputs/a", error="service pools")
        # Keep one public TCP connection open while the entire worker
        # disappears. An idle HTTP connection must not hold a compute slot.
        with contextlib.closing(http.client.HTTPConnection(urlsplit(url).netloc, timeout=10)) as client:
            client.request("GET", "/query")
            assert client.getresponse().read() == b"42\n"
            connection = client.sock
            assert connection is not None
            before, engine = worker_processes(session, "python3")
            assert len(before) == len(engine) == 1
            cli("wait", "--zero", "--timeout", "5s")
            check_exited(before | engine)
            assert status()["endpoint"] == url
            client.request("POST", "/query", b"[3,5]")
            assert client.getresponse().read() == b"8\n"
            assert client.sock is connection and connection.fileno() >= 0
            after, restarted = worker_processes(session, "python3")
            assert len(after) == len(restarted) == 1
            assert before.isdisjoint(after) and engine.isdisjoint(restarted)
        assert request(url, data=b"{}", code=400).startswith(b"expected")
        request(url, "/status", 404)
        cli("wait", "--zero", "--timeout", "5s")
        assert not any(worker_processes(session, "python3"))


def config(probe, workers=1, *, wait_timeout="2s"):
    return f"""listen: 127.0.0.1:0
engine:
  adapter: service
  command: [python3, "{Path(__file__).resolve()}", serve, "{{port}}"]
  readiness: {probe}
endpoint: {{listen: "127.0.0.1:0", maxPending: 2, waitTimeout: {wait_timeout}}}
scaling: {{maxWorkers: {workers}, idleTimeout: 350ms, interval: 50ms}}
startup: {{timeout: 1s}}
"""


def burst():
    with run(config("{tcp: true}", 2)) as (url, session), ThreadPoolExecutor(4) as pool:
        a = pool.submit(request, url, "/hold")
        b = pool.submit(request, url, "/hold")
        try:
            wait("both requests admitted", status, lambda s: s["running"] == 2)
            pending = [pool.submit(request, url) for _ in range(2)]
            wait("bounded backlog", status, lambda s: s["queued"] == 2)
            request(url, code=429)
            cli("wait", "--zero", "--timeout", "450ms", error="timed out")
            assert len(worker_processes(session, "python3")[1]) == 2
        finally:
            Path("open").touch()
        workers = {a.result(), b.result()}
        assert len(workers) == 2 and all(f.result() in workers for f in pending)
        cli("wait", "--zero", "--timeout", "5s")
        assert len(Path("arrivals").read_text().splitlines()) == 4


def disconnected():
    with run(config("{tcp: true}", 2)) as (url, session):
        with socket.create_connection(("127.0.0.1", urlsplit(url).port)) as sock:
            sock.sendall(b"GET /hold HTTP/1.1\r\nHost: test\r\n\r\n")
            wait("engine accepted", lambda: Path("arrivals").exists() and Path("arrivals").read_text(), bool)
        # The client is gone. The supervisor still has work in its only slot.
        cli("wait", "--zero", "--timeout", "500ms", error="timed out")
        original = Path("arrivals").read_text().split()[0]
        assert request(url).decode() != original
        assert len(worker_processes(session, "python3")[1]) == 2
        Path("open").touch()
        cli("wait", "--zero", "--timeout", "5s")
        assert len(Path("arrivals").read_text().splitlines()) == 2


def aborted():
    Path("offline").touch()
    with run(config("{http: {path: /health}}")) as (url, session):
        with socket.create_connection(("127.0.0.1", urlsplit(url).port)) as sock:
            sock.sendall(b"GET /hold HTTP/1.1\r\nHost: test\r\n\r\n")
            wait("worker warming", Path("probed").exists, bool)
        cli("wait", "--zero", "--timeout", "5s")
        assert not any(worker_processes(session, "python3"))
        assert not Path("arrivals").exists()
        request(url, code=504)
        Path("offline").unlink()
        assert request(url).strip().isdigit()
        cli("wait", "--zero", "--timeout", "5s")
        assert len(Path("arrivals").read_text().splitlines()) == 1


def timed_out():
    settings = config("{tcp: true}").replace("maxPending: 2", "maxPending: 2, requestTimeout: 300ms")
    with run(settings) as (url, session):
        request(url, "/hold", 504)
        cli("wait", "--zero", "--timeout", "5s")
        assert not any(worker_processes(session, "python3"))
        assert request(url).strip().isdigit()
        cli("wait", "--zero", "--timeout", "5s")
        assert [line.split()[1] for line in Path("arrivals").read_text().splitlines()] == ["/hold", "/query"]


def probe_cleanup():
    # A short-lived readiness script can leave children in its process group.
    probe = """{exec: [/bin/sh, "-c", "if [ ! -f child ]; then sleep 30 & echo $! > child; fi"]}"""
    with run(config(probe)) as (url, _):
        assert request(url).strip().isdigit()
        assert not Path("/proc", Path("child").read_text().strip()).exists()
        cli("wait", "--zero", "--timeout", "5s")


def port_collision():
    Path("collide").touch()
    # Allow two process starts plus the controller's backoff within one request.
    with run(config("{http: {path: /health}}", wait_timeout="6s")) as (url, session):
        serving = request(url).decode()
        assert Path("failed_pid").read_text() != serving
        cli("wait", "--zero", "--timeout", "5s")
        assert Path("arrivals").read_text().splitlines() == [f"{serving} /query"]
        assert not any(worker_processes(session, "python3"))


def no_replay():
    with run(config("{exec: [/bin/true]}")) as (url, _):
        for path in ("/lost", "/accepted"):
            request(url, path, 502)
            cli("wait", "--zero", "--timeout", "5s")
        assert [l.split()[-1] for l in Path("arrivals").read_text().splitlines()] == ["/lost", "/accepted"]


if __name__ == "__main__":
    if sys.argv[1:2] == ["serve"]:
        address = ("127.0.0.1", int(sys.argv[2]))
        if Path("collide").exists():
            # Reserve the address without listening so no probe can succeed.
            with socket.socket() as occupied:
                occupied.bind(address)
                try:
                    ThreadingHTTPServer(address, Fixture)
                except OSError as error:
                    if error.errno != errno.EADDRINUSE:
                        raise
                    Path("failed_pid").write_text(str(os.getpid()))
                    Path("collide").unlink()
                    sys.exit(1)
                raise AssertionError("unexpected bind success")
        ThreadingHTTPServer(address, Fixture).serve_forever()
    else:
        home = Path.cwd()
        for scenario in (example, burst, disconnected, aborted, timed_out, probe_cleanup, port_collision, no_replay):
            with tempfile.TemporaryDirectory() as directory:
                os.chdir(directory)
                try:
                    scenario()
                finally:
                    os.chdir(home)
                print("service", scenario.__name__, "passed", flush=True)
