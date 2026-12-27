"""Run each real SQL engine twice across zero workers against a local S3 fixture."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import contextlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError
from urllib.request import urlopen

from local_cluster import BIN, check_exited, wait, worker_processes


EXAMPLES = BIN.parent / "examples/analytics"


class Storage(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/warehouse/inputs/sales.csv":
            return self.send_error(404)
        self.server.read_at = time.monotonic_ns()
        self.server.reads += 1
        data = self.server.sales
        if data is None:
            return self.send_error(404)
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@contextlib.contextmanager
def pool(tmp, env):
    def cli(*args):
        return subprocess.check_output([BIN / "stz", *args], cwd=tmp, env=env, text=True, timeout=90)

    def status():
        return json.loads(cli("status", "--json"))

    cli("doctor")
    state = tmp / ".stz/run.json"
    log = tmp / ".stz/controller.log"
    with subprocess.Popen([BIN / "stz", "up", "--foreground"], cwd=tmp, env=env) as controller:
        try:
            wait("analytics controller", lambda: state.exists() or controller.poll() is not None, bool, timeout=60)
            if controller.poll() is not None:
                raise RuntimeError(f"stz up exited with {controller.returncode}")
            yield cli, status, json.loads(state.read_text())
        except BaseException:
            if log.exists():
                print(log.read_text(errors="replace")[-4500:], file=sys.stderr)
            raise
        finally:
            if controller.poll() is None:
                # stz up --foreground forwards SIGTERM and waits for the pool.
                controller.terminate()
                try:
                    controller.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    controller.kill()
                    raise
        assert controller.returncode == 0


def run(engine, store, tmp):
    config = (EXAMPLES / f"{engine}.yaml").read_text()
    (tmp / "pool.yaml").write_text(config.replace(":8080", ":0").replace("5s", "2s"))
    shutil.copy(EXAMPLES / "server.py", tmp)
    scratch = tmp / "cache"
    scratch.mkdir()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("STZ_", "AWS_"))}
    env.update(PATH=str(Path(sys.executable).parent) + os.pathsep + env["PATH"],
               TMPDIR=str(scratch), SPARK_LOCAL_DIRS=str(scratch),
               JAVA_TOOL_OPTIONS=f"-Djava.io.tmpdir={scratch}",
               SALES_URI="s3://warehouse/inputs/sales.csv",
               AWS_ENDPOINT_URL_S3=f"http://127.0.0.1:{store.server_port}",
               AWS_ACCESS_KEY_ID="fixture", AWS_SECRET_ACCESS_KEY="fixture", AWS_DEFAULT_REGION="us-east-1")

    store.reads = 0
    with pool(tmp, env) as (cli, status, state):
        session = state["PID"]
        origin = status()["endpoint"]
        engines, initializations = set(), set()
        for value in (10, 20):
            store.sales = f"region,units\neast,{value}\nwest,8\neast,2\n".encode()
            start = time.monotonic()
            with urlopen(origin + "/query", timeout=150) as response:
                report = json.load(response)
                marker = response.headers["X-Engine-Init"]
            elapsed = time.monotonic() - start
            assert marker and marker not in initializations
            initializations.add(marker)
            assert report == {"engine": engine, "units": {"east": value + 2, "west": 8}}, report
            supervisors, python = worker_processes(session, "python3")
            assert len(supervisors) == len(python) == 1 and python.isdisjoint(engines)
            engines.update(python)
            _, java = worker_processes(session, "java")
            assert len(java) == (1 if engine == "spark" else 0), java
            if value == 10:
                # A failed GET must not serve cached data or poison the worker.
                store.sales = None
                try:
                    urlopen(origin + "/query", timeout=30).close()
                except HTTPError as error:
                    assert error.code == 500, error
                else:
                    raise AssertionError("missing sales object returned a report")
                store.sales = b"region,units\nnorth,42\n"
                with urlopen(origin + "/query", timeout=60) as response:
                    assert json.load(response)["units"] == {"north": 42}
                    assert response.headers["X-Engine-Init"] == marker
                assert worker_processes(session, "python3")[1] == python
            cli("wait", "--zero", "--timeout", "30s")
            check_exited(supervisors | python | java)
            leftover = [p.name for p in scratch.iterdir() if p.name.startswith(("spark-", "blockmgr-", "tmp"))]
            assert not leftover, leftover
            current = status()
            assert current["workers"] == 0 and current["endpoint"] == origin, current
            print(f"{engine} GET /query {report['units']} in {elapsed:.2f}s, returned to zero", flush=True)
        assert store.reads == 4, store.reads


if __name__ == "__main__":
    if not shutil.which("java") or any(importlib.util.find_spec(m) is None for m in ("duckdb", "boto3", "pyspark")):
        raise SystemExit("Install Java 17 or 21 and run python3 -m pip install -r examples/analytics/requirements.txt")
    with ThreadingHTTPServer(("127.0.0.1", 0), Storage) as store:
        threading.Thread(target=store.serve_forever, daemon=True).start()
        try:
            for engine in ("duckdb", "spark"):
                with tempfile.TemporaryDirectory() as directory:
                    run(engine, store, Path(directory))
        finally:
            store.shutdown()
