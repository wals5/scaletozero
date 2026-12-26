"""Process and HTTP helpers for local end-to-end tests on Linux."""
import contextlib
import http.client
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit


BIN = Path(__file__).resolve().parents[1] / "bin"


def wait(description, read, matches, timeout=15):
    deadline = time.monotonic() + timeout
    while True:
        value = read()
        if matches(value):
            return value
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{description}: last observation {value!r}")
        time.sleep(0.05)


def worker_processes(session, engine="object-worker"):
    # The controller starts a private session. Engines use a different
    # process group but inherit this session ID from compute_ctl.
    processes = {"compute_ctl": set(), engine: set()}
    for path in Path("/proc").glob("[0-9]*/stat"):
        with contextlib.suppress(FileNotFoundError, ProcessLookupError, PermissionError):
            head, _, tail = path.read_text(errors="replace").rpartition(")")
            name = head.split("(", 1)[1]
            if name in processes and int(tail.split()[3]) == session:
                processes[name].add(int(path.parent.name))
    return processes["compute_ctl"], processes[engine]


def check_exited(pids):
    def remaining():
        for pid in pids:
            # After a controller crash the test subreaper adopts compute_ctl.
            with contextlib.suppress(ChildProcessError):
                os.waitpid(pid, os.WNOHANG)
        return {p for p in pids if Path(f"/proc/{p}").exists()}

    wait("process cleanup", remaining, lambda live: not live)


class Controller:
    def __init__(self, proc, url, engine, token):
        self.proc = proc
        self.address = urlsplit(url).netloc
        self.engine = engine
        self.token = token
        self.seen = set()
        self.crashed = False

    def crash(self):
        self.proc.kill()
        assert self.proc.wait(timeout=5) == -signal.SIGKILL
        self.crashed = True

    def request(self, path, job=None, expected=(200,), *, auth=True):
        conn = http.client.HTTPConnection(self.address, timeout=5)
        try:
            headers = {"Authorization": "Bearer " + self.token} if auth and self.token else {}
            if job is None:
                conn.request("GET", path, headers=headers)
            else:
                headers["Content-Type"] = "application/json"
                conn.request("POST", path, json.dumps(job), headers)
            response = conn.getresponse()
            body = response.read()
            assert response.status in expected, (path, response.status, body)
            return response.status, json.loads(body) if response.status < 400 else None
        finally:
            conn.close()

    def submit(self, job_id, key, expected=(202,)):
        code, job = self.request("/v1/jobs", {"id": job_id, "input": key}, expected)
        if code < 400:
            assert (job["id"], job["input"]) == (job_id, key), job
        return code

    def job(self, job_id):
        return self.request("/v1/jobs/" + job_id)[1]

    def finished(self, job_id, state="succeeded", attempts=1):
        job = wait(job_id, lambda: self.job(job_id), lambda j: j["state"] in ("succeeded", "failed"))
        assert job["state"] == state and job["attempts"] == attempts, job
        return job

    def pool(self, workers, running, *, queued=0, target=None, draining=None):
        expected = {"workers": workers, "running": running, "queued": queued,
                    "target": running if target is None else target}
        if draining is not None:
            expected["draining"] = draining

        def observe():
            status = self.request("/v1/pool")[1]
            supervisors, engines = worker_processes(self.proc.pid, self.engine)
            return status, supervisors, engines

        def ready(sample):
            status, supervisors, engines = sample
            return (len(supervisors) == len(engines) == workers
                    and all(status[k] == v for k, v in expected.items()))

        _, supervisors, engines = wait(f"pool {expected}", observe, ready)
        processes = supervisors | engines
        self.seen.update(processes)
        if not workers:
            check_exited(self.seen)
        print(f"pool={expected} compute_ctl={sorted(supervisors)} engines={sorted(engines)}")
        return processes


@contextlib.contextmanager
def controller(root, *, max_workers=2, slots=1, storage=None, idle="1500ms",
               command=None, flags=(), environment=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("STZ_", "AWS_"))}
    env.update(environment or {})
    env.update(storage or {})
    if command is None:
        command = [BIN / "object-worker"]
        if storage is None:
            command.extend(["--root", root, "--delay=1s"])
    engine = Path(command[0]).name[:15]  # Linux task name in /proc/<pid>/stat.
    args = [
        BIN / "scaletozero", "--listen=127.0.0.1:0", "--runtime=local",
        f"--db={root / 'jobs.db'}", "--interval=50ms", f"--idle-timeout={idle}",
        f"--max-workers={max_workers}", f"--slots={slots}", "--max-attempts=3", *flags, "--", *command,
    ]
    with tempfile.TemporaryFile("w+") as log, subprocess.Popen(
        args, stdout=subprocess.PIPE, stderr=log, text=True, start_new_session=True,
        env=env,
    ) as proc:
        client = None
        try:
            try:
                if not select.select([proc.stdout], [], [], 15)[0]:
                    raise TimeoutError("waiting for controller URL")
                url = proc.stdout.readline().strip()
                assert url.startswith("http://127.0.0.1:"), url
                client = Controller(proc, url, engine, env.get("STZ_API_TOKEN"))
                yield client
            finally:
                supervisors, engines = worker_processes(proc.pid, engine)
                proc.terminate()
                try:
                    proc.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
                    raise
                finally:
                    seen = client.seen if client else set()
                    check_exited(supervisors | engines | seen)
            assert proc.returncode == (-signal.SIGKILL if client.crashed else 0), proc.returncode
        except BaseException:
            log.seek(0)
            print(log.read(), file=sys.stderr)
            raise
