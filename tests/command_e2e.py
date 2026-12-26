#!/usr/bin/env python3
"""Drive command workers through the production local controller on Linux."""
import ctypes
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from local_cluster import BIN, check_exited, controller, wait, worker_processes


UPPERCASE = Path(__file__).resolve().parents[1] / "examples" / "uppercase.py"
INPUT = "inputs/source"
DATA = b"lower\x00Case\n" * 16000
ARGS = ("$literal argument", "--as-is")

# Record attempts outside stdout. A failed or timed-out command deliberately
# produces some stdout before stopping to exercise the publication boundary.
FILTER = r"""
import os
from pathlib import Path
import subprocess
import sys
import time

assert sys.argv[1:] == ["$literal argument", "--as-is"]
job, attempt = os.environ["STZ_JOB_ID"], os.environ["STZ_ATTEMPT"]
assert os.environ["STZ_INPUT"] == "inputs/source"
assert os.environ["STZ_OUTPUT"] == f"results/{job}/{attempt}/data"
assert os.environ["TEST_OPTION"] == "hello"
data = sys.stdin.buffer.read()
root = Path(__file__).parent
trace = root / "runs" / job
trace.mkdir(parents=True, exist_ok=True)
first = not any(trace.iterdir())
(trace / attempt).touch(exist_ok=False)
print("filter started", file=sys.stderr)

if job == "fail" or (first and job in ("retry", "timeout", "active")):
    print("do not publish", flush=True)
    if job == "timeout":
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        (root / "pids").write_text(f"{os.getpid()} {child.pid}")
        child.wait()
    if job == "active":
        (root / "entered").touch()
        while not (root / "release").exists():
            time.sleep(0.01)
    sys.exit(17)
sys.stdout.buffer.write(job.encode() + b":" + data[::-1])
"""


def options(root):
    return ["--adapter=command", f"--command-root={root}", "--work-timeout=2s", "--max-attempts=2"]


def start(root, command):
    return controller(root, max_workers=1, idle="300ms", command=command, flags=options(root),
                      environment={"TEST_OPTION": "hello", "STZ_JOB_ID": "overridden"})


def reject(root, command):
    args = [BIN / "scaletozero", "--listen=127.0.0.1:0", "--runtime=local",
            f"--db={root / 'jobs.db'}", *options(root), "--", *command]
    env = {k: v for k, v in os.environ.items() if not k.startswith(("STZ_", "AWS_"))}
    result = subprocess.run(args, capture_output=True, text=True, timeout=5, env=env)
    assert result.returncode != 0 and "engine revision mismatch" in result.stderr, result


def verify(root, api, name, attempts=1):
    job = api.finished(name, attempts=attempts)
    key = f"results/{name}/{job['attempt']}/data"
    expected = DATA.upper() if name == "example" else name.encode() + b":" + DATA[::-1]
    assert job["result"] == {"output": key, "bytes": len(expected)}, job
    assert list((root / "results" / name).glob("*/data")) == [root / key], job
    assert (root / key).read_bytes() == expected
    if name != "example":
        trace = list((root / "runs" / name).iterdir())
        assert len(trace) == attempts and job["attempt"] in {p.name for p in trace}, trace
    return job


def completed(root):
    command = [sys.executable, UPPERCASE]
    with start(root, command) as api:
        api.submit("example", INPUT)
        original = verify(root, api, "example")
        api.pool(0, 0)
    reject(root, ["/bin/cat"])
    with start(root, command) as api:
        api.submit("example", INPUT, (200,))
        assert verify(root, api, "example") == original
        api.pool(0, 0)


def failures(root):
    script = root / "filter.py"
    script.write_text(FILTER)
    with start(root, [sys.executable, script, *ARGS]) as api:
        api.submit("fail", INPUT)
        failed = api.finished("fail", "failed", attempts=2)
        assert "result" not in failed and not (root / "results" / "fail").exists(), failed
        assert len(list((root / "runs" / "fail").iterdir())) == 2
        for name in ("retry", "timeout"):
            api.submit(name, INPUT)
            original = verify(root, api, name, 2)
            api.submit(name, INPUT, (200,))
            assert api.job(name) == original
        check_exited({int(pid) for pid in (root / "pids").read_text().split()})
        api.pool(0, 0)


def interrupted(root):
    script = root / "filter.py"
    script.write_text(FILTER)
    command = [sys.executable, script, *ARGS]
    with start(root, command) as api:
        api.submit("active", INPUT)
        wait("command entry", (root / "entered").exists, bool)
        active = api.job("active")
        api.submit("queued", INPUT)
        assert active["state"] == "running" and api.job("queued")["attempts"] == 0
        supervisors, tasks = worker_processes(api.proc.pid, api.engine)
        assert len(supervisors) == 2 and len(tasks) == 1, (supervisors, tasks)
        api.seen.update(supervisors | tasks)
        api.crash()
        (root / "release").touch()
    script.write_text(FILTER + "\n# new version\n")
    reject(root, command)
    script.write_text(FILTER)
    reject(root, [sys.executable, UPPERCASE])
    with start(root, command) as api:
        verify(root, api, "queued")
        new = verify(root, api, "active", 2)
        assert new["attempt"] != active["attempt"] and new["revision"] == active["revision"]
        api.pool(0, 0)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("run without Python -O so all assertions execute")
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(36, 1, 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER for interrupted()
        raise OSError(ctypes.get_errno(), "cannot adopt orphaned supervisors")
    for scenario in (completed, failures, interrupted):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "inputs").mkdir()
            (root / INPUT).write_bytes(DATA)
            scenario(root)
            assert (root / INPUT).read_bytes() == DATA
            print(f"command {scenario.__name__} passed")
