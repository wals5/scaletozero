#!/usr/bin/env python3
"""Exercise the real Linux controller, supervisors and engines, with no cluster."""
import concurrent.futures
import fcntl
import os
from pathlib import Path
import signal
import sys
import tempfile

from local_cluster import check_exited, controller, wait, worker_processes


def verify(root, job):
    key = f"results/{job['id']}/{job['attempt']}/data"
    expected = (root / job["input"]).read_bytes().upper()
    assert job["result"] == {"output": key, "bytes": len(expected)}, job
    assert (root / key).read_bytes() == expected, job
    assert list((root / "results" / job["id"]).glob("*/data")) == [root / key], job


def exercise(root, held):
    (root / "inputs/b").write_bytes(b"Second object\n")
    with controller(root) as c:
        c.pool(0, 0)
        c.submit("bad", "inputs/../other", (400,))
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
                codes = executor.map(lambda _: c.submit("A", "inputs/a", (200, 202)), range(8))
                assert sorted(codes) == [200] * 7 + [202]
            c.submit("A", "inputs/b", (409,))
            first = c.pool(1, 1)
            # A read-only open from the engine requests a lease downgrade.
            # Keep it blocked through the entire idle interval of worker B.
            wait("A reached storage", lambda: fcntl.fcntl(held, fcntl.F_GETLEASE), lambda mode: mode == fcntl.F_RDLCK)
            active = c.job("A")
            c.submit("B", "inputs/b")
            both = c.pool(2, 2)
            assert first < both, (first, both)
            verify(root, c.finished("B"))
            assert c.pool(1, 1) == first
            check_exited(both - first)
            assert c.job("A") == active and active["state"] == "running", active
        finally:
            held.close()  # Release A's input even if a prior observation failed.

        saved = c.finished("A")
        verify(root, saved)
        c.pool(0, 0)
        c.submit("C", "inputs/a")
        assert c.pool(1, 1).isdisjoint(both)
        verify(root, c.finished("C"))
        c.pool(0, 0)

        # Kill only the engine in this test's private session. The supervisor
        # must exit and the controller must retry under a new attempt key.
        c.submit("lost", "inputs/b")
        lost = c.pool(1, 1)
        first_try = c.job("lost")
        _, engines = worker_processes(c.proc.pid)
        assert len(engines) == 1 and engines <= lost and first_try["state"] == "running"
        os.kill(engines.pop(), signal.SIGKILL)
        recovered = c.finished("lost", attempts=2)
        assert first_try["attempt"] != recovered["attempt"]
        assert first_try["worker"] != recovered["worker"]
        check_exited(lost)
        verify(root, recovered)
        c.pool(0, 0)

        c.submit("missing", "inputs/missing")
        c.pool(1, 1)
        failed = c.finished("missing", "failed")
        assert failed["error"] and not failed.get("result"), failed
        # SIGTERM with a live worker must reap both child processes.
        assert worker_processes(c.proc.pid)[0]

    with controller(root) as c:
        c.submit("A", "inputs/a", (200,))
        assert c.job("A") == saved
        verify(root, saved)
        c.pool(0, 0)


def main():
    if not __debug__:
        raise SystemExit("run without Python -O so all assertions execute")
    # Linux write leases provide a deterministic input barrier while the
    # HTTP readiness endpoint remains responsive. Try tmpfs on other filesystems.
    signal.signal(signal.SIGIO, signal.SIG_IGN)
    for parent in (None, "/dev/shm"):
        with tempfile.TemporaryDirectory(dir=parent) as folder:
            root = Path(folder)
            (root / "inputs").mkdir()
            with (root / "inputs/a").open("wb") as held:
                held.write(b"first object\n")
                held.flush()
                try:
                    fcntl.fcntl(held, fcntl.F_SETLEASE, fcntl.F_WRLCK)
                except OSError as exc:
                    print(f"{root}: Linux file leases unavailable: {exc}", file=sys.stderr)
                    continue
                exercise(root, held)
                print("local end-to-end checks passed")
                return
    raise SystemExit("a writable Linux filesystem with F_SETLEASE support is required")


if __name__ == "__main__":
    main()
