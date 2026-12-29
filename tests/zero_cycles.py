"""Stress the local SQLite service across repeated full worker lifetimes on Linux."""
import argparse
from collections import Counter
import contextlib
import http.client
import os
from pathlib import Path
import shutil
import tempfile
import time
from urllib.parse import urlsplit

from local_cluster import BIN, wait, worker_processes
from service_e2e import cli, run


def listeners():
    # Compare listening socket inodes. Another test may reuse a released port.
    with open("/proc/net/tcp") as table:
        return {"socket:[" + row[9] + "]" for row in map(str.split, table) if row[3] == "0A"}


def descriptors(pids):
    targets = Counter()
    for pid in pids:
        for fd in Path(f"/proc/{pid}/fd").iterdir():
            with contextlib.suppress(FileNotFoundError):
                targets[os.readlink(fd)] += 1
    return targets


def worker_listeners(pid):
    # The controller may replace a worker whose engine failed during startup.
    ctl, engine = worker_processes(pid, "python3")
    if not (ctl and engine):
        return set()
    assert len(ctl) == len(engine) == 1, (ctl, engine)
    try:
        return descriptors(ctl | engine).keys() & listeners()
    except FileNotFoundError:
        return set()


def cycle(url, pid, number):
    with contextlib.closing(http.client.HTTPConnection(urlsplit(url).netloc, timeout=15)) as client:
        # Hold the body until both listeners exist, even with a short idle timer.
        body = f"[{number}, 7]".encode()
        client.putrequest("POST", "/query")
        client.putheader("Content-Length", str(len(body)))
        client.endheaders()
        active = wait("worker listeners", lambda: worker_listeners(pid), lambda s: len(s) == 2)
        client.send(body)
        response = client.getresponse()
        assert response.status == 200 and response.read() == f"{number + 7}\n".encode()
    cli("wait", "--zero", "--timeout", "5s")
    assert not any(worker_processes(pid, "python3")), f"cycle {number}: workers survived zero"
    assert active.isdisjoint(listeners()), f"cycle {number}: worker listener retained"


def exercise(cycles):
    examples = BIN.parent / "examples"
    shutil.copy(examples / "query.py", ".")
    config = (examples / "compute.yaml").read_text().replace(":8080", ":0")
    config = config.replace("idleTimeout: 5s", "idleTimeout: 50ms\n  interval: 20ms")
    with run("listen: 127.0.0.1:0\n" + config) as (url, pid):
        baseline = descriptors({pid})
        public = baseline.keys() & listeners()
        assert len(public) == 2, public  # Management and application.
        started = time.monotonic()
        for i in range(1, cycles + 1):
            cycle(url, pid, i)
            # The CLI's initial keep-alive can expire. Check for new targets even
            # if losing a pre-existing FD would mask a leak in the total count.
            wait(f"cycle {i}: unexpected FDs at zero", lambda: descriptors({pid}) - baseline,
                 lambda extra: not extra, timeout=2)
            assert descriptors({pid}).keys() & listeners() == public, f"cycle {i}: controller listener changed"
        print(f"{cycles} cycles in {time.monotonic()-started:.2f}s, no new FDs at zero")
    assert public.isdisjoint(listeners()), "controller listener retained after shutdown"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cycles", type=int, default=10)
    args = parser.parse_args()
    if args.cycles < 1:
        parser.error("--cycles must be positive")
    with tempfile.TemporaryDirectory() as directory:
        os.chdir(directory)
        exercise(args.cycles)
