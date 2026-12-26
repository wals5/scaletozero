#!/usr/bin/env python3
"""Run real local workers against an isolated S3 HTTP fixture on Linux."""
from collections import Counter, defaultdict
from contextlib import contextmanager
import ctypes
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import re
import signal
import sys
import tempfile
from threading import Event, Lock, Thread

from local_cluster import check_exited, controller, worker_processes


def source(job_id):
    return f"object for {job_id}\n".encode()


def output(job):
    return f"results/{job['id']}/{job['attempt']}/data"


class Barrier:
    """Object is visible in storage, but the worker has no PUT response yet."""

    def __init__(self, job_id, attempt):
        self.job_id = job_id
        self.attempt = attempt
        self.written = Event()
        self.release = Event()

    def wait(self):
        if not self.written.wait(12):
            raise TimeoutError(f"waiting for {self.job_id} to write attempt {self.attempt}")


class S3Request(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 10

    def log_message(self, *_):
        pass

    def reply(self, status, data=b""):
        self.send_response(status)
        self.send_header("ETag", '"test"')
        self.send_header("Last-Modified", self.date_time_string())
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        match = re.fullmatch(r"/fixture/inputs/([\w-]+)", self.path)
        assert match, self.path
        self.reply(200, source(match[1]))

    def do_PUT(self):
        match = re.fullmatch(r"/fixture/(results/([\w-]+)/[a-f0-9]{24}/data)", self.path)
        assert match and self.headers.get("If-None-Match") == "*", self.path
        key, job_id = match.groups()
        length = int(self.headers["Content-Length"])
        payload = self.rfile.read(length)
        assert len(payload) == length, f"short PUT to {key}: {len(payload)} of {length} bytes"
        if "X-Amz-Decoded-Content-Length" in self.headers:
            # These tiny fixtures fit in a single AWS-signed chunk.
            header, data = payload.split(b"\r\n", 1)
            size = int(header.split(b";", 1)[0], 16)
            assert size == int(self.headers["X-Amz-Decoded-Content-Length"])
            payload = data[:size]
        assert payload == source(job_id).upper(), payload
        status, barrier = self.server.put(job_id, key, payload)
        if barrier:
            barrier.written.set()
            if not barrier.release.wait(18):
                raise TimeoutError(f"PUT acknowledgement blocked for {key}")
        errors = {503: b"ServiceUnavailable", 412: b"PreconditionFailed"}
        body = b"<Error><Code>" + errors[status] + b"</Code></Error>" if status in errors else b""
        self.reply(status, body)


class Bucket(ThreadingHTTPServer):
    daemon_threads = False

    def __init__(self, root):
        super().__init__(("127.0.0.1", 0), S3Request)
        self.root = root
        self.lock = Lock()
        self.uploads = defaultdict(list)
        self.objects = {}
        self.barriers = {}
        self.faults = {}
        self.errors = []

    def hold(self, job_id, attempt=1):
        barrier = Barrier(job_id, attempt)
        self.barriers[job_id, attempt] = barrier
        return barrier

    def put(self, job_id, key, data):
        with self.lock:
            keys = self.uploads[job_id]
            keys.append(key)
            attempt = job_id, len(keys)
            failure = self.faults.get(attempt)
            if failure == 412:
                self.objects[key] = b"existing object"
            if key in self.objects:
                return 412, None
            if failure:
                return failure, None
            self.objects[key] = data
            return 200, self.barriers.get(attempt)

    def verify(self, client, job_id, attempts=1):
        job = client.finished(job_id, attempts=attempts)
        key = output(job)
        expected = source(job_id).upper()
        assert job["result"] == {"output": key, "bytes": len(expected)}, job
        assert self.objects[key] == expected, key
        keys = self.uploads[job_id]
        assert len(keys) == len(set(keys)) == attempts and keys[-1] == key, keys
        return job

    def handle_error(self, request, client_address):
        self.errors.append(sys.exc_info()[1])
        super().handle_error(request, client_address)

    @contextmanager
    def start(self, **options):
        storage = {
            "STZ_S3_ENDPOINT": f"http://127.0.0.1:{self.server_port}",
            "STZ_S3_BUCKET": "fixture",
            "AWS_ACCESS_KEY_ID": "fixture-id",
            "AWS_SECRET_ACCESS_KEY": "fixture-key",
        }
        with controller(self.root, storage=storage, idle="400ms", **options) as client:
            try:
                yield client
            finally:
                for barrier in self.barriers.values():
                    barrier.release.set()


def crash_recovery(store):
    first = store.hold("active")
    second = store.hold("active", 2)
    queued = store.hold("queued")
    with store.start(max_workers=1) as old:
        old.submit("active", "inputs/active")
        first.wait()
        stale = old.job("active")
        assert stale["state"] == "running" and not stale.get("result"), stale
        assert store.objects[output(stale)] == source("active").upper()
        old.submit("queued", "inputs/queued")
        previous = old.pool(1, 1, queued=1)
        old.crash()

        # The old supervisor is draining. Its PUT is still awaiting an ACK.
        with store.start(max_workers=1) as new:
            queued.wait()
            pending = new.job("active")
            assert pending["state"] == "queued" and pending["attempts"] == 1, pending
            assert not pending.get("result") and not pending.get("attempt"), pending
            new.submit("active", "inputs/active", (200,))
            new.submit("active", "inputs/other", (409,))
            queued.release.set()
            store.verify(new, "queued")
            second.wait()
            current = new.job("active")
            assert current["state"] == "running" and current["worker"] != stale["worker"], current
            assert current["attempt"] != stale["attempt"] and not current.get("result"), current
            assert new.pool(1, 1).isdisjoint(previous)
            supervisors, engines = worker_processes(old.proc.pid)
            assert supervisors | engines == previous
            first.release.set()
            check_exited(previous)
            assert new.job("active") == current
            second.release.set()
            committed = store.verify(new, "active", attempts=2)
            assert committed["result"]["output"] == output(current)
            assert output(stale) in store.objects
            new.pool(0, 0)

    with store.start() as reopened:
        reopened.submit("active", "inputs/active", (200,))
        assert reopened.job("active") == committed
        reopened.pool(0, 0)


def storage_errors(store):
    store.faults["transient", 1] = 503
    store.faults["collision", 1] = 412
    for n in range(1, 4):
        store.faults["exhausted", n] = 503
    with store.start() as client:
        for name in ("transient", "collision", "exhausted"):
            client.submit(name, f"inputs/{name}")
        store.verify(client, "transient", attempts=2)
        assert store.uploads["transient"][0] not in store.objects
        store.verify(client, "collision", attempts=2)
        assert store.objects[store.uploads["collision"][0]] == b"existing object"
        failure = client.finished("exhausted", "failed", attempts=3)
        keys = store.uploads["exhausted"]
        assert len(keys) == len(set(keys)) == 3 and set(keys).isdisjoint(store.objects), keys
        assert failure["error"] and not failure.get("result"), failure
        client.pool(0, 0)
    with store.start() as reopened:
        reopened.submit("exhausted", "inputs/exhausted", (200,))
        assert reopened.job("exhausted") == failure
        reopened.pool(0, 0)


def burst(store):
    jobs = [f"item{i}" for i in range(9)]
    barriers = [store.hold(name) for name in jobs]
    with store.start(max_workers=2, slots=2) as client:
        for name in jobs:
            client.submit(name, f"inputs/{name}")
        for barrier in barriers[:4]:
            barrier.wait()
        original = client.pool(2, 4, queued=5, target=2)
        workers = Counter(client.job(name)["worker"] for name in jobs[:4])
        assert sorted(workers.values()) == [2, 2], workers

        # Dispatch within the first wave can race. Free exactly one slot at
        # a time after saturation so each FIFO decision is observable.
        for i in range(4, len(jobs)):
            pending = [client.job(name) for name in jobs[i:]]
            assert all(j["state"] == "queued" and j["attempts"] == 0 for j in pending), pending
            barriers[i - 4].release.set()
            done = store.verify(client, jobs[i - 4])
            barriers[i].wait()
            assert client.job(jobs[i])["worker"] == done["worker"]
            assert client.pool(2, 4, queued=len(jobs) - i - 1, target=2) == original
        for barrier in barriers[-4:]:
            barrier.release.set()
        for name in jobs[-4:]:
            store.verify(client, name)
        client.pool(0, 0)


def drain_arrival(store):
    active = store.hold("drain")
    replacement = store.hold("arrival")
    with store.start(max_workers=1, slots=2) as client:
        client.submit("drain", "inputs/drain")
        active.wait()
        old = client.pool(1, 1)
        supervisors, _ = worker_processes(client.proc.pid)
        assert len(supervisors) == 1 and supervisors <= old
        os.kill(supervisors.pop(), signal.SIGTERM)
        client.pool(1, 1, draining=1)
        client.submit("arrival", "inputs/arrival")
        assert client.pool(1, 1, queued=1, draining=1) == old
        assert client.job("arrival")["attempts"] == 0
        active.release.set()
        done = store.verify(client, "drain")
        replacement.wait()
        check_exited(old)
        assert client.pool(1, 1, draining=0).isdisjoint(old)
        assert client.job("arrival")["worker"] != done["worker"]
        replacement.release.set()
        store.verify(client, "arrival")
        client.pool(0, 0)


def main():
    if not __debug__:
        raise SystemExit("run without Python -O so all assertions execute")
    # Become the Linux child subreaper before deliberately orphaning a
    # supervisor. This also works when container PID 1 never reaps zombies.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(36, 1, 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER
        raise OSError(ctypes.get_errno(), "cannot adopt orphaned supervisors")
    for scenario in (crash_recovery, storage_errors, burst, drain_arrival):
        with tempfile.TemporaryDirectory() as root, Bucket(Path(root)) as store:
            thread = Thread(target=store.serve_forever, args=(0.05,))
            thread.start()
            try:
                scenario(store)
            finally:
                store.shutdown()
                thread.join()
            assert not store.errors, store.errors
        print(f"{scenario.__name__} passed")


if __name__ == "__main__":
    main()
