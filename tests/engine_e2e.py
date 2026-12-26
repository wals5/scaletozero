#!/usr/bin/env python3
"""Exercise an independent engine and its custom readiness and drain hooks."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys
import tempfile
from threading import Event, Thread

from local_cluster import check_exited, controller, wait


def reached(path):
    wait(path.name, path.exists, bool)


class Engine(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, status, body=None):
        if "Authorization" in self.headers or "X-Worker-ID" in self.headers:
            (self.server.root / "leak").touch()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def do_GET(self):
        if self.path != "/engine/warm":
            return self.reply(404)
        if not (self.server.root / "ready").exists():
            self.server.probes += 1
            if self.server.probes >= 2:
                (self.server.root / "warming").touch()
            return self.reply(503)
        self.reply(200)

    def do_POST(self):
        task = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/engine/fence":
            return self.drain()
        if self.path != "/engine/reverse":
            return self.reply(404)
        root = self.server.root
        data = (root / task["input"]).read_bytes()[::-1]
        output = root / task["output"]
        output.parent.mkdir(parents=True)
        result = {"output": task["output"], "bytes": len(data)}
        # The first attempt has private work the dispatcher cannot count.
        if not (root / "first").exists():
            (root / "first").write_text(task["output"])
            self.server.busy.set()

            def complete():
                reached(root / "finish")
                output.write_bytes(data)
                self.server.busy.clear()

            if self.server.mode == "accepted":
                Thread(target=complete, daemon=True).start()
                return self.reply(202, result)
            complete()  # The supervisor's work timeout expires before this returns.
            return

        output.write_bytes(data)
        self.reply(200, result)

    def drain(self):
        root = self.server.root
        if self.server.busy.is_set():
            (root / "busy").touch()
            return self.reply(200, {"active": 1, "fenced": True})
        if not (root / "fence").exists():
            (root / "unfenced").touch()
            return self.reply(200, {"active": 0, "fenced": False})
        self.server.acks += 1
        (root / f"ack-{os.getpid()}-{self.server.acks}").touch()
        self.reply(200, {"active": 0, "fenced": True})


def serve(root, mode):
    if "STZ_WORKER_TOKEN" in os.environ or "STZ_API_TOKEN" in os.environ:
        (root / "leak").touch()
    host, port = os.environ["STZ_ENGINE_ADDR"].rsplit(":", 1)
    with ThreadingHTTPServer((host, int(port)), Engine) as server:
        server.root, server.mode = root, mode
        server.probes = server.acks = 0
        server.busy = Event()
        server.serve_forever()


def exercise(root, mode):
    (root / "inputs").mkdir()
    (root / "inputs/data").write_bytes(b"stream")
    flags = ("--ready-path=/engine/warm", "--work-path=/engine/reverse",
             "--drain-path=/engine/fence", "--work-timeout=1s")
    env = {"STZ_API_TOKEN": "test-api", "STZ_WORKER_TOKEN": "test-worker"}
    command = [sys.executable, Path(__file__).resolve(), "serve", root, mode]
    with controller(root, command=command, flags=flags, environment=env,
                    max_workers=1, idle="400ms") as client:
        try:
            client.request("/v1/pool", expected=(401,), auth=False)
            client.submit("first", "inputs/data")
            reached(root / "warming")
            old = client.pool(1, 0, queued=1, target=1)
            pending = client.job("first")
            assert pending["state"] == "queued" and pending["attempts"] == 0, pending
            (root / "ready").touch()

            # Once completion is unknown, neither active work nor an unfenced
            # idle reply is sufficient to release the only worker reservation.
            reached(root / "busy")
            client.submit("next", "inputs/data")
            assert client.pool(1, 0, queued=2, target=1, draining=1) == old
            retry = client.job("first")
            assert retry["attempts"] == 1 and not retry.get("result"), retry
            (root / "finish").touch()
            reached(root / "unfenced")
            assert client.pool(1, 0, queued=2, target=1, draining=1) == old
            assert client.job("next")["attempts"] == 0
        finally:
            (root / "finish").touch()
            (root / "fence").touch()

        first = client.finished("first", attempts=2)
        following = client.finished("next")
        check_exited(old)
        # Both drain and terminate must request a positive acknowledgement.
        assert any((root / f"ack-{pid}-2").exists() for pid in old)
        stale = (root / "first").read_text()
        assert first["result"]["output"] != stale and (root / stale).read_bytes() == b"maerts"
        for job in (first, following):
            key = f"results/{job['id']}/{job['attempt']}/data"
            assert job["result"] == {"output": key, "bytes": 6}, job
            assert (root / key).read_bytes() == b"maerts"
        client.pool(0, 0)
        assert not (root / "leak").exists(), "controller credentials reached the engine"


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("run without Python -O so all assertions execute")
    if sys.argv[1:2] == ["serve"]:
        serve(Path(sys.argv[2]), sys.argv[3])
    else:
        for scenario in ("accepted", "timeout"):
            with tempfile.TemporaryDirectory() as directory:
                exercise(Path(directory), scenario)
            print(f"custom engine {scenario} passed")
