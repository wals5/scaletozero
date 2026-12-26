"""Offline Docker -> dynamic Python -> TCG -> S3 -> zero -> snapshot restore."""
import contextlib
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import uuid
from urllib.request import Request, urlopen

from local_cluster import wait


ROOT = Path(__file__).resolve().parents[1]


@contextlib.contextmanager
def python_image(tmp):
    # A real dynamically linked interpreter, with no need for Docker Hub.
    root = tmp / "docker" / "rootfs"
    python = Path("/usr/bin/python3").resolve(strict=True)
    stdlib = subprocess.check_output(
        [python, "-I", "-c", "import sysconfig;print(sysconfig.get_path('stdlib'))"], text=True
    ).strip()

    def copy(path):
        dest = root / path.relative_to("/")
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, dest)
        dest.chmod(0o755)

    copy(python)
    if python.name != "python3":
        (root / "usr/bin/python3").symlink_to(python.name)
    # Use the same application as the quick start, including SQLite.
    # Include the shared libraries of Python's dynamic extension modules.
    deps = subprocess.check_output([python, "-I", "-S", "-c",
        "import http.server,sqlite3,json,sys;print(*{m.__file__ for m in sys.modules.values() if getattr(m,'__file__',None)})"
    ], text=True).split()
    modules = [name for name in deps if name.endswith(".so")]
    for module in deps:
        copy(Path(module))
    for line in subprocess.check_output(["ldd", python, *modules], text=True).splitlines():
        if line.endswith(":") or not line.strip():
            continue
        lib = line.split("=>")[-1].strip().split()[0]
        if lib.startswith("/"):
            copy(Path(lib))
    # -S skips site packages. These modules suffice to decode UTF-8 and use
    # the standard input/output streams across distro Python versions.
    for folder in (Path(stdlib), Path(stdlib) / "encodings"):
        for path in folder.glob("*.py"):
            copy(path)
    (root / Path(stdlib).relative_to("/") / "lib-dynload").mkdir(exist_ok=True)
    app = root / "app"
    app.mkdir()
    shutil.copyfile(ROOT / "examples/query.py", app / "query.py")
    (app / "query.py").chmod(0o644)
    script = app / "uppercase.py"
    script.write_text("""import os
assert os.getcwd() == '/app'
assert os.environ['APP_FROM_IMAGE'] == 'yes'
assert os.environ['APP_OVERRIDE'] == 'runtime'
with open('/tmp/check', 'wb') as f:
    f.write(b'ok')
""" + (ROOT / "examples/uppercase.py").read_text())
    script.chmod(0o644)
    for path in root.rglob("*"):
        if path.is_dir():
            path.chmod(0o755)
    (root.parent / "Dockerfile").write_text("""FROM scratch
COPY rootfs /
ENV APP_FROM_IMAGE=yes APP_OVERRIDE=image PATH=/usr/bin
WORKDIR /app
ENTRYPOINT ["/never-executed"]
CMD ["ignored"]
""")
    ref = "stz-oci-test:" + uuid.uuid4().hex
    subprocess.run(["docker", "build", "-q", "--network=none", "-t", ref, root.parent], check=True)
    try:
        yield ref
    finally:
        subprocess.run(["docker", "image", "rm", ref], check=True, stdout=subprocess.DEVNULL)


def chunks(stream):
    # The S3 client signs individual HTTP payload chunks.
    while True:
        n = int(stream.readline().split(b";", 1)[0], 16)
        data = stream.read(n)
        assert len(data) == n and stream.read(2) == b"\r\n"
        if not n:
            return
        yield data


class Storage(BaseHTTPRequestHandler):
    """Accept just the GET and conditional PUT used by the command adapter."""

    def do_GET(self):
        data = self.server.inputs.get(self.path)
        if data is None:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("ETag", '"fixture"')
        self.send_header("Last-Modified", self.date_time_string())
        self.end_headers()
        self.wfile.write(data)

    def do_PUT(self):
        if self.headers.get("If-None-Match") != "*" or self.path in self.server.outputs:
            self.send_error(412)
            return
        data = self.rfile.read(int(self.headers["Content-Length"]))
        length = self.headers.get("X-Amz-Decoded-Content-Length")
        if length is not None:
            data = b"".join(chunks(io.BytesIO(data)))
            assert len(data) == int(length)
        self.server.outputs[self.path] = data
        self.send_response(200)
        self.send_header("ETag", '"fixture"')
        self.send_header("Content-Length", "0")
        self.end_headers()


def build(tmp, ref):
    archive = tmp / "bin/vm/uppercase-1.cpio.gz"
    archive.parent.mkdir(parents=True)
    args = [ROOT / "bin/stz", "image", "build", "--image", ref, "--output", archive]
    subprocess.run(args, cwd=ROOT, check=True)
    again = subprocess.run(args, cwd=ROOT, capture_output=True)
    assert again.returncode != 0 and b"already exists" in again.stderr, again.stderr
    meta = json.loads(Path(str(archive) + ".json").read_text())
    image_id = subprocess.check_output(["docker", "image", "inspect", "-f", "{{.Id}}", ref], text=True).strip()
    assert meta["source"] == ref and meta["image_id"] == image_id, meta
    assert meta["workdir"] == "/app" and meta["platform"] == "linux/amd64", meta
    assert meta["initrd_sha256"] == hashlib.sha256(archive.read_bytes()).hexdigest(), meta


def run(tmp, store):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("STZ_", "AWS_"))}
    env.update(STZ_S3_ENDPOINT=f"http://10.0.2.2:{store.server_port}", STZ_S3_BUCKET="stz-oci",
               AWS_ACCESS_KEY_ID="fixture", AWS_SECRET_ACCESS_KEY="fixture-secret", APP_OVERRIDE="runtime")
    # Keep the same working directory layout and relative image path as the guide.
    config = tmp / "examples/vm.yaml"
    config.parent.mkdir()
    yaml = (ROOT / "examples/vm.yaml").read_text()
    qemu = json.dumps(os.getenv("STZ_TEST_QEMU", "qemu-system-x86_64"))
    yaml = yaml.replace("accel: tcg", f"accel: tcg\n  qemu: {qemu}")
    yaml = yaml.replace("command: [python3,", "env: [APP_OVERRIDE]\n  command: [python3, -S,")
    config.write_text("listen: 127.0.0.1:0\n" + yaml.replace("idleTimeout: 15s", "idleTimeout: 2s"))

    def cli(*args):
        return subprocess.check_output([ROOT / "bin/stz", *args], cwd=tmp, env=env, text=True, timeout=135)

    def workers():
        with urlopen(origin + "/v1/vms", timeout=5) as response:
            return json.load(response)

    cli("doctor", "-f", "examples/vm.yaml")
    assert not (config.parent / "vm.db").exists()
    try:
        cli("up", "-f", "examples/vm.yaml")
        origin = json.loads((tmp / ".stz/run.json").read_text())["URL"]
        seen = set()
        for startup in ("template", "snapshot"):
            key = "inputs/" + startup
            raw = b"Hello " + startup.encode() + b"z\x00\xff\n" * 18000
            store.inputs["/stz-oci/" + key] = raw
            job = json.loads(cli("submit", key, "--id", startup, "--wait", "--timeout", "120s", "--json"))
            assert job["state"] == "succeeded" and job["attempts"] == 1, job
            assert store.outputs["/stz-oci/" + job["result"]["output"]] == raw.upper()
            vm, = workers()
            assert vm["startup"] == startup and vm["snapshot_bytes"] > 0 and vm["uid"] not in seen, vm
            seen.add(vm["uid"])
            wait("VM release", workers, lambda vms: not vms, timeout=30)
            status = wait("zero workers", lambda: json.loads(cli("status", "--json")), lambda p: p["workers"] == 0)
            assert status["runtime"] == "vm" and status["adapter"] == "command", status
            template = status["template"]
            assert template == {"state": "ready", "bytes": vm["snapshot_bytes"]}, template
            print(f"{startup}: Python transformed {len(raw)} bytes, reached zero workers")
    except BaseException:
        print(cli("logs"))
        raise
    finally:
        cli("down")


def service(tmp, ref):
    """Let the controller build the image, then wake twice on a stable URL."""
    cfg = tmp / "service.yaml"
    sample = (ROOT / "examples/service-vm.yaml").read_text()
    qemu = json.dumps(os.getenv("STZ_TEST_QEMU", "qemu-system-x86_64"))
    sample = sample.replace("accel: tcg", f"accel: tcg, qemu: {qemu}")
    sample = sample.replace("stz-query:dev", ref).replace("[python3,", "[python3, -S,")
    sample = sample.replace(":8080", ":0").replace("idleTimeout: 15s", "idleTimeout: 2s")
    cfg.write_text("listen: 127.0.0.1:0\n" + sample)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("STZ_", "AWS_"))}

    def cli(*args):
        return subprocess.check_output([ROOT / "bin/stz", *args], cwd=tmp, env=env, text=True, timeout=180)

    try:
        cli("up", "-f", "service.yaml")
        endpoint = json.loads(cli("status", "--json"))["endpoint"]
        api = json.loads((tmp / ".stz/run.json").read_text())["URL"]
        previous = None
        for expected, body, total in (("template", None, b"42\n"), ("snapshot", b"[3,5]", b"8\n")):
            req = Request(endpoint + "/query", data=body)
            with urlopen(req, timeout=120) as resp:
                assert resp.read() == total
            with urlopen(api + "/v1/vms", timeout=5) as resp:
                vm, = json.load(resp)
            assert vm["startup"] == expected and vm["uid"] != previous, vm
            previous = vm["uid"]
            cli("wait", "--zero", "--timeout", "30s")
            assert json.loads(cli("status", "--json"))["endpoint"] == endpoint
            print("service", expected, req.get_method(), "/query returned", int(total), "and scaled to zero")
    except BaseException:
        print(cli("logs"))
        raise
    finally:
        cli("down")


def main():
    with tempfile.TemporaryDirectory(prefix="stz-oci-") as path:
        tmp = Path(path)
        with python_image(tmp) as ref:
            build(tmp, ref)
            service(tmp, ref)
        # The guest must work even after the original Docker image is gone.
        with ThreadingHTTPServer(("127.0.0.1", 0), Storage) as store:
            store.inputs, store.outputs = {}, {}
            threading.Thread(target=store.serve_forever, daemon=True).start()
            try:
                run(tmp, store)
            finally:
                store.shutdown()


if __name__ == "__main__":
    main()
