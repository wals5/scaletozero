"""Exercise the two containers of the Kubernetes wrapper layout in Docker."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
from urllib.request import Request, urlopen

from local_cluster import wait
from oci_vm import python_image


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=45).strip()


def test_wrapper(tmp, app, wrapper):
    # Model the writable emptyDir and a separate memory-backed scratch volume.
    shared = tmp / "wrapper"
    shared.mkdir()
    shared.chmod(0o777)
    docker("run", "--rm", "--read-only", "-v", f"{shared}:/stz", "--entrypoint", "/compute_ctl",
           wrapper, "--install-dir=/stz")
    assert (shared / "compute_ctl").is_file()
    worker = docker("run", "-d", "--read-only", "--user", "65532:65532", "-v", f"{shared}:/stz:ro",
                    "--tmpfs", "/tmp:mode=1777", "-p", "127.0.0.1::9090", "-e", "STZ_WORKER_TOKEN=fixture",
                    "-e", "APP_OVERRIDE=runtime", "--entrypoint", "/stz/compute_ctl", app, "--id=one",
                    "--listen=:9090", "--adapter=command", "--command-root=/tmp", "--", "python3",
                    "-S", "uppercase.py")
    try:
        url = "http://" + docker("port", worker, "9090/tcp")
        headers = {"Authorization": "Bearer fixture", "X-Worker-ID": "one", "Content-Type": "application/json"}

        def request(path, body=None):
            req = Request(url + path, json.dumps(body).encode() if body is not None else None, headers)
            with urlopen(req, timeout=5) as response:
                return response.read()

        def ready():
            try:
                return json.loads(request("/status"))["phase"]
            except OSError:
                return None

        wait("worker readiness", ready, lambda phase: phase == "Ready")
        docker("exec", worker, "python3", "-S", "-c",
               "import os; os.mkdir('/tmp/inputs'); open('/tmp/inputs/file','wb').write(b'hello')")
        attempt = "a" * 24
        key = f"results/job/{attempt}/data"
        result = json.loads(request("/work", {"id": "job", "input": "inputs/file", "attempt": attempt, "output": key}))
        assert result == {"output": key, "bytes": 5}, result
        assert docker("exec", worker, "python3", "-S", "-c", f"print(open('/tmp/{key}').read())") == "HELLO"
        request("/drain", {})
        request("/terminate", {})
        assert docker("wait", worker) == "0"
        print("Container wrapper installed into a shared volume and executed an unmodified Python image")
    except BaseException:
        subprocess.run(["docker", "logs", worker], check=False)
        raise
    finally:
        docker("rm", "--force", worker)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as path:
        tmp = Path(path)
        with python_image(tmp) as app:
            test_wrapper(tmp, app, os.environ.get("IMAGE", "scaletozero:dev"))
