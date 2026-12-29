"""Measure first results from zero or test a live move during SQL execution in QEMU."""
import argparse
import contextlib
from http.server import ThreadingHTTPServer
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import tempfile
import threading
import time
import uuid
from urllib.request import urlopen

from analytics_e2e import EXAMPLES, Storage, pool
from analytics_image import ENGINES, build
from local_cluster import BIN


@contextlib.contextmanager
def guest_image(engine, image_dir, *, migration=False):
    if image_dir:
        yield image_dir / f"{engine}.cpio.gz"
        return
    with tempfile.TemporaryDirectory() as directory:
        image = Path(directory) / f"{engine}.cpio.gz"
        tag = "stz-analytics-test:" + uuid.uuid4().hex
        build(engine, tag, migration=migration)
        try:
            subprocess.run([BIN / "stz", "image", "build", "--image", tag, "--output", image], check=True)
        finally:
            subprocess.run(["docker", "image", "rm", tag], check=True, stdout=subprocess.DEVNULL)
        yield image


def test_migration(engine, *, image=None, hosts=None):
    env = dict(os.environ, STZ_SQL_ENGINE=engine,
               STZ_SQL_HOSTS=str(hosts.resolve(strict=True)) if hosts else "",
               STZ_SQL_INITRD=str(image.resolve(strict=True)) if image else "",
               STZ_SQL_MEMORY_MIB="4096" if engine == "spark" else "1024")
    subprocess.run([env.get("GO", "go"), "test", "-race", "-count=1", "-timeout=30m", "-v",
                    "-tags=vmtest,sqltest", "-run", "^TestSQLLiveMigration$", "./cmd/scaletozero"],
                   cwd=BIN.parent, env=env, check=True)


def phases_ms(vm, start, read, end):
    # External events share one monotonic client clock. The controller
    # reports durations, never timestamps from the guest's restored clock.
    timing = vm["timing"]
    assert start < read < end
    assert 0 < timing["first_dispatch_us"] <= (read - start) // 1000
    assert ("restore" in timing) == (vm["startup"] == "snapshot"), timing
    assert ("capture_us" in timing) == (vm["startup"] == "template"), timing
    if vm["startup"] != "cold":
        assert 0 < timing["prepared_us"] <= timing["first_dispatch_us"], timing
    phases = {k.removesuffix("_us"): v / 1000 for k, v in timing.items() if k.endswith("_us")}
    if "restore" in timing:
        restore = timing["restore"]
        assert restore["total_us"] == sum(restore[k] for k in ("incoming_us", "load_us", "resume_us"))
        phases.update({"restore_" + k.removesuffix("_us"): v / 1000 for k, v in restore.items()})
    phases["to_get"] = (read - start) / 1e6
    phases["get_to_result"] = (end - read) / 1e6
    return phases


def run(engine, mode, trials, store, tmp, image):
    guest_env = {
        "SALES_URI": "s3://warehouse/inputs/sales.csv",
        "AWS_ENDPOINT_URL_S3": f"http://10.0.2.2:{store.server_port}",
        "AWS_DEFAULT_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": "fixture",
        "AWS_SECRET_ACCESS_KEY": "fixture",
    }
    env = {k: v for k, v in os.environ.items() if not k.startswith(("STZ_", "AWS_"))}
    env.update(guest_env)
    yaml = (EXAMPLES / f"{engine}-vm.yaml").read_text()
    yaml = yaml.replace(f"../../bin/vm/{engine}.cpio.gz", json.dumps(str(image.resolve(strict=True))))
    accel = os.environ.get("STZ_TEST_ACCEL", "tcg")
    qemu = json.dumps(os.environ.get("STZ_TEST_QEMU", "qemu-system-x86_64"))
    yaml = yaml.replace("accel: tcg", f"accel: {accel}\n  qemu: {qemu}")
    yaml = yaml.replace("  command:", f"  env: {json.dumps(list(guest_env))}\n  command:")
    yaml = yaml.replace("mode: snapshot", "mode: " + mode).replace(":8080", ":0")
    (tmp / "pool.yaml").write_text("listen: 127.0.0.1:0\n" + yaml)

    def inventory():
        with urlopen(api + "/v1/vms", timeout=10) as response:
            return json.load(response)

    store.reads = 0
    template, size = None, 0
    uids, initializations = set(), set()
    times, samples = [], []
    print(f"{engine} {mode} log={tmp}/.stz/controller.log", flush=True)
    with pool(tmp, env) as (cli, status, state):
        api = state["URL"]
        endpoint = status()["endpoint"]
        cli("wait", "--zero", "--timeout", "30s")
        for trial in range(0 if mode == "snapshot" else 1, trials + 1):
            expected = "template" if trial == 0 else mode
            assert not inventory() and status()["workers"] == 0
            value = 10 + trial
            store.sales = f"region,units\neast,{value}\nwest,8\neast,2\n".encode()
            reads = store.reads
            start = time.monotonic_ns()
            with urlopen(endpoint + "/query", timeout=1920) as response:
                body = response.read()
                end = time.monotonic_ns()
                elapsed = (end - start) / 1e9
                marker = response.headers["X-Engine-Init"]
            vm, = inventory()
            assert vm["startup"] == expected, vm  # a cold fallback must fail this test
            assert vm["uid"] not in uids and marker, vm
            uids.add(vm["uid"])
            report = json.loads(body)
            assert report == {"engine": engine, "units": {"east": value + 2, "west": 8}}, report
            assert store.reads == reads + 1, "expected a single new object read"
            phases = phases_ms(vm, start, store.read_at, end)
            print(f"{engine} {expected} phases_ms={json.dumps(phases)}", flush=True)
            if mode == "cold":
                assert marker not in initializations and not vm.get("snapshot_bytes")
                initializations.add(marker)
            elif expected == "template":
                template, size = marker, vm["snapshot_bytes"]
                assert size > 0
            else:
                assert marker == template and vm["snapshot_bytes"] == size, "engine restarted"
            print(f"{engine} {expected} trial={trial} seconds={elapsed:.3f} bytes={size} "
                  f"init={marker} uid={vm['uid']} result={report['units']}", flush=True)
            if trial:
                times.append(elapsed)
                samples.append(phases)
            cli("wait", "--zero", "--timeout", "60s")
            view = status()
            assert not inventory() and view["endpoint"] == endpoint and view["workers"] == 0
            assert not view.get("last_launch_error"), view
            if mode == "snapshot":
                assert view["template"] == {"state": "ready", "bytes": size}, view
        log = (tmp / ".stz/controller.log").read_text(errors="replace")
        ready = [line.split()[-1] for line in log.splitlines() if line.startswith(f"Ready {engine} ")]
        expected = initializations if mode == "cold" else {template}
        assert len(ready) == len(expected) and set(ready) == expected, ready
        assert store.reads == trials + int(mode == "snapshot")
        medians = {k: round(median(s[k] for s in samples), 3) for k in samples[0]}
        print(f"{engine} {mode} median_phases_ms={json.dumps(medians)}", flush=True)
        print(f"{engine} {mode} n={trials} median_seconds={median(times):.3f}", flush=True)
    return median(times)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", choices=ENGINES)
    parser.add_argument("--migration", action="store_true", help="run live SQL migration tests")
    parser.add_argument("--trials", type=int, help="first-result samples per mode (default 2)")
    parser.add_argument("--mode", choices=("cold", "snapshot"))
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--hosts", type=Path, help="migration registry for nodes with the selected guest")
    source.add_argument("--image-dir", type=Path, help="reuse prebuilt ENGINE.cpio.gz files")
    args = parser.parse_args()
    if args.hosts and not (args.migration and args.engine):
        parser.error("--hosts requires --migration and a single --engine")
    if args.migration:
        if args.mode or args.trials is not None:
            parser.error("--mode and --trials apply only to first-result timings")
        if args.hosts:
            test_migration(args.engine, hosts=args.hosts)
            raise SystemExit(0)
        for engine in ([args.engine] if args.engine else ENGINES):
            with guest_image(engine, args.image_dir, migration=True) as image:
                test_migration(engine, image=image)
        raise SystemExit(0)
    if args.engine == "sqlite":
        parser.error("sqlite requires --migration")
    if args.trials is None:
        args.trials = 2
    if args.trials < 1:
        parser.error("trials must be positive")
    with ThreadingHTTPServer(("127.0.0.1", 0), Storage) as store:
        threading.Thread(target=store.serve_forever, daemon=True).start()
        try:
            for engine in ([args.engine] if args.engine else ["duckdb", "spark"]):
                with guest_image(engine, args.image_dir) as image:
                    medians = {}
                    for mode in ([args.mode] if args.mode else ["cold", "snapshot"]):
                        with tempfile.TemporaryDirectory() as directory:
                            medians[mode] = run(engine, mode, args.trials, store, Path(directory), image)
                    if not args.mode:
                        print(f"{engine} cold/snapshot median ratio={medians['cold']/medians['snapshot']:.2f}x")
        finally:
            store.shutdown()
