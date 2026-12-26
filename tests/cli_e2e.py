"""Exercise the installed CLI from a clean directory, without imports from the controller."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin" / "stz"
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("STZ_", "AWS_"))}


def command(*args, fail=None, env=ENV):
    p = subprocess.run([BIN, *args], text=True, capture_output=True, timeout=45, env=env)
    if fail:
        assert p.returncode != 0 and fail in p.stderr, (args, p)
    else:
        assert p.returncode == 0, (args, p)
    return p.stdout


def api(*args, **kwargs):
    return json.loads(command(*args, "--json", **kwargs))


def eventually(fn):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if fn():
            return
        time.sleep(.05)
    raise AssertionError("timed out waiting for CLI state")


def exercise():
    assert command("demo").count("Scaled to zero") == 2
    assert not Path(".stz").exists()
    config = Path("project/pool.yaml")
    config.parent.mkdir()
    for item in ("inputs/hello.txt", "uppercase.py"):
        (config.parent / item).parent.mkdir(exist_ok=True)
        shutil.copy(ROOT / "examples" / item, config.parent / item)
    cfg = (ROOT / "examples/local.yaml").read_text().replace("maxWorkers: 2", "maxWorkers: 1").replace("5s", "500ms")
    script = config.parent / "uppercase.py"
    script.write_text("""import os, time
if os.environ['STZ_JOB_ID'] == 'held':
    open('entered','w').close()
    while not os.path.exists('release'):
        time.sleep(.01)
""" + script.read_text())
    for bad, message in (
        (cfg + "typo: true\n", "unknown field"),
        (cfg + "name: repeated\n", "duplicate field"),
        (cfg.replace("python3", "missing-binary"), "engine executable"),
        (cfg.replace("adapter: command", "adapter: command\n  image: invalid"), "requires --runtime=kubernetes"),
        (cfg.replace("type: local\nengine", "type: local\n  accel: tcg\nengine"), "requires --runtime=vm"),
    ):
        config.write_text(bad)
        command("doctor", "-f", config, fail=message)
    config.write_text(cfg)
    script.rename(config.parent / "temporary")
    command("doctor", "-f", config, fail="engine artifact")
    (config.parent / "temporary").rename(script)
    assert "adapter=command" in command("doctor", "-f", config)
    assert not (config.parent / "local.db").exists()
    try:
        command("up", "-f", config)
        command("up", "-f", config, fail="already running")
        status = api("status")
        assert status["name"] == "uppercase" and status["adapter"] == "command", status
        assert "revision" in command("status")
        command("submit", "s3://wrong/path", fail="relative key")
        key = "inputs/hello.txt"
        api("submit", key, "--id", "held")
        eventually(lambda: (config.parent / "entered").exists())
        command("cancel", "held", fail="only queued jobs")
        command("submit", key, "--id", "cancel-me", "--wait", "--timeout", "100ms", fail="not canceled")
        assert api("job", "cancel-me")["state"] == "queued"
        assert api("cancel", "cancel-me")["state"] == "canceled"
        assert api("cancel", "cancel-me")["state"] == "canceled"
        assert api("retry", "cancel-me", "--id", "again")["retry_of"] == "cancel-me"
        (config.parent / "release").touch()
        result = api("wait", "again")
        assert (config.parent / result["result"]["output"]).read_bytes() == b"HELLO COMPUTE\n"
        assert result["revision"] == status["revision"]
        assert api("submit", key, "--id", "again")["attempt"] == result["attempt"]
        page = api("jobs", "--limit", "1")
        assert page["next"] == "again" and len(api("jobs", "--after", page["next"])["jobs"]) == 2
        assert [e["state"] for e in api("logs", "again")] == ["succeeded", "running", "queued"]
        assert any(e["state"] == "canceled" for e in api("events"))
        command("submit", "inputs/missing", "--id", "bad", "--wait", fail="failed")
        assert "input not found" in api("job", "bad")["error"]
        (config.parent / "inputs" / "missing").write_text("now available")
        assert api("submit", "inputs/missing", "--id", "bad")["state"] == "failed"
        retried = api("retry", "bad", "--wait")
        assert retried["retry_of"] == "bad" and retried["state"] == "succeeded"
        eventually(lambda: api("status")["workers"] == 0)
        assert api("submit", key, "--wait")["worker"] != retried["worker"]
        assert "attempt failed" in command("logs")
        command("down")
        assert not Path(".stz/run.json").exists()
        config.write_text(cfg.replace("python3, uppercase.py", "python3, uppercase.py, changed"))
        command("doctor", "-f", config, fail="revision mismatch")
        command("up", "-f", config, fail="revision mismatch")
        config.write_text(cfg.replace("maxWorkers: 1", "maxWorkers: 3"))
        command("up", "-f", config)
        assert api("status")["max_workers"] == 3
        assert api("job","again")["attempt"] == result["attempt"]
    finally:
        (config.parent / "release").touch()
        command("down")
    with subprocess.Popen([BIN, "up", "--foreground", "-f", config], env=ENV, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True) as process:
        try:
            eventually(lambda: Path(".stz/run.json").exists())
            assert api("status")["name"] == "uppercase"
        finally:
            process.terminate()
            process.wait(timeout=15)
            command("down")
    print("CLI demo, YAML, queue management, scale-to-zero, recovery and revision checks passed")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        exercise()
