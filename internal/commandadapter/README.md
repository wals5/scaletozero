# Run a foreground command

Use `--adapter=command` for a program that processes one object per invocation. `compute_ctl` starts a private HTTP adapter from its own executable. Each assignment launches the configured argument vector directly. Commands need no HTTP listener or shell. The adapter owns `/ready`, `/work` and `/drain`.

From the repository root, try the [Python example](../../examples/uppercase.py) with Python 3.8 or later.

```bash
make build
root=$(mktemp -d)
mkdir "$root/inputs"
printf 'hello\n' > "$root/inputs/text"
bin/scaletozero --db="$root/jobs.db" --adapter=command --command-root="$root" \
  --idle-timeout=5s -- python3 examples/uppercase.py
```

In another terminal, submit a job and read its status.

```bash
curl -fsS -H 'Content-Type: application/json' \
  -d '{"id":"demo","input":"inputs/text"}' http://127.0.0.1:7070/v1/jobs
curl -fsS http://127.0.0.1:7070/v1/jobs/demo
```

After success, the file at `$root/<result.output>` contains `HELLO` and a newline. `--command-root` is for local testing. Omit it for [S3 storage](../../README.md#s3-and-kubernetes). The worker needs the executable, its dependencies and any script in the command line.

## Command contract

- Consume the input object from stdin. Write only result bytes to stdout and logs to stderr.
- Read `STZ_JOB_ID`, `STZ_ATTEMPT`, `STZ_INPUT` and `STZ_OUTPUT` for the job ID, attempt ID and assigned object keys. The adapter handles storage.
- Stay in the foreground and wait for all subprocesses. The adapter cancels the process group on timeout. Detached jobs and remote submissions that return before completion need a different adapter.
- Exit with zero to allow the output write. A nonzero exit fails the attempt. The controller may retry with a new key, so make other side effects idempotent.

Input and output each have a 5 GiB limit. The adapter streams input and stages stdout in an unlinked file in `TMPDIR` (default `/tmp`) until successful exit. This gives the exact size for a single conditional write. Budget temporary space for all concurrent slots. Memory-backed scratch space counts against worker RAM. A snapshot of this adapter preserves readiness. Each assignment still starts a fresh command.
