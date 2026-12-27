# Operating a pool

[Quick start](../README.md#quick-start) · [Command adapter](../internal/commandadapter/README.md) · [VM image build](oci.md) · [VM operations](vm.md) · [Kubernetes](../internal/kuberuntime/README.md)

## HTTP services

Run `make build` and add `$PWD/bin` to PATH. Start the [local example](../examples/compute.yaml) with `stz up -f examples/compute.yaml`. The CLI prints the application URL. Request `curl -fsS http://localhost:8080/query`, run `stz wait --zero --timeout 30s` and repeat the request. Use `stz down` to close both listeners.

Set `engine.adapter: service` for an existing synchronous HTTP application. Run the engine in the foreground. The supervisor substitutes `{host}` and `{port}` in its arguments and exports `STZ_ENGINE_ADDR`. For a program with a fixed port, set `engine.port` to match. A fixed port limits a local pool to one worker. Pods and VMs each have their own network namespace. Keep application traffic on the built-in proxy. Direct VM port forwards bypass request accounting and are rejected for service pools.

Choose one readiness check. All three check the worker inside its execution environment. The external protocol is always HTTP.

| Setting under `engine.readiness` | Condition to begin forwarding |
| --- | --- |
| `http: {path: /health}` | A GET returns 200. The default path is `/ready`. |
| `tcp: true` | A connection to the engine port succeeds. Use only if listening means the service can accept requests. |
| `exec: ["/app/check", "{port}"]` | The engine accepts TCP connections and the check exits with code zero. The executable must be present in the worker. |

The application listener defaults to `127.0.0.1:8080`. A request to any application path can wake a worker. Point uptime checks at `GET /healthz` on the management listener (default `127.0.0.1:7070`). Service pools have no durable queue or job database. A controller restart interrupts live requests.

| Setting | Default | Effect |
| --- | --- | --- |
| `startup.timeout` | 1m | Time allowed for readiness. VM snapshot launches must also finish capture or restore and activation within this budget. The pool can retire a confirmed inactive launch, an unstarted Pod or a VM with no dispatch history and no direct port forwards. A missing activity report alone cannot authorize removal. |
| `endpoint.maxPending` | 256 | Limit on requests waiting for a slot. Overflow returns 429. |
| `endpoint.waitTimeout` | `startup.timeout` | Time allowed for admission, including a cold start. Expiry returns 504. Detected disconnects remove waiting requests. Streaming an unread body can delay detection. |
| `endpoint.requestTimeout` | 30m | Time allowed for accepted work at the supervisor. A timeout before response headers returns 504. A failed stream may end early. |

The proxy streams bodies and holds a slot through the response. Idle keep-alive connections do not reserve compute. A client can reuse its connection to the proxy during the listener's one-minute idle window even if the previous worker has exited. Once admitted, a request is never replayed. After a client disconnects, the supervisor keeps tracking the engine through completion or timeout. A failed upstream exchange or asynchronous 202 response causes the worker to retire after its other work finishes. The client gets 502 if the response has not started. CONNECT and protocol upgrades return 501 before admission.

`stz status` reports the current block on scale-to-zero or an idle countdown. Use `stz status --json` for `endpoint`, `zero_blocked_reason`, `idle_deadline` and `unknown_workers` when applicable. `stz wait --zero` waits for confirmed removal and an empty pool. It reports an error if a warm reserve prevents zero. A wait timeout leaves the pool running.

## Start and discover a controller

Use Linux and keep `stz`, `scaletozero` and `compute_ctl` in the same directory. Add that directory to PATH. From the repository root, the following commands run the [sample pool](../examples/local.yaml) and read its output using Python 3.9+.

```bash
export PATH="$PWD/bin:$PATH"
stz doctor -f examples/local.yaml
stz up -f examples/local.yaml
stz submit inputs/hello.txt --id first --wait
stz job first --json | python3 -c 'import json,sys,pathlib; print((pathlib.Path("examples") / json.load(sys.stdin)["result"]["output"]).read_text())'
stz status
stz jobs
stz events
stz down
```

The default configuration filename is `pool.yaml`. Paths in the configuration, including relative paths passed to local programs, resolve from its directory. The CLI records the controller address, PID, Linux process start time and log in `.stz/` under the directory where you ran `up`. Use the same working directory for later commands or set `STZ_HOME` to an absolute directory. Choose a separate state directory, database and port for every independent pool. Set `listen: 127.0.0.1:0` to let Linux choose a port.

- `stz up --foreground` stays attached and forwards Ctrl+C. In a container without a reaping init process, use this mode or run the controller directly. A detached controller depends on PID 1 to reap it after shutdown. `stz down` signals only the locally managed controller and leaves its database and results intact. A running attempt can be retried after restart. Wait for active work to finish before a planned stop.
- To manage a foreground process yourself, use `scaletozero --config pool.yaml`. It prints its URL on startup. Set `STZ_URL` to this origin, such as `http://127.0.0.1:7070`, for API commands. With no managed state or URL, the CLI uses this default address. Unset `STZ_URL` before using local `up` and `down`.
- `stz doctor` checks settings, local executable and declared files, runtime prerequisites, remote VM health or Kubernetes inventory, and the queue revision. It briefly binds the management listener and any configured service listener and fixed local engine port. These checks cannot reserve a port for a later launch. Run it **before startup**, when the database is unlocked. It does not start an engine or submit an object. Use a small test job to verify actual storage access, script dependencies and readiness.

## Run and recover a job

`stz submit inputs/hello.txt --wait` generates a fresh ID and prints the output key on success. Add `--json` for scripts. A wait timeout, including `stz wait ID --timeout 30s`, leaves the task active. Query the same ID again. The CLI returns a nonzero exit status for a failed or canceled wait.

| Situation | Action |
| --- | --- |
| The submission response was lost | Use the same ID and input. A matching replay returns the original record, even after failure. |
| A queued task is no longer needed | `stz cancel ID` removes it atomically. If dispatch won the race, the operation returns 409. Interrupting running engine work is unsupported. |
| An input was missing | Add the missing input and run `stz retry ID --wait`. Retry creates a new ID linked by `retry_of`. Pass `--id NEW` to make the retry request itself repeatable. Only failed and canceled jobs can be retried. |
| A task is waiting | `stz status` shows free slots, pending startup, the blocking reason and the last launch failure. A long-lived startup or repeated exit is separate from a task attempt. |
| A worker cannot start | Check `stz logs` on the controller. Verify the command path inside the chosen runtime. Repeated launch failures wait from 0.5 to 30 seconds. The job stays queued until capacity returns or you cancel it. |
| A worker reports unknown activity | Check the engine's synchronous completion and drain contract. The controller cannot safely assume the worker is idle. |
| No VM is running | `stz status` still shows the snapshot state. `fallback` means a template failed and this controller now boots cold. Inspect the error and restart after correcting the fault. |

`stz jobs --limit 50 --after ID` pages in ID order. `stz logs ID` filters recent job transitions. `stz events` shows transitions across the pool, newest first. The database retains the last 2,048 transitions. Terminal job records are separate and remain available after the history rolls over. Full process logs are available through `stz logs` for managed local controllers. Plan rotation for the log file.

## Recover unknown activity

An HTTP **job** engine can outlive a lost reply. Configure `engine.drainPath` so the supervisor can fence new work and check for completion. The included object worker also advertises `X-Stz-Drain: /drain` on its readiness response. The controller retries drain in the background. A custom engine without a hook may need manual confirmation after an ambiguous result.

1. Run `stz status` and inspect the affected worker and logs. Verify on the engine that the previous work has finished. If you cannot confirm that, leave the worker fenced.
2. Run `stz confirm-idle WORKER_ID --verified` with that worker's ID. The CLI sends `POST /v1/workers/{id}/confirm-idle`. This can only clear unknown activity for a draining HTTP job worker without a hook and with no active requests. It does not replay work or force a running worker to stop.
3. Use `stz wait --zero --timeout 1m` to verify cleanup when the queue is empty.

## Engine revisions

A single database belongs to one engine revision. The controller compares the configured revision **before recovering interrupted attempts**. A mismatch stops startup, including when every job has finished. Changing scheduling limits, the listen address or retry settings does not change the revision.

- The revision includes the runtime, adapter, command vector, engine paths, explicit version and storage identity. Local pools hash the executable and explicitly listed `engine.files`. Without a list the first regular file argument is detected for simple interpreter calls. List every required script explicitly for reliable preflight.
- Local VMs include the bytes of the guest kernel and initramfs. A remote VM registry requires an explicit `engine.revision` naming the deployed artifacts. Install matching files on all hosts. The controller cannot inspect remote files.
- Kubernetes startup also checks retained Pods for [compatible worker parameters and resource settings](../internal/kuberuntime/README.md). The queue revision uses image references, the optional wrapper image and engine Secret name. Use immutable image digests and set `engine.revision` when dependencies or the contents of the engine configuration change. Existing Pods with a different or missing revision block reconciliation. Drain the old pool first.
- Keep engine files, environment and dependencies unchanged while a pool is running. The controller fingerprints files at startup. It does not monitor files or resolve mutable image tags in the background.

**Upgrade procedure.** Stop new submissions, finish existing work and wait for idle workers to exit. Use the original configuration to recover outstanding leases. Stop the old controller, select a new database for the new revision and retain the original database for old results. For a database created before version binding, first verify the original engine and back up the stopped database. Set `adoptLegacyDatabase: true` for its first startup only. This explicit adoption cannot override an existing binding.

## YAML reference

The configuration accepts a single YAML mapping. Unknown fields, repeated keys, incompatible options and invalid limits fail validation. Put the engine in `engine.command` as a nonempty list of strings. Quote numeric arguments. Commands are executed directly without shell expansion.

| Section | Fields and scope |
| --- | --- |
| Top level | `name`, `listen`, `database`, `adoptLegacyDatabase`. The name is a display label. |
| `runtime` | `type` is `local` (default), `vm` or `kubernetes`. |
| `engine` | `adapter` is `http` (default HTTP jobs), `command` or `service`. `command` supplies the argument vector. `revision` identifies additional dependencies. `files` lists required local files. HTTP jobs use `readyPath`, `workPath`, `drainPath`. For services see [readiness settings](#http-services). |
| `endpoint` | HTTP services only. Set `listen`, `protocol: http`, `maxPending`, `waitTimeout`, `requestTimeout`. |
| `storage` | Local commands use `type: local` and `root`. S3 uses `type: s3`, optional `endpoint`, `bucket`, `region` and the environment described in the [S3 guide](../README.md#s3-and-kubernetes). |
| `jobs` | `maxAttempts`, `timeout` per attempt. |
| `scaling` | `maxWorkers`, `concurrency` (alias of `slots` per worker), `interval`, `idleTimeout`. The only supported explicit `minWorkers` is 0. Use Go durations such as `500ms`, `15s`, `2m`. |
| VM runtime | `runtime.qemu` selects the binary. `runtime.ports` and `engine.env` list ports and environment variable names respectively. Local hosts use `runtime.kernel`, `runtime.initrd` and `runtime.accel`. Remote hosts use `runtime.hosts` instead. |
| VM resources | `resources.cpu.max` as an integer and `resources.memory.max` in whole MiB, e.g. `1Gi`. Minima require vertical sizing. For VM services, specifying a minimum enables it by default. Use `resources.cpu.min`, `resources.memory.min`, `scaling.vertical.interval`, `cooldown` and `downAfter`. |
| VM startup | `startup.mode: snapshot` uses an existing `startup.snapshotDir` (defaults to the configuration directory). Explicit `cold` excludes a snapshot directory. Both modes require a VM. `startup.warmPool` defaults to zero. Positive values preclude scale-to-zero and conflict with `scaling.standby.after`. Optional standby uses `scaling.standby.cpu` and `scaling.standby.memory`. |
| Kubernetes | `runtime.namespace`, `runtime.pool`, `runtime.tokenSecret`, optional `runtime.wrapperImage`, `engine.image`, `engine.secret`, `resources.cpu.request`, `resources.memory.request`. Commands require the engine Secret with S3 settings. Use in-cluster configuration. |

See [local YAML](../examples/local.yaml), [VM YAML](../examples/vm.yaml) and the [image build](oci.md). Use a prebuilt `runtime.initrd` or let a local VM controller package `engine.image` at startup.
