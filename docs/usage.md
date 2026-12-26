# Operating a pool

[Quick start](../README.md#quick-start) · [Command adapter](../internal/commandadapter/README.md) · [VM image build](oci.md) · [VM operations](vm.md) · [Kubernetes](../internal/kuberuntime/README.md)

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
- `stz doctor` checks settings, local executable and declared files, runtime prerequisites, remote VM health or Kubernetes inventory, and the queue revision. Run it **before startup**, when the database is unlocked. It does not start an engine or submit an object. Use a small test job to verify actual storage access, script dependencies and readiness.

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

## Engine revisions

A single database belongs to one engine revision. The controller compares the configured revision **before recovering interrupted attempts**. A mismatch stops startup, including when every job has finished. Changing scheduling limits, the listen address or retry settings does not change the revision.

- The revision includes the runtime, adapter, command vector, engine paths, explicit version and storage identity. Local pools hash the executable and explicitly listed `engine.files`. Without a list the first regular file argument is detected for simple interpreter calls. List every required script explicitly for reliable preflight.
- Local VMs include the bytes of the guest kernel and initramfs. A remote VM registry requires an explicit `engine.revision` naming the deployed artifacts. Install matching files on all hosts. The controller cannot inspect remote files.
- Kubernetes uses image references, the optional wrapper image and engine Secret name. Use immutable image digests and set `engine.revision` when dependencies or the contents of the engine configuration change. Existing Pods with a different or missing revision block reconciliation. Drain the old pool first.
- Keep engine files, environment and dependencies unchanged while a pool is running. The controller fingerprints files at startup. It does not monitor files or resolve mutable image tags in the background.

**Upgrade procedure.** Stop new submissions, finish existing work and wait for idle workers to exit. Use the original configuration to recover outstanding leases. Stop the old controller, select a new database for the new revision and retain the original database for old results. For a database created before version binding, first verify the original engine and back up the stopped database. Set `adoptLegacyDatabase: true` for its first startup only. This explicit adoption cannot override an existing binding.

## YAML reference

The configuration accepts a single YAML mapping. Unknown fields, repeated keys, incompatible options and invalid limits fail validation. Put the engine in `engine.command` as a nonempty list of strings. Quote numeric arguments. Commands are executed directly without shell expansion.

| Section | Fields and scope |
| --- | --- |
| Top level | `name`, `listen`, `database`, `adoptLegacyDatabase`. The name is a display label. |
| `runtime` | `type` is `local` (default), `vm` or `kubernetes`. |
| `engine` | `adapter` is `http` (default) or `command`. `command` supplies the argument vector. `revision` identifies additional dependencies. `files` lists required local files. Only HTTP uses `readyPath`, `workPath`, `drainPath`. |
| `storage` | Local commands use `type: local` and `root`. S3 uses `type: s3`, optional `endpoint`, `bucket`, `region` and the environment described in the [S3 guide](../README.md#s3-and-kubernetes). |
| `jobs` | `maxAttempts`, `timeout` per attempt. |
| `scaling` | `maxWorkers`, `slots` per worker, `interval`, `idleTimeout`. Use Go durations such as `500ms`, `15s`, `2m`. |
| VM runtime | `runtime.qemu` selects the binary. `runtime.ports` and `engine.env` list ports and environment variable names respectively. Local hosts use `runtime.kernel`, `runtime.initrd` and `runtime.accel`. Remote hosts use `runtime.hosts` instead. |
| VM resources | `resources.cpu.max` as an integer and `resources.memory.max` in whole MiB, e.g. `1Gi`. Minima require `scaling.vertical.enabled: true`. Use `resources.cpu.min`, `resources.memory.min`, `scaling.vertical.interval`, `cooldown` and `downAfter`. |
| VM startup | `startup.snapshotDir` must exist. `startup.warmPool` defaults to zero. Positive values preclude scale-to-zero and conflict with `scaling.standby.after`. Optional standby uses `scaling.standby.cpu` and `scaling.standby.memory`. |
| Kubernetes | `runtime.namespace`, `runtime.pool`, `runtime.tokenSecret`, optional `runtime.wrapperImage`, `engine.image`, `engine.secret`, `resources.cpu.request`, `resources.memory.request`. Commands require the engine Secret with S3 settings. Use in-cluster configuration. |

See [local YAML](../examples/local.yaml), [VM YAML](../examples/vm.yaml) and the [image build](oci.md). Keep the image build outside pool startup. It runs once per guest artifact and requires Docker only on the build host.
