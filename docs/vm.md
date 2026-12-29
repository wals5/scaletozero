# VM workers and live migration

[Architecture](../README.md#design) · [VM runtime diagram](images/vm-runtime-architecture.svg) · [Network and migration diagram](images/vm-network-migration.svg) · [Tests](testing.md) · [VM runtime](../internal/vmruntime)

The controller keeps one logical worker ID, UID, gateway and guest MAC for each worker lifetime. During migration the guest's TCP state moves with Linux memory. The gateway stays on the controller host and keeps both inbound TCP forwards and outbound NAT sessions open. Applications can observe a pause while the destination takes over.

## Build the guest

Use an x86-64 Linux host with Go 1.24+, GCC, Make, binutils, flex, bison, m4, bc, libelf and OpenSSL development headers, Python 3, curl, xz and CA certificates. Install QEMU with a userspace networking backend and the stream netdev. **Live migration with TCG requires a QEMU 9.0 or newer source.** Use compatible QEMU builds and the same device layout on both nodes. The development test uses QEMU 10.0.13 with libslirp.

```bash
make vm
make vm-test
```

The [kernel builder](../vm/guest/build-kernel.sh) verifies the Linux 6.12.60 source archive against a pinned SHA-256 digest. It starts with `allnoconfig` and [a small configuration fragment](../vm/guest/kernel.config). The built-in drivers cover direct boot, SMP, CPU hotplug, virtio networking, ballooning, entropy, the serial console and firmware configuration. The first build caches kernel sources and objects under `$XDG_CACHE_HOME/scaletozero` or `~/.cache/scaletozero`. Override the work directory with `STZ_KERNEL_DIR` or build parallelism with `JOBS`. On Debian 13 amd64, `STZ_DEBIAN_TOOLS=1` extracts several missing build tools into the cache without root.

The outputs are `bin/vm/bzImage` and `bin/vm/initramfs.cpio.gz`. [The initramfs](../vm/guest/build-initramfs.sh) includes a static PID 1, `compute_ctl`, the example engine and a CA bundle. Supply `VM_ENGINE=/absolute/path/to/static-linux-amd64-binary` to embed an additional executable at `/engine`. Rebuild the initramfs with `make vm-initrd` after changing the engine. There is no writable block disk. A guest has only volatile memory and its object store.

[PID 1](../cmd/vm-init) configures networking, exposes the authenticated CPU agent, reaps children and powers off when the supervisor exits. QEMU supplies the instance ID, command vector, token and selected environment values through a private firmware configuration file. The supervisor and engine run under UID 65532. Use trusted images and a dedicated account for the node daemon.

## Start one local VM pool

The local VM mode launches QEMU on the controller machine. KVM is the default accelerator and requires access to `/dev/kvm`. Select `--vm-accel=tcg` for development. TCG uses one translation thread during cold boot to avoid stalls during secondary CPU timer setup. A multi-vCPU guest arriving by live migration or snapshot restore has already booted. Its vCPUs can run in parallel while QEMU rebuilds its translation cache. CPU hotplug still changes the online CPU count. Use KVM to measure parallel performance. Provide the S3 variables described in the [quick start](../README.md#s3-and-kubernetes) and use a bucket containing `inputs/hello.txt`.

```bash
export STZ_API_TOKEN="$(openssl rand -hex 32)"
bin/scaletozero --runtime=vm --vm-accel=tcg --max-workers=1 \
  --db=vm.db --vm-cpus=2 --vm-memory-mib=512 --idle-timeout=5m \
  --vm-env=STZ_S3_ENDPOINT,STZ_S3_BUCKET,AWS_ACCESS_KEY_ID,AWS_SECRET_ACCESS_KEY \
  -- /object-worker
```

The HTTP example above forwards only the variables listed in `--vm-env`. Include region and session credentials if required. The command adapter and pools using `storage.type: s3` also forward configured S3 settings automatically. Use an endpoint reachable from the guest. Its loopback address refers to the guest itself. The test fixture uses `10.0.2.2` to reach a service on the gateway machine. Protect that machine's loopback services from untrusted workloads.

## Waking workers

For an ordinary HTTP service, select `engine.adapter: service` and connect clients to `endpoint.listen`. The controller keeps this address open when no VMs exist. An incoming request waits for a worker, then streams through the worker gateway and `compute_ctl`. The active request keeps the worker alive until the response ends. Set the endpoint wait timeout high enough for a cold boot and template capture. Service pools use in-memory pending requests. A controller restart loses those requests.

For job pools, a submission signals the scheduler after its queue transaction commits. New arrivals, free slots and completed VM operations bring the next check forward. The [event loop](../internal/pool/run.go) batches notifications over 5 ms, reads persistent demand and verifies real capacity before claiming a job. While waiting for capacity or shutdown, it retries from 25 ms up to the smaller of 500 ms and `--interval`. Idle deadlines and regular reconciliation still run without events.

| Mode | Setting | What remains between jobs | Next request |
| --- | --- | --- | --- |
| Cold | Default | Controller and job queue or HTTP listener | Boot Linux, start the supervisor and engine, check readiness |
| Snapshot | `--vm-snapshot-dir=./vm-cache` | Controller, one file-backed image and the job queue or HTTP listener | Restore into a fresh VM, bind and verify |
| Warm pool | `--vm-warm-pool=1` | One extra ready VM when the limit allows it | Use a ready slot and replenish the reserve |
| Standby | `--vm-standby-after=15s` | A reduced existing VM until the original idle deadline | Restore capacity on the same VM or start another after zero |

Snapshot restore can supply a warm pool or follow standby once that worker has exited. Positive warm reserves and standby are mutually exclusive. The controller rejects VM settings on other runtimes.

### Snapshot restore

Create the scratch directory with `mkdir -p ./vm-cache`, then add `--vm-snapshot-dir=./vm-cache` before the engine command. Use the same controller and one engine configuration throughout a pool's lifetime. The guest, node and controller must all support the template protocol.

With `stz up`, set `startup.mode: snapshot`. Set `startup.timeout` long enough for engine initialization, full image capture and activation on the first launch. The same budget applies to restore and activation on later launches. Allow the first HTTP request to wait at least that long with `endpoint.waitTimeout`. The [DuckDB and Spark examples](engines/analytics.md#run-in-a-vm) finish a local SQL query before their HTTP readiness check can pass.

1. **Prepare once.** The first request or warm reserve starts an unassigned VM. PID 1 launches `compute_ctl` and the normal engine. The supervisor can report readiness while refusing all work. The controller requires zero active calls and zero historical admissions. Additional workers needed during capture can cold boot independently.
2. **Capture.** The [image writer](../internal/vm/snapshot/image.go) pauses QEMU and records a migration stream containing RAM, CPU and devices. It resumes the source and [activates it](../internal/vmruntime/template.go) for the first job. The original pristine image is never updated with user tasks. Image creation adds latency to the first request.
3. **Reach zero.** Normal drain removes every worker, guest process, node lease and network forward when the reserve is zero. The controller keeps the image in an open, unlinked file in the specified directory. Budget disk space for the guest memory plus device state. The host may cache file pages. Restarting the controller releases the image and the next request builds another one.
4. **Restore.** Each new worker gets its own UID, node lease, isolated Ethernet segment and gateway. QEMU loads the full stream into a paused guest. Multiple restores have independent file offsets. Each isolated segment can reuse the template's internal MAC and IP. This path does not transfer connections from a previous job.
5. **Activate.** The [guest agent](../internal/vm/guest/activation.go) sets the wall clock and asks [the supervisor](../internal/supervisor/template.go) to bind a fresh worker ID. A lost reply can be retried with the same ID. The controller checks the new ID, readiness, empty activity and measured capacity before notifying the pool. Jobs stay queued throughout.
6. **Recover.** A temporary host outage, timeout during placement or capacity shortage leaves a ready template intact. An interrupted initial placement releases the capture slot for the next attempt. With fallback hosts configured, a node that rejects template startup can try a cold boot for this worker within its remaining budget. The pool keeps the template for future workers. If every configured boot host explicitly rejects the launch specifications, or the image stream or activation fails, the runtime abandons that template. The controller bypasses the template and starts fresh workers for the remaining controller lifetime. Queued jobs retain their attempt budget. Scratch space is released after in-flight image users finish.

**Engine requirements.** Choose an engine whose initialized state can be cloned. At readiness it must have no task-specific state, exclusive leases, outstanding external requests, unique process registrations or long-lived external connections required for correctness. Engines should establish external sessions on demand. The snapshot includes the initialized process environment and memory. Use cold boots or the warm reserve for engines that require fresh startup on every worker. There is no engine-specific checkpoint API, lazy RAM paging or durable job checkpoint.

Inspect `GET /v1/template` or `stz status` for the state (`off`, `empty`, `building`, `ready`, `fallback`), image size and last template failure, even at zero workers. For individual guests, inspect `GET /v1/vms`. The `startup` field is `cold`, `template`, `snapshot` or `fallback`. The operation is `boot` during the initial cold probe and `prepare` during image preparation or restore. A successful template activation includes `snapshot_bytes`. See the [measurements and reproducer](testing.md#wake-latency).

### Startup timing

Each entry in `GET /v1/vms` includes a `timing` record scoped to that VM's UID. The controller measures microseconds with a monotonic clock. Read it before the worker is removed.

| Field | Interval |
| --- | --- |
| `gateway_us`, `launch_us` | Open the gateway, then place and launch the VM and attach its NIC. |
| `boot_ready_us`, `capture_us` | For the first template, wait for a ready unassigned engine, then freeze, save and resume it. |
| `restore.incoming_us`, `restore.load_us`, `restore.resume_us` | For a clone, enable incoming migration and connect, load the image until QEMU confirms the VM is paused, then resume until QEMU confirms it is running. |
| `restore.total_us` | Sum of those three restore stages. VM launch and activation are separate. |
| `activate_us`, `ready_check_us`, `capacity_us` | Set the guest clock and worker identity, verify readiness and admission, then check CPU and RAM. |
| `prepared_us` | Cumulative from starting the gateway through successful template or clone verification. |
| `first_dispatch_us` | Cumulative to the first accepted dispatch reservation. This may include warm idle time. Assignment can still be cancelled. |

A cold guest uses the pool's normal probes and reports gateway, launch and first dispatch times. The runtime publishes template and clone phases only after verification succeeds. The [SQL benchmark](engines/analytics.md#vm-time-to-first-result) separately measures client latency through the first complete response.

Linux reports freed pages through the virtio balloon so QEMU can discard unused RAM before capture or migration. Use the same device configuration on both hosts. Local restores can stream the template to a Unix socket with `sendfile`. Each clone reopens the anonymous file with a private offset. Remote tunnels and systems without procfs use independent bounded reads.

### Warm pool

Set `--vm-warm-pool=1 --max-workers=2` to keep one spare. The pool starts it even with an empty queue. A ready spare runs the configured engine with a worker identity but has no task. The dispatcher fills free slots on busy workers first. On an arrival it can take the spare immediately and start another within the hard worker limit. After demand subsides, excess workers drain back to the reserve. The limit includes booting, active and draining VMs. Full occupancy or partially filled workers can temporarily leave fewer spares than requested.

For true scale-to-zero use the default `--vm-warm-pool=0`. A snapshot avoids a live reserve while reusing engine initialization.

## Active VM resizing

Enable this loop only for `--runtime=vm`. It is off by default. The pool independently chooses the number of workers from queued and running jobs. The [active policy](../internal/scaling/pressure/policy.go) chooses the capacity of each busy VM. A quiet CPU during an object read never makes that task idle.

Add these flags before `--` in the launch command above. The example shows the default sizes and timing settings.

```bash
--vm-auto-resize --vm-cpus=2 --vm-memory-mib=512 \
  --vm-min-cpus=1 --vm-min-memory-mib=256 \
  --vm-pressure-interval=2s --vm-scale-down-after=1m --vm-resize-cooldown=30s
```

Both floors must fit within the boot size. Setting one floor equal to its ceiling keeps that resource fixed. At least one dimension must be adjustable. The sampling interval must be between 100 ms and one minute, the reduction window at least four intervals and the cooldown at least two. Startup rejects active tuning flags without `--vm-auto-resize` and idle sizes without `--vm-standby-after`.

### Measurements and decisions

[Linux PID 1](../internal/vm/guest/pressure.go) reports cumulative CPU ticks from `/proc/stat`, `MemAvailable` and `MemFree` from `/proc/meminfo`, and direct reclaim scans and OOM kills from `/proc/vmstat`. The [sampler](../internal/vmruntime/pressure.go) also reads QMP `query-balloon.actual` for the effective memory size. These readings cover the whole guest. The engine needs only the normal synchronous work contract.

Each decision selects one change. The sampler checks the active count and cumulative admissions from `compute_ctl` so replacing one task with another cannot carry a quiet window forward. A gap longer than three intervals, a counter reset, a capacity change or an unavailable sample discards accumulated evidence. The controller pauses the loop during migration and reacquires measurements on the destination.

| Observation | Action |
| --- | --- |
| Available memory at or below the larger of 96 MiB and one sixth of effective memory, new direct reclaim scans, an OOM kill or unexpected balloon deflation | Restore the full memory budget immediately, including during cooldown. |
| Available memory falls by at least 32 MiB between samples and two more such drops would leave 96 MiB or less | Restore the full memory budget before hitting the low watermark. |
| Two consecutive samples at or below the larger of 128 MiB and 25% available | Restore full memory. Only a failed memory increase delays another increase for two sample intervals. A failed CPU adjustment or memory reduction leaves emergency growth available. |
| CPU busy at least 80% for three consecutive measured intervals after cooldown | Online one more CPU up to the ceiling. Idle and I/O wait time are excluded from busy time. |
| CPU busy at most 30% for the reduction window with no memory pressure | Offline one CPU down to the floor. |
| CPU busy below 70% with stable available memory and sufficient free pages for the entire reduction window | Reduce effective memory by one sixteenth, clamped to 32–128 MiB and the configured floor. A fall of more than 8 MiB from the window peak restarts this window. |

When a busy VM is running below its memory ceiling and normal samples are more than 500 ms apart, the controller also holds an HTTP request open on the existing guest resource channel. [PID 1](../internal/vm/guest/alert.go) checks `MemAvailable` locally every 200 ms. Crossing the emergency watermark returns a notification that triggers an early sample. A fresh activity and QMP check still gates any change. Older guests and missed alerts leave periodic sampling in place. No VM runs this monitor at zero workers.

Every adjustment starts a cooldown. CPU votes and low-load windows start again after it ends. Memory relief can bypass it. At the ceiling the controller has no more RAM to give.

### Reclaim during work

1. The dispatcher registers a request before claiming the job. An in-flight admission invalidates the proposal. The [actuator](../internal/vmruntime/active_resize.go) then reserves the busy worker against new admissions and drain. Existing requests keep running.
2. Read the worker and guest again. Check that the same workload and capacity remain. Project the full reduction. Require at least **160 MiB and 40%** of the target in available memory, plus **96 MiB and 20%** in free pages. Reclaimable cache alone cannot satisfy both checks.
3. Inflate the balloon by at most 16 MiB at a time. Check the actual size and both reserves after each step and after 150 ms of settling. A new reclaim scan, OOM kill, workload change, unexplained allocation over 8 MiB or missing confirmation aborts the reduction. Once a step has been attempted, try to restore full memory even if the initiating operation was cancelled.
4. Release the reservation. If capacity remains reduced or uncertain, verify full capacity before the next assignment, including a second slot on a busy worker. The pool can still drain an idle VM directly to zero.

**Size the floor for burst demand.** Ballooning changes effective guest memory inside the boot envelope. Actual host memory savings depend on QEMU and the host. Linux can deflate the balloon on an OOM notification, but a sudden allocation can outrun both the kernel and the controller. A fixed JVM heap or thread pool may need separate configuration. Keep RAM fixed when the engine cannot tolerate reclaim.

Use `GET /v1/vms` to inspect `pressure.state`, `observed_at`, `cpus`, `memory_mib`, `cpu_percent`, `available_mib`, `free_mib`, `direct_scans`, `oom_kills`, `memory_alerts`, `changes`, `failures`, `last_action` and `changed_at`. The values describe the last sample, which can precede a change. A CPU reading of `-1` means a fresh baseline is needed. During `unavailable` the controller skips adjustments and sets `reason` to identify the missing measurement. Use matching guest and node builds with the required Linux counters and balloon support. The inventory omits `pressure` when the policy is off.

## Automatic standby

VMs boot at their configured ceilings. The default pool adjusts worker count and leaves CPU and memory changes to the resize API. To enable a smaller idle size, add these flags to the controller command before `--`.

```bash
--vm-standby-after=15s --vm-idle-cpus=1 --vm-idle-memory-mib=384
```

With the example above, a VM starts at 2 CPUs and 512 MiB, enters standby after 15 seconds of confirmed inactivity and drains at five minutes of total idle time. A zero standby interval disables the feature. A positive interval must be shorter than `--idle-timeout`. The idle size defaults to 1 CPU and 256 MiB, must fit within the ceiling and must reduce at least one dimension.

| Observation | Controller action |
| --- | --- |
| Empty queue, no outstanding claim and the supervisor reports ready with zero active requests | After the standby interval, reserve the worker against new work and drain. Attempt one reduction per continuous idle interval. Skip unsafe memory reclaim. |
| New work during reduction or standby | Use available full-size workers first. Restore only the standby workers needed for the remaining backlog. Keep jobs queued until a new observation confirms capacity. |
| Guest or monitor cannot confirm restoration | Retry at intervals of at least one second. After three failed restores, request normal drain and replacement. The pool spends no job attempt on restoration. |
| Idle deadline reached | Drain and release the guest, gateway and node lease. A missed activity sample resets the idle interval. |

`GET /v1/pool` reports ready and standby counts separately. `GET /v1/vms` reports each VM's `standby` flag, the current operation (including `reclaim` or `restore`) and `retiring` when replacement is required. A reduced VM keeps its UID, guest memory and network state through a planned migration. With standby enabled, a manual resize below the ceiling also requires restoration before a new assignment.

Standby and active resizing can run independently or together. Going idle never increases the size of a VM already reduced by the active policy. Standby still consumes physical resources. Only a drained and removed worker reaches zero.

## Register two migration hosts

Install the same QEMU build, CPU model, accelerator and identical guest artifacts on both hosts. Compare the image digests on both machines before starting. Each destination needs capacity for the entire VM during pre-copy. Hosts need no shared worker disk. The controller still needs QEMU with libslirp to run the stationary gateway.

Issue a server certificate with the correct DNS or IP subject alternative name for each node and a separate client certificate for the controller. Use a private CA dedicated to the deployment. Controller certificates grant privileged access to the QEMU monitor. Restrict the daemon port to the controller and protect the private keys.

On each host start the daemon with its own certificate and private key.

```bash
bin/vm-node --listen=:9443 --accel=kvm \
  --ca=/etc/stz/ca.crt --cert=/etc/stz/node.crt --key=/etc/stz/node.key \
  --kernel=bin/vm/bzImage --initrd=bin/vm/initramfs.cpio.gz
```

Create a registry file on the controller. Certificate paths are relative to the file unless absolute.

```json
{
  "initial": "a",
  "fallbacks": ["b"],
  "nodes": {
    "a": "https://node-a.example.org:9443",
    "b": "https://node-b.example.org:9443"
  },
  "ca": "ca.crt",
  "cert": "controller.crt",
  "key": "controller.key"
}
```

Use the same controller command as above with `--vm-hosts=/etc/stz/nodes.json --engine-revision=guest-v1` in place of `--vm-accel=tcg`. Set the revision to identify your exact guest artifacts. The daemon selects its own accelerator, kernel and initramfs. Local boot flags are rejected with a remote registry. Use `stz doctor` with a [YAML pool](usage.md) to check each configured daemon before starting. Keep the controller and its network gateway on a stable machine independent of the two compute hosts.

By default, new workers try `initial` first. The optional `fallbacks` list names additional registered hosts in launch order. Each name must be unique and different from the initial host. The runtime divides the remaining 30-second creation budget among untried hosts. The first successful network attachment ends placement. If all launches fail, the job remains queued and the pool retries creation with the same worker ID.

A manual migration goes only to its named target. If a running VM loses its host or active network link, its TCP connections end. The controller releases that UID and retries uncommitted jobs within their attempt limits. It does not replay a forwarded service request. With the example registry, node B can boot a replacement if A is unavailable. No data stored only inside the lost VM is recovered.

### Capacity and automatic migration

The registry accepts an optional `placement` field alongside `initial` and `fallbacks`. Omit it for the original launch order. To enable capacity reports, start each eligible `vm-node` with both budget flags, for example `--capacity-cpus=8 --capacity-memory-mib=16384`. Set the limits to the amount available to guests after allowing for the OS, QEMU overhead, other workloads and any container limits. Use one daemon per budget. All controllers using that daemon share its [reservations](../internal/vm/node/capacity.go).

| Registry setting | Behavior |
| --- | --- |
| `"placement": "ordered"` | Try the initial host, then the fallbacks in order. Compatible with older nodes. |
| `"placement": "capacity"` | Query the initial host and fallbacks in parallel. Try hosts with room for the most additional VMs first, keeping registry order on ties. |
| `"placement": "balance"` | Use capacity placement and allow automatic live migration between these hosts. Requires at least one fallback. |

Run `stz doctor` to check that eligible hosts report budgets large enough for the configured VM. In normal operation an unreachable or incompatible host cannot receive a new VM through capacity placement. The diagnostic `GET /capacity` on the node's existing mTLS listener reports configured vCPUs and MiB, reservations and Linux `MemAvailable`. A host can accept another VM only if both remaining budgets and observed available memory fit the configured ceiling. The daemon checks the reservation atomically at launch, even when two controllers have read the same older report. A full host declines the launch. The controller can try another eligible host.

A reservation covers **the entire VM ceiling** during boot, standby and active resizing. Ballooning leaves the reservation intact so a VM can grow back to its ceiling without competing for capacity. During migration both hosts reserve the full amount. A failed launch releases its charge immediately. A successful launch retains its charge until the daemon confirms shutdown, including after controller disconnect. These are admission budgets for VM launches, with no CPU pinning or guarantees against allocations by unrelated host processes.

The [resource lifecycle test](testing.md#guest-memory-and-node-capacity) compares guest size, QEMU resident memory and free slots reported by the node during one task. It then verifies that a new full-size VM can reuse the slot after shutdown.

The [automatic policy](../internal/vmruntime/balance.go) considers workers with in-flight requests every five seconds. At zero workers it makes no capacity calls. If the source has no space for another full VM, a target needs at least two free VM slots. When available host RAM falls below the larger of 256 MiB and one sixth of the VM ceiling, a single target slot suffices. The target must also have enough available RAM for the VM plus two such watermarks. Two consecutive checks must agree on the worker, source and destination. One automatic move runs at a time per pool, with a one-minute pause after each attempt. Idle workers follow their normal scale-to-zero deadline.

Automatic migration pauses pressure sampling. The planner skips pressure-managed workers until the sampler reports full memory. The mover then verifies active work and actual balloon size at the source before launching a destination. CPU-only reductions are allowed. A manual move of an active, pressure-reduced guest needs a fresh sample with enough free and available memory. Otherwise it returns 409. This check cannot predict future allocations during a move.

## Inspect, resize and move

Use another Bash shell with the same API token. A new ID creates work on every run. For a longer observation window, use `/object-worker --delay=90s` when starting an example HTTP pool with a fresh database. Wait for completion before manually reducing memory. Submit a task, then wait for a ready worker. These examples assume a single worker. The UID guards commands against accidental application to a replacement.

```bash
api=http://127.0.0.1:7070/v1
auth="Authorization: Bearer $STZ_API_TOKEN"
curl -fsS -H "$auth" -H 'Content-Type: application/json' \
  -d "$(jq -nc --arg id "vm-$RANDOM-$$" '{id:$id,input:"inputs/hello.txt"}')" "$api/jobs"
curl -fsS -H "$auth" "$api/pool"
curl -fsS -H "$auth" "$api/vms" | jq
```

Once ready, capture the identity and inspect measured resources.

```bash
read -r id uid < <(curl -fsS -H "$auth" "$api/vms" | jq -er '.[0] | [.id,.uid] | @tsv')
vm="$api/vms/$id"
curl -fsS -H "$auth" "$vm/resources?uid=$uid"
curl -fsS -H "$auth" -H 'Content-Type: application/json' \
  -d "$(jq -nc --arg uid "$uid" '{uid:$uid,cpus:1,memory_mib:384}')" "$vm/resize"
```

For a pool with nodes A and B, move the worker to the other host. A 204 indicates a completed move. Recheck inventory after a timeout or transport error.

```bash
curl -fsS -H "$auth" -H 'Content-Type: application/json' \
  -d "$(curl -fsS -H "$auth" "$api/vms" | jq -ec --arg uid "$uid" '.[] | select(.uid==$uid) | {uid:$uid,target:(if .host=="a" then "b" else "a" end)}')" "$vm/migrate"
curl -fsS -H "$auth" "$api/vms" | jq
```

Migration is an explicit API operation. Both manual and automatic resize use the same limits. Configure ceilings of 1–64 CPUs and 256–1,048,576 MiB. Linux updates the number of online vCPUs via sysfs. QEMU's virtio balloon changes the amount of memory available to Linux. The emulated machine topology and maximum guest RAM remain fixed. Applications with fixed thread pools or heaps may need their own tuning.

The [manual resize controller](../internal/vmruntime/resources.go) verifies guest and balloon readings, reserves the worker and checks convergence. On failure it attempts to restore CPU count and undo memory reductions. It keeps any extra RAM a running task may already be using. Manual memory reduction requires zero active tasks and an admission lock. It leaves at least 96 MiB or 20% of the requested size available, whichever is larger. These checks use a sample, so applications must still bound their memory usage. A concurrent operation, stale UID or insufficient headroom returns 409.

## How forwarding survives a move

Each worker owns an isolated [userspace gateway](../internal/vm/network). An independent QEMU process with `-machine none` hosts the Ethernet hub, DNS and libslirp networking. It has no guest CPU or kernel. Private addresses can repeat across workers because their Ethernet segments are separate.

| Path | Where the state lives |
| --- | --- |
| Controller → worker | A loopback TCP forward reaches guest port 9090 for `compute_ctl` or 9091 for resource control. For basic job pools `--vm-ports=8000,8001` adds optional diagnostic loopback forwards listed in `GET /v1/vms`. Direct forwards bypass activity accounting and disappear with the VM. Service pools, snapshot startup, automatic resizing and standby reject extra forwards. Use the stable endpoint for application traffic. |
| Engine → object store | The guest at `10.0.2.15/24` sends frames through its virtio NIC. The gateway at `10.0.2.2` retains outbound TCP mappings. DNS uses `10.0.2.3`. |
| Controller → nodes | Separate mutually authenticated TLS streams carry Ethernet frames, QMP control, migration bytes and machine lifetime. Each node keeps QMP and migration listeners on private Unix sockets. |

1. **Prepare.** Check the source QMP greeting and the active accelerator with `query-kvm`. Reserve the worker against drain, start the destination with incoming migration deferred and execution paused, and attach its NIC as a standby. Source traffic continues.
2. **Copy.** QEMU pre-copies memory while work runs. The controller relays the migration stream between authenticated endpoints. The final stop transfers remaining RAM, device and CPU state, including Linux TCP sockets.
3. **Switch.** Wait for the source to report `postmigrate` and the destination to report `paused`. Change the forwarding destination between complete frames, fence the old NIC, resume the destination and reap the source.
4. **Recover or release.** A failure before the switch discards the target. The controller retries lost monitor replies and verifies that the source is running. If neither QMP nor the supervisor can confirm recovery, the controller retires that guest so the queue can retry. After the switch the old source stays fenced. If the resume reply or the following status check fails, the controller can still confirm `running` on a fresh monitor connection without repeating `cont`. During scale-to-zero the guest drains, powers off and releases its node lease, gateway process, listeners and socket directories. Reusing a stale UID cannot delete a new VM.

For live moves the controller requests a 50 ms stop-and-copy target. Heavy writes can require more pre-copy rounds or exhaust the three-minute timeout. Each side reuses a dedicated QMP connection for sequential commands during the move. State stream EOF triggers an immediate check. During cutover, retries start at 1 ms and back off to the normal 50 ms interval. EOF alone never authorizes the switch.

**Source compatibility.** Older TCG can lose writes during repeated dirty-page synchronization. Both manual and automatic moves check the actual source before reserving the worker or launching a target. The API returns HTTP 409 for TCG below major version 9, including builds with unverified downstream backports. The worker continues serving on its original host. An available KVM device is insufficient if QEMU is running TCG. Active KVM and frozen template capture do not use this version check. See the [memory comparison](testing.md#live-migration-compatibility).

### Migration timing

`GET /v1/vms` reports `last_migration` after a successful move. Failed moves preserve the previous sample. The following five consecutive controller durations sum to `total_us`.

| Field | Interval |
| --- | --- |
| `prepare_us` | Admission checks, reservation, target launch and standby NIC attachment |
| `transfer_us` | Incoming setup through state copy, both QMP state checks and relay shutdown. `verify_us` measures the checks inside this interval, starting when the source reports completion. |
| `switch_us` | End of transfer through successful NIC commit. `switched_at` is the controller timestamp at this boundary. |
| `resume_us` | Commit through confirmation of `running` on the target. `continue_us` measures the portion through the return of `cont`. |
| `cleanup_us` | Confirmation through source teardown |

The maintenance release and HTTP reply follow `total_us`. `dirty_syncs` counts QEMU RAM dirty bitmap synchronizations when available. The source measures `qmp_downtime_ms` in **milliseconds** inside the transfer. The destination can still be paused when this measurement ends. The [stream benchmark](testing.md#live-migration-latency) records the complete API call and the client-visible pause separately.

**Continuity has limits.** A move can delay packets and trigger TCP retransmission. Timeouts shorter than the pause can break an application session. Loss of the controller, gateway, active tunnel or source host is outside the planned migration guarantee. The node lease ends on controller disconnect. Recovery uses the persistent queue and new attempts. The gateway carries workload traffic, so size its bandwidth for both object transfers and concurrent migration.

## Verify the exact connection

`make vm-test` launches two independent mTLS node daemons on loopback, boots Linux with TCG and runs the [migration test](../internal/vmruntime/live_test.go). The test opens one TCP socket, interrupts pre-copy after 1 MiB, verifies rollback and then moves A → B → A. It keeps checking that same socket, counts object requests and compares output bytes. The first successful move occurs while a download and upload are in progress. The [controller lifecycle test](../cmd/scaletozero/vm_test.go) checks scale-to-zero, port release and a second wake. [Remote controller tests](../cmd/scaletozero/remote_vm_test.go) check arrival during migration, standby across hosts, failed restoration and retry after losing an active node. Fault-injection tests always use private test daemons.

Set `STZ_TEST_ACCEL=kvm` for a KVM-capable test host. To run the migration test against **two external lab machines**, start the two daemons above with the same images and supply the following settings. This launches and removes temporary guests using the provided controller identity.

```bash
export STZ_TEST_NODE_A=https://node-a.example.org:9443
export STZ_TEST_NODE_B=https://node-b.example.org:9443
export STZ_TEST_CA=/etc/stz/ca.crt
export STZ_TEST_CERT=/etc/stz/controller.crt
export STZ_TEST_KEY=/etc/stz/controller.key
go test -race -tags=vmtest -run '^TestLiveMigration$' -count=1 -v ./internal/vmruntime
```

## Verify service wake and placement

After `make vm vm-test-initrd`, these tests run against private node daemons and QEMU. Run one package at a time on software emulation.

```bash
go test -p 1 -race -tags=vmtest -count=1 -v \
  -run 'TestAutomaticCapacityMigration|TestGuestMemoryAlert|TestServiceSnapshotMigration' \
  ./internal/vmruntime ./cmd/scaletozero
```

- [Capacity](../internal/vmruntime/balance_live_test.go) fills a node during a live object transfer, checks that a further launch fails and observes migration with one TCP connection and one object upload. Both nodes return their reservations.
- [Guest alerts](../internal/vmruntime/alert_live_test.go) verifies that growing memory usage after a reduction triggers an early sample and restores the full budget.
- [HTTP service](../cmd/scaletozero/service_vm_test.go) keeps a response stream open while CPU capacity changes and the VM migrates. It then verifies a fresh VM restores the snapshot at the same HTTP endpoint after scale-to-zero.
