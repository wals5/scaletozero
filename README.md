# ScaleToZero

**Run stateless compute on demand, behind one stable HTTP endpoint.** The first request wakes a worker. The controller and its built-in proxy stay online when the last worker exits. Keep durable data in object storage and use local disks only for disposable caches.

## Six core capabilities

| Capability | Behavior | Evidence and limits |
| --- | --- | --- |
| 1. [Scale to zero and wake](#quick-start) | Wake on HTTP demand or a committed job, add workers as demand grows and release the last idle worker. | [1,000 local SQLite cycles](docs/testing.md#repeated-wake-and-release) reused one URL and released both worker processes each time. Zero requires no warm reserve. |
| 2. [Engine control](#engine-contract) | Start a foreground engine with `compute_ctl`, verify readiness, track active work and drain it before exit. | [Spark and DuckDB](docs/engines/analytics.md) use the same service contract. Work must stay observable until it finishes. |
| 3. [VM execution](#vm-runtime-architecture) | Boot a dedicated Linux guest for each worker and route traffic through its gateway. | [QEMU](docs/vm.md) supports KVM and TCG. Kubernetes Pods are a separate runtime. Running a VM inside a Pod is unsupported. |
| 4. [Fast wake](docs/vm.md#snapshot-restore) | Capture an initialized guest before its first request. Restore it under a fresh worker identity on the next wake. | [Snapshot tests](docs/testing.md#wake-latency) reuse initialization. Previous sessions end at shutdown. Controller restart discards the template. |
| 5. [Live resizing](docs/vm.md#active-vm-resizing) | Adjust online CPUs and effective memory while work continues, using guest pressure and resource floors. | [Resource tests](docs/testing.md#guest-memory-and-node-capacity) check resizing and reuse. Node admission reserves the VM ceiling until exit. |
| 6. [Live migration](#network-forwarding-and-live-migration) | Move a running guest between nodes while the gateway preserves the network path. | [Six planned moves](docs/testing.md#observed-sql-moves) on one TCG host kept SQL queries connected. Brief pauses are possible. Cross-machine KVM remains unmeasured. |

[Try it with curl](#quick-start) · [Query S3 with DuckDB or Spark](docs/engines/analytics.md) · [Run batch jobs](#run-a-python-command) · [Deploy on Kubernetes](internal/kuberuntime/README.md#run-an-http-service) · [Use a VM snapshot](docs/oci.md#serve-http-from-a-local-image)

[![The built-in proxy leases a live HTTP slot. The job API queues durable attempts. Both wake the same kind of worker pool. The supervisor launches the engine and tracks activity. Workers access storage directly. A fresh VM can restore an unassigned template. Guest pressure guides live sizing. The dispatcher commits at most one result pointer per job. The controller drains idle workers.](docs/images/scaletozero-architecture.svg)](docs/images/scaletozero-architecture.svg)

**Diagrams** · [Full-size overview](docs/images/scaletozero-architecture.svg) · [VM runtime architecture](#vm-runtime-architecture) · [Network forwarding and live migration](#network-forwarding-and-live-migration)

[Quick start](#quick-start) · [Wake latency](docs/testing.md#wake-latency) · [Migration pause](docs/testing.md#live-migration-latency) · [VM guide](docs/vm.md) · [Engine contract](#engine-contract) · [Design](#design) · [Tests](docs/testing.md) · [Design review](docs/architecture-review.md)

Each controller owns **one pool of interchangeable workers**. Choose a service or a job queue. A worker must be able to restart from empty local state. The [Spark example](docs/engines/analytics.md) runs a local driver. [Distributed Spark scheduling](docs/engines/spark.md), background jobs that return before finishing and controller high availability are outside this contract.

## Quick start

On Linux with Go 1.24+, Make, curl and Python 3.9+ with SQLite, run the following from the repository root. The [sample HTTP program](examples/query.py) accepts a port argument. It has no ScaleToZero imports. No cluster, Docker daemon or external database is needed.

```bash
make build
export PATH="$PWD/bin:$PATH"
stz up -f examples/compute.yaml
curl -fsS http://localhost:8080/query
stz wait --zero --timeout 30s
stz status
curl -fsS -d '[3,5]' http://localhost:8080/query
stz wait --zero --timeout 30s
stz down
```

The first response is `42`. At zero, the listener is still available on port 8080. The second request starts a new worker and returns `8`. Stopping the controller with `stz down` closes the listener. For a self-contained command demo using GNU `tr`, run `bin/stz demo`.

### Serve your own application

Place a `compute.yaml` next to the executable or script. The [example](examples/compute.yaml) uses these settings.

```yaml
name: query
runtime: {type: local}
engine:
  adapter: service
  command: [python3, query.py, "{port}"]
  readiness:
    http: {path: /health}
endpoint: {protocol: http, listen: "127.0.0.1:8080"}
scaling: {maxWorkers: 2, concurrency: 4, idleTimeout: 5s}
startup: {timeout: 30s}
```

Run `stz doctor -f compute.yaml` and `stz up -f compute.yaml`. Substitute your own foreground command. Use `{port}` for an allocated port or set `engine.port` for an application with a fixed port. The proxy uses a separate listener from the management API. Keep health checks on the management listener so they do not wake compute.

| What to run | Working example |
| --- | --- |
| A synchronous HTTP route | [Local SQLite](examples/compute.yaml), [Kubernetes Pod](deploy/service.yaml) or [VM with snapshot restore](examples/service-vm.yaml) |
| Analytics on an S3 CSV object | [DuckDB](examples/analytics/duckdb.yaml) or [Apache Spark local](examples/analytics/spark.yaml) with [setup and queries](docs/engines/analytics.md) |
| SQL from a VM snapshot | [DuckDB VM](examples/analytics/duckdb-vm.yaml) or [Spark VM](examples/analytics/spark-vm.yaml) with [image build and first-query timings](docs/engines/analytics.md#run-in-a-vm) |
| A program reading stdin and writing stdout | [Python object transform](examples/local.yaml) with the batch API |

See [service configuration](docs/usage.md#http-services) for HTTP, TCP and exec readiness probes, deadlines and admission limits.

### Run a Python command

With Python 3.9+ installed, run these commands from the repository root. The [example program](examples/uppercase.py) uses only stdin and stdout. Its [YAML configuration](examples/local.yaml) resolves files relative to `examples/`.

```bash
export PATH="$PWD/bin:$PATH"
stz doctor -f examples/local.yaml
stz up -f examples/local.yaml
stz submit inputs/hello.txt --wait
stz jobs
stz status
stz wait --zero --timeout 30s
stz status
stz submit inputs/hello.txt --wait
stz events
stz down
```

Look for `Workers  0/2` after five seconds of continuous idleness. Each submission generates a new ID. Read the announced output key under `examples/` to find `HELLO COMPUTE`. The queue survives `stz down`. Reusing an ID with the same input returns its existing record. Use `stz retry ID --wait` after fixing a failed job.

A complete local pool for a script in the same directory as `pool.yaml` can be this small.

```yaml
name: transform
runtime: {type: local}
engine:
  adapter: command
  command: [python3, transform.py]
  files: [transform.py]
storage: {type: local, root: .}
scaling: {maxWorkers: 2, idleTimeout: 5s}
```

Place input files in `inputs/` beside the YAML file. Run `stz doctor` and `stz up` from that directory. See the [CLI and YAML reference](docs/usage.md) for job history, timeouts, configuration and recovery. If you already run an HTTP server, use [the service contract](#engine-contract). A service manager can run `bin/scaletozero --config pool.yaml` directly.

**Upgrading an existing queue.** A database with pre-revision jobs needs a one-time explicit adoption after checking its original engine. Read the [upgrade procedure](docs/usage.md#engine-revisions) first. A different engine requires a separate database.

### S3 and Kubernetes

For a command, set `storage.type: s3` in YAML or omit `--command-root`. For the sample HTTP job worker, omit its `--root` argument. The example engine needs `STZ_S3_ENDPOINT` (an HTTP or HTTPS origin), `STZ_S3_BUCKET`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY`. It accepts `AWS_SESSION_TOKEN` and defaults `STZ_S3_REGION` to `us-east-1`. Grant read access to `inputs/` and conditional writes to `results/`. Use immutable input keys. The example accepts objects up to 5 GiB and supports `--operation=uppercase` (ASCII) or `--operation=copy`.

Use `--wrapper-image=scaletozero:dev` to install the wrapper into a shared volume before an ordinary engine container starts. For Kubernetes, run `make image`, make the image available on cluster nodes, and follow the [deployment guide](internal/kuberuntime/README.md) before applying [the manifest](deploy/kubernetes.yaml). A job controller uses a PVC for queue metadata. The [HTTP service deployment](deploy/service.yaml) needs no queue volume. Worker Pods run as non-root with a read-only root filesystem and memory-backed scratch space.

### Virtual machines

For the same `/query` example in a VM, [build the image and launch a service](docs/oci.md#serve-http-from-a-local-image). The local controller can package `engine.image` once at startup. Each wake reuses the guest artifact.

Use the [Docker image guide](docs/oci.md) to package a Python interpreter and script, then launch [the VM example](examples/vm.yaml) with `stz up -f examples/vm.yaml`. The guest starts its own kernel and uses an explicit engine command.

Use `make vm` to build the controller, node daemon, minimal x86-64 Linux kernel and in-memory root filesystem. The [VM guide](docs/vm.md) covers build dependencies, S3 configuration, host registration, CPU and memory limits, network forwarding and cleanup.

| Runtime | Execution | Lifecycle |
| --- | --- | --- |
| `--runtime=local` | One supervisor process per worker | Automatic worker count and scale-to-zero |
| `--runtime=kubernetes` | One standalone Pod per worker | Automatic worker count, fixed Pod limits and UID-checked removal |
| `--runtime=vm` | One QEMU guest per worker, locally or through mTLS node agents | Snapshots, a warm reserve, active resizing, standby and live migration |

#### VM runtime architecture

A remote worker uses **one Linux guest and two QEMU processes**. On the compute host, `vm-node` launches the guest with KVM or TCG. Inside Linux, `vm-init` starts `compute_ctl`, which launches the engine. On the controller host, a separate [gateway QEMU](internal/vm/network) runs with `-machine none` and has no guest CPU or kernel. The controller's Ethernet switch links the gateway to the guest's virtio NIC.

[![The controller connects a per-worker gateway to a remote Linux VM through vm-node. HTTP reaches compute_ctl through a TCP forward. The engine reaches object storage through the same NIC and gateway NAT.](docs/images/vm-runtime-architecture.svg)](docs/images/vm-runtime-architecture.svg)

The proxy sends requests to a loopback port that the gateway forwards to `10.0.2.15:9090` in the guest. A separate forward reaches the resource agent on port `9091`. Object reads and writes bypass the HTTP proxy and use the gateway's outbound NAT. Each worker has a private network, so guests can reuse the same IP address.

#### Idle shutdown and wake

**What counts as idle?** The proxy holds a slot until the HTTP exchange ends. A sleeping SQL query keeps its worker busy even at zero CPU usage. An idle keep-alive socket holds no slot. The idle timer runs while the queue is empty and the worker has no active work. After `scaling.idleTimeout` (default `1m`), the controller drains workers above the warm reserve, requests termination and verifies removal.

**Choose how to wake from zero.** The proxy accepts a request or the job queue signals a committed submission. The scheduler handles these events and also checks demand periodically. The next worker can start in two ways.

| Wake path | What happens after idle shutdown |
| --- | --- |
| Cold start (default) | Start a fresh local process, Kubernetes Pod or VM and wait for engine readiness. |
| [VM snapshot](docs/vm.md#snapshot-restore) | Set `startup.mode: snapshot` in YAML or pass `--vm-snapshot-dir=/existing/scratch/directory`. A new VM restores an initialized template captured before the first request. Previous SQL sessions end at shutdown. |

Optional [VM standby](docs/vm.md#automatic-standby) reduces resources before the idle deadline. A positive `startup.warmPool` keeps spare VMs running, prevents scale-to-zero and cannot be combined with standby.

**Time from zero VMs to the first complete SQL result.** The [DuckDB and Spark services](docs/engines/analytics.md#run-in-a-vm) open a database or session and execute `SELECT 1` before answering the readiness probe. The first request waits while the controller captures this state, then queries the current object. After idle shutdown, a new VM resumes the same initialized engine and reads the object again. Restarting the controller discards the template.

| Engine inside QEMU | Cold first result | VM state restore | Restored worker ready | Restored first result |
| --- | ---: | ---: | ---: | ---: |
| DuckDB 1.4.3 | 31.26 s | **189 ms** | 1.08 s | **2.32 s** |
| Spark 4.0.1, `local[2]` | 274.17 s | **1.22 s** | 2.27 s | **47.83 s** |

VM state restore runs from enabling incoming migration through QEMU reporting `running`. Worker readiness also includes gateway and VM launch, activation and resource checks. The first result includes the object read and query. These times overlap. Spark spent about 45 s after the object GET on the restored path.

These historical timings predate parallel TCG on incoming guests. The [phase breakdown and first capture cost](docs/engines/analytics.md#vm-time-to-first-result) come from QEMU TCG software emulation on a shared host with a three-row CSV in a local S3 fixture. Values are medians of three runs except for one cold Spark run. Use `make analytics-vm-test` to measure your host. [VM timing fields](docs/vm.md#startup-timing) work with any engine.

#### Live resizing and standby

For long-running jobs, add the following flags before the engine command to enable [active VM resizing](docs/vm.md#active-vm-resizing). A worker starts at its ceiling. These settings let it shrink from 4 CPUs and 2 GiB to a floor of 1 CPU and 1 GiB when the workload permits.

```bash
--runtime=vm --vm-auto-resize --vm-cpus=4 --vm-memory-mib=2048 \
  --vm-min-cpus=1 --vm-min-memory-mib=1024
```

Choose the floor for the engine's working set and possible bursts. To adapt CPUs alone, set the memory floor equal to the ceiling. Sampling and balloon recovery cannot guarantee that a sudden allocation will fit.

For a pool with bursts of work, enable [automatic VM standby](docs/vm.md#automatic-standby) with `--vm-standby-after=15s --vm-idle-cpus=1 --vm-idle-memory-mib=384 --idle-timeout=1m`. At the default ceiling the guest goes from **2 CPUs / 512 MiB → 1 CPU / 384 MiB → zero**. A task arriving during standby restores the same VM before dispatch.

Use `POST /v1/vms/{id}/resize` with the worker UID from `GET /v1/vms` to adjust online vCPUs and effective memory. The manual resize API requires an idle guest to reduce memory. Only the active policy can reclaim memory during work, with a fresh reserve check at each step.

#### Network forwarding and live migration

**During a planned move**, the client TCP connection stays open at the proxy. The gateway keeps its TCP forwards and outbound NAT mappings. QEMU pre-copies RAM to host B while A serves traffic, then pauses A to transfer the remaining pages, CPU registers and device state. The engine and Linux TCP sockets move with guest memory. The guest keeps its IP and MAC addresses.

[![Before migration the gateway forwards only to A. After the final state copy the controller switches both directions to B and resumes it. Idle shutdown later removes the guest and gateway while keeping the service URL.](docs/images/vm-network-migration.svg)](docs/images/vm-network-migration.svg)

**At cutover**, the [controller](internal/vmruntime/migrate.go) waits for QEMU to report A as `postmigrate` and B as `paused`. The [switch](internal/vm/network/switch.go) changes both directions between complete Ethernet frames and closes A's link. The controller resumes B, verifies it is running and retires A. The request can pause long enough to hit a client timeout. [Connection continuity](docs/vm.md#how-forwarding-survives-a-move) depends on the controller, gateway and active network path staying available.

**At zero**, the last idle worker drains, the engine exits and Linux powers off. The runtime closes the switch and gateway, frees the forwarded ports, drops NAT mappings and releases the node reservation. The service URL and any clean snapshot template remain available. The next request gets a fresh worker UID and gateway. Previous engine sessions end at shutdown.

With two VM hosts, use `POST /v1/vms/{id}/migrate` with the worker UID from `GET /v1/vms`. [Automatic placement and balancing](docs/vm.md#capacity-and-automatic-migration) require host budgets. Automatic moves require full RAM. An explicit move of a pressure-reduced busy VM requires a new reserve check. Direct VM port forwards bypass activity accounting and are incompatible with service pools, snapshots, automatic resizing and standby.

**Exercise all six capabilities together.** [`make sql-migration-test`](docs/testing.md#live-migration-during-sql) runs SQLite, DuckDB and Spark `local[2]` in separate VMs. Each engine initializes, scales to zero and wakes from a snapshot. During `SELECT sleep(12), 6*7`, the pressure policy reclaims memory and can reduce the online CPU count before a planned move. The test moves A → B and then B → A, checking the original TCP connection and a follow-up query each time. After another idle shutdown it restores a fresh worker and reads changed input. [Results and limits](docs/testing.md#observed-sql-moves) cover synchronous HTTP with a reachable gateway. Native database sessions and abrupt host loss need separate tests.

**Measure the pause with `make vm-migration-bench`.** Across [40 alternating moves](docs/testing.md#observed-migration-timings) on one shared TCG host, the median gap spanning the NIC switch fell from **210 to 183 ms**. QEMU reported **10.5 ms** of median source downtime in both groups. The worst optimized gap in that comparison was 395 ms. Every stream stayed connected. A separate seven-move run measured a 226 ms median gap across the switch.

The biggest delay came after the destination reported `running`. In 18 matched samples the next heartbeat took a median **96 ms** to reach the gateway and **0.45 ms** more to reach the client. The controller now reuses QMP connections through cutover and incoming multi-vCPU guests can translate code in parallel under TCG. Host scheduling varied between batches. KVM and separate physical hosts still need measurement.

**TCG live migration requires QEMU 9.0 or newer on the source.** Older TCG versions can [miss memory writes during pre-copy](docs/testing.md#live-migration-compatibility). A move from an unsupported source returns HTTP 409 before any target starts. The original worker keeps serving. This check applies only to live TCG moves.

**Test the VM lifecycle with `make vm-test`.** It drives CPU and memory pressure in a Linux guest, tests monitor loss and performs A → B → A migration with one open TCP connection and checks a concurrent object transfer. The default setup runs two separate node daemons on one Linux host using QEMU TCG. [External test hosts](docs/vm.md#verify-the-exact-connection) can use KVM. Migration can briefly delay requests. The controller and its per-worker gateway must remain reachable.

## Job API

Job operations apply to `command` and `http` pools. A `service` pool returns 409 for job operations and accepts ordinary HTTP on its own listener. Both modes support `GET /v1/pool` and the applicable VM routes.

The management API binds to `127.0.0.1:7070` by default. Set `STZ_API_TOKEN` to require `Authorization: Bearer <token>` on every endpoint except `GET /healthz`. A non-loopback listener requires this token. Use a trusted private network and provide TLS at the network boundary. A separate `STZ_WORKER_TOKEN` authenticates management traffic. The local runtime generates a worker token when unset.

| Operation | Response |
| --- | --- |
| `POST /v1/jobs` with `{"id":"hello","input":"inputs/hello.txt"}` | 202 after commit, 200 for a matching replay, 409 if the same ID names another input, 400 for invalid descriptors |
| `GET /v1/jobs?limit=50&after=ID` | Jobs in ID order and the next page cursor. Both query parameters are optional. |
| `POST /v1/jobs/{id}/cancel` with no body | Remove a queued job. Return 409 for running or completed work. |
| `POST /v1/jobs/{id}/retry` with `{"id":"new-id"}` | Retry failed or canceled work as a new job. Repeating the same retry ID is idempotent. |
| `GET /v1/events?job=ID&limit=50` | Latest job transitions, optionally filtered by job ID. |
| `GET /v1/jobs/{id}` | Job state, attempt count, worker and attempt IDs when assigned, and the published `result` or failure reason |
| `GET /v1/pool` | Revision, demand, workers, free slots, blocked reason, observation time and launch failures |
| `GET /v1/template` (VM runtime) | Snapshot state, size and fallback reason, even at zero workers |
| `GET /v1/vms` (VM runtime) | Worker UID, host, startup path and timing, snapshot size, last completed migration, ceiling, operation, standby and optional pressure measurements |
| `GET /healthz` | 200 when the HTTP server is running |

Job IDs match `[A-Za-z0-9][A-Za-z0-9_-]{0,63}`. Submit a relative key under `inputs/` in the configured bucket. The [wire types and validation](internal/protocol) define the permitted characters. Descriptors are limited to 64 KiB. A queued job may be canceled. Otherwise jobs move from `queued` to `running` and then to `succeeded`, `failed` or back to `queued` for a retry.

## Engine contract

**HTTP service.** Use `--adapter=service --endpoint=127.0.0.1:8080` for an ordinary HTTP application. The engine owns its routes and payloads. Work must finish with the response. HTTP 202, protocol upgrades, tunnels, detached work and durable sessions are unsupported. Use a synchronous adapter for engines with independent background tasks.

**Command.** Use `--adapter=command` for a foreground program. Each assignment starts a fresh process. The [adapter](internal/commandadapter/README.md) streams one input to stdin and stores stdout after a successful exit. Each object is limited to 5 GiB. Size temporary space for concurrent outputs. A VM snapshot warms the adapter and guest, while the command still starts per job. Use stderr for logs.

**HTTP job (default).** Pass the engine command and arguments after `--`. The supervisor executes the argument vector directly and sets `STZ_ENGINE_ADDR` to an allocated loopback address. The child must bind that address and accept these operations. Configure the paths with `--ready-path`, `--work-path` and `--drain-path`.

| Engine endpoint | Required behavior |
| --- | --- |
| `GET /ready` | Return 200 when the process can accept work. |
| `POST /work` | Read one task descriptor, durably create its output and return 200 with the exact assigned key and byte count. Include a nonnegative integer `bytes`, even for empty output. Keep the call open until work finishes. |
| Optional drain hook | On repeated POSTs, fence private work and return 200 with `{"fenced":true,"active":0}` only when safe to stop. |

A task and its matching response look like this.

```json
{
  "id": "hello",
  "attempt": "0123456789abcdef01234567",
  "input": "inputs/hello.txt",
  "output": "results/hello/0123456789abcdef01234567/data"
}
```

```json
{"output":"results/hello/0123456789abcdef01234567/data","bytes":14}
```

Every assignment must pass through `compute_ctl`. A request that only starts background work needs a synchronous adapter that waits for completion. For HTTP jobs, a 202 or a lost engine connection leaves activity unknown and closes admission. Built-in job workers advertise their drain hook. For a custom engine without one, [verify completion before manual recovery](docs/usage.md#recover-unknown-activity). The engine must also handle SIGTERM and tolerate re-execution.

## Design

### 1. Observe demand outside the worker

For a service, the [proxy](internal/proxy) places requests in a bounded in-memory [FIFO](internal/endpoint). Waiters share startup capacity. When the proxy detects cancellation before admission, it withdraws demand. An unread HTTP request body can delay disconnect detection. Each lease holds a worker slot through the response, including streaming. Idle HTTP keep-alive connections hold no capacity.

[The API](internal/api) commits the submission to a [bbolt FIFO](internal/jobs) before acknowledging it. A new commit sends a nonblocking wake signal. The [scheduler](internal/pool/run.go) combines bursts for up to 5 ms and reads the queue again. A startup scan and periodic reconciliation recover missed notifications. One controller holds the database lock. This queue stays online at zero. Keep its volume on a filesystem that supports file locks and durable writes.

### 2. Choose a target and reserve capacity

[The policy](internal/scaling) computes `min(maxWorkers, ceil((queued + running) / slots) + warmWorkers)`. With seven waiting tasks, three active leases and two slots per worker, the target before applying the cap is five with no reserve or six with one spare. Starting workers reserve capacity. After the startup timeout (one minute by default), an unready worker with no active work stops counting toward available capacity. It still counts against the hard limit until its runtime UID disappears.

### 3. Start a worker

[The pool](internal/pool) reconciles inventory through [three runtime operations](internal/runtime/runtime.go) for listing, creating and deleting workers. [Creation](internal/pool/launch.go) runs one request at a time and rechecks demand between launches. Retries reuse the same ID. A lost reply keeps the launch visible until a subsequent successful inventory read. The controller checks retained Kubernetes Pods against the worker command, arguments and CPU and memory settings before queue recovery. The [local runtime](internal/localruntime) starts a process and tracks its exit. The [Kubernetes runtime](internal/kuberuntime) starts a standalone Pod with `restartPolicy: Never`, a fixed CPU and memory allocation and `/compute_ctl` as PID 1. The [VM runtime](internal/vmruntime) uses a [node agent](cmd/vm-node) or a local QEMU process. On cold boot, [Linux PID 1](cmd/vm-init) configures networking and starts `compute_ctl`. On [snapshot restore](internal/vmruntime/template.go) the guest resumes before admission, updates its wall clock and binds both control endpoints to the new worker ID. The scheduler verifies identity and capacity before making a claim.

### 4. Launch and supervise the engine

[The supervisor](internal/supervisor) starts the child in its own process group, probes it and reaps it on exit. Only `GET /readyz` is public to the kubelet. [The controller client](internal/workerclient) authenticates each management request with the worker token and `X-Worker-ID`. The supervisor rejects a request for another instance.

### 5. Dispatch work and publish results

For a service, the proxy streams the request via `compute_ctl` to the engine. The supervisor tracks actual execution even after a downstream disconnect. Requests carry no job IDs. A failed response can have an unknown outcome and the caller decides whether another request is appropriate.

For a job pool, the dispatcher claims a task transactionally and sends its descriptor via `POST /work`. The HTTP engine or command adapter accesses storage directly. The lease stays active until a matching attempt commits. Readers must follow `GET /v1/jobs/{id}` and its `result.output`.

Jobs have a **bounded number of dispatch attempts**. The [queue](internal/jobs/store.go) records a claim before the network call. A crash at that point can spend the last attempt without executing the engine. A lost reply can cause repeated execution. A restart recovers outstanding leases within the attempt limit. Transport errors, HTTP 408, 409, 429 and 5xx responses can retry. Other 4xx responses fail the job. Each attempt gets a unique output key. The example S3 engine lets the controller retry from a new input stream because the original stream cannot be rewound. The queue commits at most one successful result pointer per job ID. External side effects must tolerate retries. Unpublished objects can remain after interruption and need a separate retention policy.

### 6. Observe load

The [pool loop](internal/pool/run.go) owns worker state. Inventory reads, placement, retirement and job calls return results to it asynchronously. [Status probes](internal/pool/probe.go) share a 5 ms collection window. A late reply wakes the loop and can be used once if the worker and runtime state still match. Healthy workers can take work while a peer is slow. A blocked inventory read still delays new assignments. Failed launches back off for 0.5 to 30 seconds. The controller polls `GET /status` for identity, phase, slot count and active work. It counts its own outstanding claims and each worker's active calls conservatively. `GET /metrics` exposes activity and available cgroup v2 counters for diagnostics. CPU utilization alone cannot prove idleness. During VM maintenance the controller keeps existing leases and skips new assignments. A separate QMP channel handles memory and migration, while the guest agent confirms the number of CPUs online.

With `--vm-auto-resize`, a [per-VM sampler](internal/vmruntime/pressure.go) combines accepted work, Linux CPU time, available and free memory, reclaim events and actual balloon size. The [policy](internal/scaling/pressure) sees only measurements and time. It discards stale history, waits out hotplug transients and gives memory relief priority over CPU adjustments. The [actuator](internal/vmruntime/active_resize.go) pauses new admissions, checks that the same work is still running, then verifies the result. A failed memory reduction triggers an attempt to restore full RAM.

[Standby](internal/vmruntime/standby.go) is an optional runtime capability. After dispatch to full-size workers, any remaining queue can wake just enough reduced workers to cover the missing slots. The pool waits for a new inventory sample showing full capacity. A VM reduced during active work follows the same restore rule even with standby disabled. Both sizes count toward the hard worker limit. Resize and migration run outside the scheduling loop.

Defaults are four workers, zero warm spares, one slot per worker, a one-second reconciliation interval, a one-minute idle interval, three attempts and a 30-minute engine timeout. Run `bin/scaletozero --help` for all settings.

### 7. Drain, stop and wake again

An idle candidate needs fresh activity of zero, no outstanding claim and an empty queue for the configured interval. The controller stops assigning work, then calls `POST /drain`. A 204 permits `POST /terminate`, which checks the gate again before signaling the engine. Busy or unknown activity blocks automatic shutdown. Once termination is acknowledged the controller watches runtime inventory for exit and removes the worker with an identity check. New arrivals can use other capacity while slow drain hooks run. A stalled launch with confirmed zero activity is retired after the startup timeout, even if demand has disappeared. The runtime can also withdraw an unstarted Pod or a never-dispatched VM without direct forwards. It must independently verify that no work could have reached the worker. This rule also applies after a controller restart.

## Validation

See the [test matrix](docs/testing.md) and [VM network lifecycle](docs/vm.md#how-forwarding-survives-a-move) for the checks behind each runtime.
