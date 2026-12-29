# Testing ScaleToZero

[Architecture](../README.md#design) · [VM migration](vm.md) · [Kubernetes deployment](../internal/kuberuntime/README.md) · [DuckDB and Spark examples](engines/analytics.md)

**Start with `make check` on Linux.** It runs vet, Go tests with the race detector and seven real-process suites, plus offline image packaging tests. The SQLite example needs the Python standard library with sqlite3 support. The Kubernetes API, Docker and kind targets are independent so a missing cluster cannot silently turn a cluster check into a pass.

## Test commands

| Command | Dependencies | Evidence |
| --- | --- | --- |
| `make test` | Go 1.24+ | Policy, leases, API, supervisor, client, local processes, Pod construction and object operations |
| `make race` | Go, cgo and a C compiler | Shared-state safety for concurrent submissions, admissions, completions, drain and teardown |
| `make coverage` | Go | Cross-package statement coverage in `coverage.out`, including packages exercised by command tests |
| `make e2e` | Go, Python 3.9+, Linux procfs and file leases in the temporary directory or `/dev/shm` | Process cleanup, controller crashes, storage faults, multi-slot dispatch, custom engines, drain and scale-to-zero |
| [`make zero-cycle-test`](#repeated-wake-and-release) | Linux procfs, Go and Python with SQLite | Repeatedly wake a local service, check the SQL result and verify worker, listener and file descriptor cleanup. |
| `make analytics-test` | [Python dependencies and Java 17 or 21](engines/analytics.md) | Real DuckDB and local Spark queries over a loopback S3 fixture, changed objects across wakes, error recovery and process cleanup |
| `make analytics-vm-test` | [Analytics environment](engines/analytics.md#run-in-a-vm), Docker, ldd and the VM tools below | Compare cold boot, template creation and repeated restores through the complete first SQL result. Reject cold fallback, stale data and engine restarts. |
| [`make sql-migration-test`](#live-migration-during-sql) | Analytics VM tools, Python with SQLite and NumPy for the DuckDB UDF | Capture and restore initialized SQLite, DuckDB and Spark. Resize and move each guest twice during SQL on one client socket, then wake again with changed input. |
| `make integration` | Kubernetes 1.31 [envtest](https://book.kubebuilder.io/reference/envtest) binaries in `KUBEBUILDER_ASSETS` | Actual API server validation, conflicting resource versions, stable worker identity, unschedulable Pods, replacement after failure, eviction and UID-fenced deletion |
| `make smoke` | Docker, curl, GNU timeout and a CA bundle | A read-only, non-root container with the supervisor as PID 1 exits through both API drain and SIGTERM |
| `make vm-test` | x86-64 Linux, kernel build tools, QEMU 9+ with libslirp for TCG and a C compiler | Two mTLS daemons, active resizing, monitor loss, automatic standby, scale-to-zero, template capture and restore, warm capacity, host loss, migration rollback, TCP continuity, object integrity, lease isolation and network cleanup |
| `make oci-test` | VM tools, Docker, system Python 3 and ldd | Build an offline amd64 image, export it, verify Python and S3 jobs plus a live HTTP service across two wakes |
| `make vm-bench` | Same VM tools as above | Five cold boots and five snapshot restores from zero, plus a separate warm-pool run |
| `make vm-migration-bench` | Same VM tools as above | Seven live moves with a single HTTP response. Compare the largest application message gap with source downtime and total move time. |
| `make kind` | Go, Docker, Python 3, ldd, kind 0.27, kubectl 1.31, jq, GNU timeout, OpenSSL and curl with AWS SigV4 | A control plane, two workers, scheduler, kubelet, PVC recovery, Pod eviction, MinIO and two HTTP service wakes |

The [Linux CI workflow](../.github/workflows/test.yml) shows how to download and verify envtest. It runs the local, API server and container checks. The [kind workflow](../.github/workflows/kind.yml) runs the cluster lifecycle separately. The default Docker build expects the system trust bundle at `/etc/ssl/certs/ca-certificates.crt`. Override `CA_BUNDLE` if needed.

To measure Go coverage across both integration tags, build the guest and supply the path to the Kubernetes test binaries. The shell and Python suites exercise separate processes and are reported separately.

```bash
make vm vm-test-initrd
export KUBEBUILDER_ASSETS="${KUBEBUILDER_ASSETS:-$HOME/.local/opt/scaletozero/envtest-1.31.0}"
go test -p 1 -count=1 -race -tags='vmtest integration' -timeout=10m \
  -coverpkg=./... -coverprofile=coverage.out ./...
go tool cover -func=coverage.out | tail -1
```

## User workflows

- [HTTP services](../tests/service_e2e.py) run ordinary HTTP programs through the application listener. Keep a single client TCP socket through two SQLite queries and confirm that both the supervisor and the engine change between them. Check simultaneous arrivals, queue limits, disconnects before and after admission, readiness probe cleanup, execution timeouts, failed requests and repeated wake from zero. [Engine recovery](../tests/engine_e2e.py) also checks canceled startup and both automatic and operator-confirmed drain.
- [Analytics](../tests/analytics_e2e.py) starts each [example engine](engines/analytics.md) against a local S3-compatible test endpoint. Change the source CSV after the first scale-to-zero and verify that the next query sees the new data.
- [VM analytics](../tests/analytics_vm.py) boots both engines inside QEMU. At each wake, check the launch path, VM UID, engine initialization marker, object read count and aggregation. After idle expiry, verify empty VM inventory, a stable endpoint and, in snapshot mode, the retained template size. See [time to the first query result](engines/analytics.md#vm-time-to-first-result) for the measurement boundary and individual trials.
- [VM services](../cmd/scaletozero/service_vm_test.go) keep a streaming query open across resizing and a live move, drain to zero and query the same endpoint after snapshot restore. Separate tests check [capacity and automatic relocation](../internal/vmruntime/balance_live_test.go) and [early memory recovery](../internal/vmruntime/alert_live_test.go).
- [CLI lifecycle](../tests/cli_e2e.py) starts in a new directory. Run the demo, check a nested YAML file, reject missing artifacts and invalid runtime flags, start a managed or foreground pool on an ephemeral port, inspect its address and verify cancellation, pagination, event history, wait timeouts, retries, shutdown and restart.
- [Command lifecycle](../tests/command_e2e.py) verifies byte streams, literal arguments, per-attempt context, concurrent work, timeout cleanup and publication after successful exit only. Switch the engine or edit a script with unfinished tasks and require rejection before recovery. Restore the original code and finish the jobs.
- [Database regression tests](../internal/jobs/management_test.go) race cancellation with claim, exercise holes in the FIFO and validate revision adoption with old queue files. [Pool diagnostics](../internal/pool/diagnostics_test.go) cover launch retry deadlines, stale observations and unavailable workers.
- [Image packing](../tests/oci_pack.py) checks guest files and unsupported layouts. [OCI and VM](../tests/oci_vm.py) uses `stz doctor`, `up` and `submit` with a copy of the [VM example](../examples/vm.yaml). It checks Python output against the S3 fixture, verifies that `stz status` reports a ready snapshot at zero workers and confirms that a new VM restores the snapshot. Run `make oci-test` separately from CPU-sensitive benchmarks.
- [Kubernetes wrapper tests](../internal/kuberuntime/wrapper_test.go) inspect application and init containers. Envtest also checks that the real API server accepts the spec. [The Docker test](../tests/oci_container.py) installs the wrapper on a shared volume and executes an unmodified Python image with that mount. Pod execution still requires a cluster.

## Repeated wake and release

```bash
make zero-cycle-test
make zero-cycle-test ZERO_CYCLES=1000
```

The [local SQLite test](../tests/zero_cycles.py) runs ten cycles by default. Each cycle sends HTTP headers and holds the body until the supervisor and the engine are both listening. It checks a different sum on each request, waits for `stz wait --zero` and inspects Linux procfs. Both worker processes and their listening socket inodes must disappear. The original management and application listeners must survive every cycle and disappear after `stz down`.

One Linux run completed 1,000 cycles in 580.16 s, with no additional descriptors left at zero. The run used a 50 ms idle timeout. The duration includes process inspection, CLI calls and concurrent VM tests, so it does not measure wake latency.

The test checks descriptor targets and their counts against the initial controller state. A CLI connection can expire, so an unchanged descriptor count alone could hide a leak. The test allows ordinary asynchronous closes to finish. Its scope is the local controller and its workers on Linux.

The [service suite](../tests/service_e2e.py) also occupies the first allocated port before the engine binds it. The controller must replace the failed worker before the pending request expires. Only the replacement may record the request. Separate checks cover the opposite case, where a request has reached the engine and a lost response must never trigger a replay.

## Guest memory and node capacity

[`TestVMReclaimAndReservation`](../cmd/scaletozero/reservation_live_test.go) runs under `make vm-test`. The node has room for one worker at 2 vCPUs and 512 MiB. The test checks the live guest size, the QEMU process and the node budget independently. One run with QEMU 10.0.13 TCG and the Go race detector produced these observations.

| Phase | Guest memory | QEMU RSS | Reserved memory | Available worker slots |
| --- | ---: | ---: | ---: | ---: |
| Touch 244 MiB | 512 MiB | 464,752 KiB | 512 MiB | 0 |
| Unmap the working set | 512 MiB | 464,772 KiB | 512 MiB | 0 |
| Automatic balloon adjustment during the same job | 480 MiB | 305,572 KiB | 512 MiB | 0 |
| Idle shutdown | No VM | Process gone | 0 MiB | 1 |
| Next job on the same node, new UID | 512 MiB | Unmeasured | 512 MiB | 0 |

QEMU RSS includes emulator overhead. Guest free-page reporting and asynchronous host reclamation also affect it. The observed drop cannot be attributed solely to the 32 MiB balloon change. The test asserts the effective size and [admission budget](vm.md#capacity-and-automatic-migration), records RSS and verifies a second complete shutdown. The [active pressure suite](../cmd/scaletozero/pressure_test.go) separately drives load back up.

## The local lifecycle

[The process test](../tests/local_e2e.py) starts the binaries in an isolated Linux session with a temporary job database and object directory. Only the controller decides when to start or stop workers. The test checks the controller snapshot and inspects the process table, including the wrapper and child separately.

| Transition | Stimulus and assertion |
| --- | --- |
| 0 → 1 | Submit A eight times concurrently. Expect one 202 and seven 200 responses. Hold an exclusive lease on its input file until the engine reaches the read. |
| 1 → 2 | Submit B while A is blocked. Each worker has one slot. Observe two supervisors and two engines. |
| 2 → 1 | Verify B's output and wait past the idle deadline. B's processes disappear. A keeps its original worker and attempt despite negligible CPU use. |
| 1 → 0 | Release A's input. Read the committed output and wait until both remaining processes disappear. |
| 0 → 1 → 0 | Submit C and require new process identities, the expected bytes and full cleanup. |

Additional scenarios kill a running engine and require a second attempt on a replacement, reject a missing object without retry, shut down with a live worker and confirm that a completed job survives controller restart.

### Recovery and admission

[Recovery tests](../tests/recovery_e2e.py) use an HTTP object store fixture to pause requests at storage boundaries. [Custom engine tests](../tests/engine_e2e.py) start a separate Python engine through the normal supervisor and override all three engine paths.

| Scenario | Evidence |
| --- | --- |
| Controller killed after PUT, before acknowledgement | Reopen the same database with the old engine still alive. Serve queued work first, retry the interrupted job under a different key and reject a conflicting submission. The old completion cannot change the new claim. |
| S3 failures | A transient 503 and a conditional write collision each cause a fresh upload. Preserve the existing object on 412. Three consecutive 503s produce a persistent failed job with no published output. |
| Nine jobs and four total slots | Hold two tasks on each of two workers. Release one slot at a time and check FIFO assignment, worker limits and every output byte. |
| Arrival during drain | Signal the supervisor while its engine is waiting for an upload response. Even with a spare slot the next task waits for the old processes to exit. |
| Custom readiness and authentication | Fail two readiness probes without spending an attempt. Reject missing API credentials and keep controller credentials and private headers out of the engine. |
| HTTP 202 or execution timeout | Keep private work active. Refuse both a busy and an unfenced drain reply. Confirm the hook again on termination. Only the replacement attempt can publish a result. |
| Single request canceled before readiness | Retire a worker that never became ready and verify that no process remains. |
| Lost reply from a job engine without a drain hook | Keep unknown activity fenced. Reject an unverified recovery, confirm a completed job explicitly and release the worker. |
| Built-in job engine timeout | Discover the drain hook on readiness and recover without operator intervention. |

## What each boundary protects

See the [design review](architecture-review.md) for assumptions, counterexamples and limits of the evidence.

- [Runtime I/O tests](../internal/pool/io_test.go) stall listing, creation, deletion and withdrawal through shutdown. The first result must commit in every case. While listing is blocked, a second claim must wait. In the other cases a healthy peer must accept it. Late probes lose authority after a UID, address or maintenance change or an inventory error.
- [Wire result tests](../internal/protocol/result_test.go) distinguish zero output bytes from missing, null and negative counts. [Claim recovery](../internal/jobs/store_test.go) includes a crash after the durable claim and before the first dispatch.
- [Scaling](../internal/scaling/policy_test.go) and [pool tests](../internal/pool/controller_test.go) advance observation times explicitly. They cover lost samples, a full pool, slow startup, an ambiguous create, a failed drain, arrivals during drain, delayed removal, lost workers and leases that protect result commits.
- [Event tests](../internal/pool/run_test.go) use long regular intervals to distinguish notifications from polling. They cover bursts, retries, recovered jobs, free slots, runtime changes and timer backoff. [Warm reserve tests](../internal/pool/warm_test.go) check startup with an empty queue, replenishment, scale-in and replacement of lost workers.
- [Endpoint tests](../internal/endpoint/manager_test.go) race cancellation against assignment and check FIFO limits. [Dispatch tests](../internal/pool/service_test.go) hold a drain hook open and withdraw all callers during the first launch in a burst. [Proxy tests](../internal/proxy/http_test.go) check failed admission, upgrades and an unresponsive upstream. [Service tests](../internal/supervisor/service_test.go) stream requests through both HTTP hops.
- [Queue tests](../internal/jobs/store_test.go) reopen bbolt with unresolved claims, reject stale completions, preserve FIFO ordering and enforce retry limits.
- [Supervisor tests](../internal/supervisor/http_test.go) exercise authenticated requests, readiness, admission gates and unknown activity. [CLI tests](../cmd/compute_ctl/main_test.go) run real child processes and verify signals and exit behavior.
- [S3 protocol tests](../internal/objectworker/s3_test.go) use local HTTP fixtures to check signed requests, conditional writes and streaming under backpressure. The kind suite checks the stored bytes against MinIO.
- [Fake Kubernetes client tests](../internal/kuberuntime/runtime_test.go) examine Pod configuration, isolation and ownership. [Envtest](../internal/kuberuntime/envtest_test.go) starts a real API server and etcd. The reconciler keeps three jobs queued behind two pending Pods. The test marks a Pod unschedulable, then failed, and submits a UID-conditional eviction for another Pod. The controller preserves the unrelated UID on each replacement. Test recovery after restart, a lost Create reply and changed launch arguments or resources on a retained Pod. Envtest has no scheduler or kubelet, so it cannot demonstrate Pod execution.

## Wake latency

[The wake benchmark](../cmd/scaletozero/wake_vm_test.go) measures a real job from zero running VMs. The controller, queue and object store remain available. Both modes use event-driven dispatch. Each mode starts its own controller and database, runs one setup job, then waits for the VM inventory to empty before each timed submission. Neither group enables extra port forwards.

- **First GET** starts immediately before `POST /v1/jobs` and ends when the local S3-compatible fixture receives the engine's first object read through the VM gateway. This includes enqueueing, VM provisioning, activation, admission and the start of useful work.
- **Success** uses the same start time and ends when the job API reports the committed result, polled at 1 ms intervals after the read. The test requires one attempt, one GET and one conditional PUT of `TEST` for the four-byte input `test`. It checks the result key, a fresh worker ID and UID, the startup path and the guest's CPU and memory. Shutdown time is excluded.

The benchmark also logs [startup phases](vm.md#startup-timing) in microseconds, checks that template capture and restore are reported on the correct path and verifies that dispatch follows activation. For a complete SQL request including the object scan, see the [DuckDB and Spark measurements](engines/analytics.md#vm-time-to-first-result).

### Reproduce

Use the [VM prerequisites](vm.md#build-the-guest) on an x86-64 Linux host. `make vm-test` runs a single functional trial per mode by default. The benchmark below runs without coverage or the race detector. Each run reports its setup time, individual trials, medians, image size and a separate warm-pool observation.

```bash
make vm-bench
STZ_WAKE_TRIALS=10 make vm-bench
STZ_TEST_ACCEL=kvm make vm-bench  # requires a compatible host with /dev/kvm
```

### Observed results

These measurements predate the incoming guest change in `1c0f788`. The [current launcher](../internal/vm/node/local.go) uses single-threaded TCG for cold boots and parallel TCG for multi-vCPU incoming guests, including snapshot restores. A fresh run measures both effects together.

On one shared Linux host with an AMD EPYC 9V74 and a four-core CPU quota, we ran QEMU 10.0.13 with single-threaded TCG software emulation, Linux 6.12.60 in the guest and Go 1.24.3. Both groups used the same local VM runtime, initramfs, `compute_ctl` and `object-worker`. Each guest had 2 vCPUs and 512 MiB RAM. We allowed one worker, one slot, a 1 s reconciliation interval and a 1.5 s idle timeout. Standby, active resizing and the warm reserve were off. We ran the cold group first and the snapshot group second, allowing normal host page caching.

**Times in milliseconds.** Median time to first GET fell by 79.6% in this run. Other tests shared the host during part of the cold group. These small samples cannot predict KVM or multi-host latency.

| Trial | Cold GET | Snapshot GET | Cold success | Snapshot success |
| --- | ---: | ---: | ---: | ---: |
| 1 | 4259.35 | 1390.54 | 4347.10 | 1476.34 |
| 2 | 4833.51 | 990.80 | 4900.96 | 1064.83 |
| 3 | 3944.72 | 769.80 | 4037.07 | 821.55 |
| 4 | 3792.15 | 789.07 | 3886.53 | 838.66 |
| 5 | 3936.98 | 805.89 | 3986.27 | 864.94 |
| **Median** | 3944.72 | 805.89 | 4037.07 | 864.94 |

**Snapshot stages.** The median VM state restore took 90.57 ms. From gateway creation, the worker passed all checks in 658.89 ms and received its first dispatch reservation in 686.55 ms (medians). These milestones overlap.

**First use.** The excluded cold setup job took 3201.72 ms to first GET and 3265.82 ms to success. The first snapshot-enabled job built a 67,808,352-byte template and took 3729.23 ms to first GET and 3790.63 ms to success. Both setup jobs include host startup effects. The two single observations cannot isolate the cost of capturing a template. The template lives until controller shutdown or a template failure.

**Warm reserve.** With one VM already ready, a separate submission reached its first GET in 97.85 ms (one sample). This keeps idle compute allocated. The test sets the periodic interval to one minute, blocks the first read, verifies replacement capacity within the two-worker limit, then releases the job and checks that the pool returns to one VM and closes the surplus forward.

## Live migration compatibility

A previous build running QEMU 8.1.5 under TCG reproduced a guest kernel panic after five RAM dirty bitmap synchronizations. In a separate diagnostic run, we held the source in `postmigrate` and the target in `paused` before the NIC switch. We compared 4 KiB guest physical pages from 1 MiB up to 512 MiB with QMP `pmemsave`. With a 1 GiB/s limit and a 2 ms downtime target, 33 of 130,816 pages differed on 8.1.5 after seven synchronizations. On 10.0.13, all pages matched after five synchronizations. The dump runs are excluded from the latency samples.

This matches the [upstream TCG dirty tracking fix](https://github.com/qemu/qemu/commit/03bfc2188f061aa8381403f9280555f4e22c35a2) in QEMU 9.0. A cached writable translation could survive a dirty bitmap reset, allowing a later write to escape pre-copy. The number of rounds alone cannot identify a safe migration. Six additional stress moves with QEMU 10.0.13 and the diagnostic bandwidth and downtime settings completed with 4–31 synchronizations per move and one uninterrupted response.

On a machine with an older QEMU available, run the [compatibility test](../cmd/scaletozero/legacy_vm_test.go) after `make vm`. It boots the old emulator, holds an object transfer open, expects HTTP 409 and checks that the original worker completes it once and scales to zero.

```bash
STZ_TEST_LEGACY_QEMU=/path/to/qemu-8-system-x86_64 \
  go test -count=1 -tags vmtest -run '^TestVMLegacyTCGRejected$' ./cmd/scaletozero
```

## Live migration during SQL

Use the [analytics VM prerequisites](engines/analytics.md#run-in-a-vm) with QEMU 9+ for TCG. The full run needs Python 3.10–3.12 with SQLite, Java 17 or 21, Docker, a C compiler and the VM build tools. The DuckDB test adds NumPy for Python scalar functions. The example service and its regular image have no such dependency.

```bash
python3 -m pip install -r examples/analytics/requirements.txt numpy==2.2.6
make sql-migration-test
```

For a single engine use `make sql-migration-test SQL_ENGINE=sqlite`, `SQL_ENGINE=duckdb` or `SQL_ENGINE=spark`. SQLite needs only the Python standard library in the guest. The runner builds and removes an image per engine. To reuse packed test guests, set `SQL_IMAGE_DIR` to a directory containing `<engine>.cpio.gz` built with [`analytics_image.py --migration`](../tests/analytics_image.py) and `stz image build`. The ordinary DuckDB example image lacks NumPy. Each Go test runs with the race detector and a 30-minute timeout. Spark can take several minutes under TCG.

The [test client](../cmd/scaletozero/sql_migration_test.go) opens one raw TCP socket to the public HTTP endpoint, with no reconnection or HTTP retries. The [guest fixture](../tests/sql_migration.py) registers a scalar function in each real SQL engine. The runtime, proxy and supervisor have no SQL hooks.

1. Initialize the engine with `SELECT 1` before opening its HTTP listener. Capture a template before serving the first request. Read the value 10 from a small HTTP fixture, add 3 in SQL and require 13. Wait for zero VMs.
2. Change the input to 40 and require 43 on restore. Check for one new read, a fresh worker ID and UID, an unchanged initialization marker, a reset query count and `startup=snapshot`. Cold fallback fails the test.
3. Run `SELECT sleep(12), 6*7`. Only the SQL function can signal entry. Hold its outbound HTTP call open. Wait beyond the three-second idle timeout and check that the request remains active. Require a new verified pressure adjustment during this query and a 64 MiB memory reduction. Record the online CPU count.
4. Request a move A → B. Verify the same VM UID on B and check both resource measurements against the source before releasing the function. Require `[0, 42]` and then `43` from `SELECT 40+3` on the original socket. A repeated function entry or a gap in the query counter fails the test.
5. Repeat the long query and move B → A. Wait for zero, change the input to 50, restore the original clean template, require 53 and wait for zero again.

A blocked function does not imply low CPU usage across the guest. In one DuckDB trial an assertion demanding one CPU timed out. The last sample showed 57% busy, two online CPUs, 960 MiB of effective memory and no OOM kills. The [policy](../internal/scaling/pressure/policy.go) requires sustained utilization at or below 30% before reducing CPU. The SQL test checks continuity at the measured size. [`TestActivePressure`](../cmd/scaletozero/pressure_test.go) uses a controlled workload to require both CPU reduction and growth.

The function waits at least 12 seconds and extends the wait to cover resizing and migration. The query round trip includes preparation and this wait. Use the [heartbeat benchmark](#live-migration-latency) to measure the client-visible pause. This test uses a mutable HTTP input. The [analytics VM suite](engines/analytics.md#run-in-a-vm) exercises S3 separately. Coverage is limited to synchronous HTTP and local Spark.

By default two node daemons run on one host. For local KVM use `STZ_TEST_ACCEL=kvm make sql-migration-test SQL_ENGINE=sqlite` on a KVM host. For a pair of lab machines, prepare one migration image and install the same kernel and guest on both nodes. For example, after installing the Python dependencies above, run the following on the build host.

```bash
make build vm-kernel
python3 -B tests/analytics_image.py --migration duckdb stz-sql:duckdb
bin/stz image build --image stz-sql:duckdb --output bin/vm/duckdb.cpio.gz
```

[Register two hosts](vm.md#register-two-migration-hosts) named `a` (initial) and `b`, each with `--initrd=bin/vm/duckdb.cpio.gz`. Use ordered placement. Each daemon chooses its accelerator. The test creates and removes VMs on these nodes. Run the following on the controller host, which also runs the gateway and the HTTP input fixture.

```bash
make sql-migration-test SQL_ENGINE=duckdb SQL_HOSTS=/path/to/hosts.json
```

`SQL_HOSTS` requires a single `SQL_ENGINE` and excludes `SQL_IMAGE_DIR`. Both nodes need the guest for that engine. The heartbeat benchmark uses a different guest.

### Observed SQL moves

All three engines returned `13`, `43` and `53` at the three wakes, each time with a different VM UID. Each engine kept one client connection through both restores and both moves. Each long query entered the function once and returned `[0, 42]`. All six follow-up queries returned `43`. The final VM inventory was empty in each case.

| Engine | Move | Online CPUs | Migration total | QEMU source downtime | Long query round trip |
| --- | --- | ---: | ---: | ---: | ---: |
| SQLite 3.53.1 | A → B | 1 | 3.522 s | 30 ms | 13.954 s |
| SQLite 3.53.1 | B → A | 1 | 3.410 s | 9 ms | 15.099 s |
| DuckDB 1.4.3 | A → B | 2 | 8.029 s | 12 ms | 18.827 s |
| DuckDB 1.4.3 | B → A | 2 | 7.409 s | 12 ms | 14.728 s |
| Spark 4.0.1 | A → B | 1 | 36.070 s | 19 ms | 110.522 s |
| Spark 4.0.1 | B → A | 1 | 37.224 s | 34 ms | 53.180 s |

These single observations used QEMU 10.0.13 TCG on one shared Linux host with the Go race detector enabled. Other tests ran concurrently. DuckDB used the explicit `SQL_HOSTS` path with two daemons on that same host. The guests used Python 3.12 and Spark ran on OpenJDK 21. The initial size was 2 vCPUs and 1,024 MiB for SQLite and DuckDB, or 4,096 MiB for Spark. Every move preserved the observed CPU count and the reduced memory size of 960 MiB or 4,032 MiB respectively.

The round trip includes SQL execution, waiting for the pressure policy and the test gate. The first long Spark query can also include Python worker startup. The downtime column measures QEMU's source pause. For client-side gaps see the [streaming measurements](#live-migration-latency). This run gives no measurements for KVM, separate physical machines or loss of a host.

These same runs measured elapsed time from the client starting the request through the complete SQL response at each wake. The first column of times includes engine startup and template capture. The later columns include restore, activation, a new HTTP input read and query execution. For a cold-start comparison using S3 data see the [separate analytics benchmark](engines/analytics.md#vm-time-to-first-result).

| Engine | First request with capture | First restore | Restore after both moves |
| --- | ---: | ---: | ---: |
| SQLite | 26.352 s | 3.676 s | 2.826 s |
| DuckDB | 52.536 s | 5.247 s | 5.574 s |
| Spark | 563.269 s | 24.771 s | 19.980 s |

Two temporary SQLite controls verified the assertions. Replacing the long expression with `SELECT 0, 6*7` produced the expected row but failed the entry check. Calling the function twice in one statement failed the duplicate check.

## Live migration latency

The [migration benchmark](../cmd/scaletozero/migration_vm_test.go) opens one streaming HTTP response through the public service endpoint. The guest flushes a numbered message every 10 ms. Before each move the client records the largest gap over 100 intervals. It then measures the largest interval spanning the migration API call, including the first complete interval after the response. All gaps use the receiving client's monotonic clock. The test verifies consecutive messages through the final count, a single invocation, an unchanged VM UID, alternating hosts and eventual scale-to-zero.

```bash
make vm-migration-bench
STZ_MIGRATION_TRIALS=10 make vm-migration-bench
STZ_TEST_ACCEL=kvm make vm-migration-bench
```

By default two independent node daemons run on one machine with TCG. The KVM variant requires a host with access to `/dev/kvm`. For two physical hosts, build with `make build vm-kernel vm-test-initrd`, then [register the hosts](vm.md#register-two-migration-hosts) as `a` (initial) and `b`. Start both daemons with the same kernel and **`--initrd=bin/vm/pressure.cpio.gz`**. Each daemon selects its own accelerator. Point the benchmark at that test registry. This starts and removes a real guest on the supplied hosts.

```bash
STZ_MIGRATION_HOSTS=/etc/stz/nodes.json make vm-migration-bench
```

The `client_max_gap_ms` includes the normal message period, scheduling delays, forwarding, guest execution and any TCP stalls. Compare with `baseline_max_ms` for context. QEMU reports its own `qmp_downtime_ms` during transfer. Neither number should be subtracted from the other. The controller reports [move phases](vm.md#how-forwarding-survives-a-move) in microseconds. The benchmark checks that they sum to `total_us` and requires a QEMU downtime measurement.

The controller and benchmark client run in the same process, even with remote nodes. `cutover_gap_ms` is the interval between the last tick received before NIC commit and the first one received at or after it. The client measures that interval with its monotonic clock and uses `switched_at` to split it into `before_switch_ms` and `after_switch_ms`. A larger gap can occur elsewhere in the request. `first_tick_minus_running_ms` is the signed offset of that same first tick from the controller's confirmation of `running`. It can be negative if a buffered tick arrives early or the QMP reply arrives late. `api_ms` times the complete control request including maintenance release.

### Observed migration timings

We alternated eight batches of five moves in the order A B B A B A A B. A was commit `548e2fd` with the same timestamps added. B reused QMP connections, shortened polling during cutover and ran incoming multi-vCPU guests with parallel TCG translation. Both used a 50 ms downtime target, the same kernel and initramfs, QEMU 10.0.13, two vCPUs, 512 MiB and two mTLS daemons on one shared AMD EPYC 9V74 host with a four-core quota. The test kept one response open per batch. [All 40 moves](measurements/cutover.csv) completed with consecutive messages and no replay. KVM and physical inter-host networking were unavailable.

| Interval in ms | A · previous | B · optimized |
| --- | ---: | ---: |
| Largest gap in 100 intervals before migration | 96.89 | 32.35 |
| **Largest gap during the request** | **216.08** | **182.58** |
| Worst such gap in 20 moves | 834.34 | 394.73 |
| **Gap spanning NIC commit** | **209.85** | **182.58** |
| Last client tick to commit | 43.00 | 48.47 |
| Commit to next client tick | 177.82 | 104.95 |
| QEMU source downtime | 10.50 | 10.50 |
| Controller preparation | 156.79 | 153.73 |
| Transfer including verification | 716.37 | 627.01 |
| Both state checks within transfer | 24.75 | 28.22 |
| NIC commit | 0.056 | 0.077 |
| Commit to return of `cont` | 5.90 | 2.17 |
| Commit to confirmation of `running` | 11.44 | 4.89 |
| First tick relative to that confirmation | 159.73 | 99.76 |
| Source cleanup | 6.75 | 8.94 |
| Controller total through cleanup | 848.90 | 811.71 |
| Complete API call | 1014.74 | 999.47 |

Rows are independent medians except the worst case. The improvement was concentrated **after** commit. Verification was slightly slower in the median. The host showed substantial jitter even before migration, and after the first move B also ran the next source with parallel TCG. These measurements describe the combined change on this host. They cannot establish an isolated speedup for each change or predict KVM latency.

Running `make vm-migration-bench` separately without the extra gateway probe gave a **225.84 ms** median gap across commit in seven moves. Median source downtime was 19 ms, the largest gap per request had a median of 254.69 ms, and the worst gap was 495.11 ms. All seven moves kept one stream open. This run illustrates the variability between batches.

**Where the next message waits.** For batch 3, move 4, QEMU reported 8 ms of downtime. The client observed a 119.681 ms gap. The last tick arrived 36.142 ms before commit, including 21.485 ms of verification and 0.052 ms of switching. The controller then took 6.590 ms to confirm `running`. Another 76.730 ms elapsed before the gateway received tick 728, which reached the client 0.219 ms later. Most of this pause occurred before the gateway had business data to forward.

A temporary probe on the test gateway timestamped the first complete numbered HTTP chunk it could identify from the new NIC and paired it with the client read of that sequence. The last three CSV columns contain these optional observations. Blank fields indicate a missing or out-of-window match. In 18 optimized moves the two frame durations summed to the first post-commit tick time within 10 µs. In those samples the median offset from `running` to the frame was **96.32 ms** and the median from frame to client was **0.45 ms**. The worker and production gateway require no HTTP message inspection for migration.

A separate four-move diagnostic enabled QEMU's `translate_block` trace. Three targets logged 6,789–14,374 block translations by the first observed heartbeat frame. One delivered a frame before the controller confirmed `running`, with only four translations logged. The destination starts with a cold translation cache. Guest scheduling, pending packets, TCP and host contention can all affect this interval. Trace overhead and buffering preclude attributing the full interval to translation. These four runs are excluded from the table.

### Earlier migration experiments

We ran the same 2-vCPU, 512 MiB guest with QEMU 10.0.13, Linux 6.12.60 and two mTLS daemons on one shared Linux host. The host exposed neither `/dev/kvm` nor nested virtualization extensions, so these runs used single-threaded TCG. The workload was a light HTTP stream with no additional CPU or memory stress. Physical inter-host latency and high dirty-page rates remain unmeasured.

We used identical kernel and guest images, stopped the other test suites and alternated builds in batches of five moves. The order was A B B A, then B A A B. A used the original migration settings with timing enabled. B used free-page reporting, a progress check at stream EOF and a 50 ms QEMU downtime target. Each batch kept one response open across all five moves. All [40 moves](measurements/migration.csv) completed without a reconnect, replay or missing message.

| Measurement in ms | Original, 20 moves | Optimized, 20 moves |
| --- | ---: | ---: |
| Pre-move maximum gap, median | 59.7 | 78.6 |
| **Client maximum gap during move, median** | **317.2** | **251.8** |
| Worst client gap observed | 432.1 | 776.3 |
| Source downtime reported by QEMU, median | 56 | 13 |
| Prepare destination, median | 102.8 | 112.2 |
| Transfer and verify VM state, median | 556.2 | 695.7 |
| Switch forwarding, median | 0.06 | 0.10 |
| Resume destination, median | 10.3 | 12.3 |
| Reap source, median | 6.7 | 8.2 |
| **Controller total, median** | **710.7** | **829.9** |

The median client gap fell by 65 ms while the median move took 119 ms longer. The worst gap increased. In that trial QEMU reported just 14 ms of source downtime. The benchmark cannot isolate guest execution, host scheduling and TCP delays within that gap. A 50 ms target offers no bound on application latency. Each row is computed independently.

### Optimization checks

| Change | What the review checked |
| --- | --- |
| Back off probes during slow engine initialization | Probe immediately, then increase the delay only when the supervisor reports `starting`. Keep the 500 ms ceiling, exit detection and the configured startup deadline. |
| Report free guest pages to QEMU | An intermediate DuckDB template shrank from 285.5 MB to 261.2 MB. Both ends retain identical devices, including automatic balloon deflation under memory pressure. |
| Stream local images with independent file offsets | In six alternating 256 MiB Unix socket copies per method, median transfer time fell from 107.4 to 53.6 ms. This measures the copy alone. Tests cover concurrent clones, cancellation and truncation on both paths. |
| Check migration when the state stream ends | A five-move trial still had a 318 ms median client gap. EOF can indicate failure. Keep periodic checks and require both QEMU states before committing the NIC switch. |
| Target 50 ms for the final stop-and-copy | Compare both downtime and client gaps with the original settings, including the extra time spent in pre-copy. The target applies only to live migration. |

## VM lifecycle

[Capacity tests](../internal/vmruntime/balance_live_test.go) verify that a stale UID or an earlier dispatch prevents withdrawal, and that a never-used VM releases both its gateway and node reservation. [Lease tests](../internal/vmruntime/lease_test.go) also reject withdrawal of VMs with extra port forwards.

The [active resizing tests](../cmd/scaletozero/pressure_test.go) run with one allowed attempt. The [test engine](../tests/pressureengine) touches real memory and runs CPU loops under the guest kernel. Its load commands go directly to the engine. The controller sees only the usual worker and guest metrics. `make vm-test` builds a separate `bin/vm/pressure.cpio.gz` for this fixture and runs VM packages sequentially to limit competition for host CPUs.

The [policy tests](../internal/scaling/pressure/policy_test.go) use explicit timestamps for exact thresholds, hotplug transients, counter resets, changed admissions, cooldowns, growth under pressure and reserve limits. [Reclaim tests](../internal/vmruntime/active_resize_test.go) inject faults between balloon steps and at the final check. They verify attempted restoration on lost measurements, late allocations, failed writes and cancellation, including a failed rollback. These tests inject OOM counters without requiring a destructive out-of-memory event.

[The VM CI workflow](../.github/workflows/vm.yml) builds the guest and runs the race detector with the `vmtest` tag. The network tests verify frame boundaries, stale link fencing, aborted switches, router MAC continuity and release of every loopback listener. `go test -race -tags=vmtest -count=20 ./internal/vm/network` repeats those checks without needing a guest kernel.

[The live migration test](../internal/vmruntime/live_test.go) reuses one raw TCP socket for all probes. It interrupts the RAM transfer, then drops the monitor connection after the destination accepts `cont`. A fresh status query verifies that the target is running. The test completes both moves. The object fixture requires a single GET and PUT and compares the full output. Each move logs the longest HTTP exchange. The test also verifies CPU and memory changes, busy reclaim refusal, resource persistence and drain. [The controller test](../cmd/scaletozero/vm_test.go) drives the job and VM APIs through two cold starts.

| Fault or transition | Check |
| --- | --- |
| [Repeated wake from zero](../cmd/scaletozero/wake_vm_test.go) | Confirm a new identity and complete object transfer on each cold boot and restore. Check that the template size remains constant. [Cold VM lifecycle tests](../cmd/scaletozero/vm_test.go) separately verify release of extra TCP forwards. |
| [Clones and live migration](../cmd/scaletozero/snapshot_vm_test.go) | Restore two workers from the same image. Block one GET, complete the other, resize only the blocked VM and move it to a second node daemon. Require the original attempt, no replay and cleanup of the VM socket directories on both hosts. |
| [Failed restore or placement](../internal/vmruntime/template_live_test.go) | Block an incoming stream, disconnect the NIC and verify timely cancellation, release of scratch space and a successful cold replacement. Check that [placement failures](../internal/vmruntime/placement_test.go) preserve the template unless all boot hosts reject its specification. |
| [Image transfers](../internal/vm/snapshot/image_test.go) | Exercise independent concurrent readers, short reads and cancellation while a receiver is blocked. |
| [Template activation](../internal/vm/guest/activation_test.go) | Check clock updates with a stub, concurrent activation and retry after a lost reply. The [supervisor](../internal/supervisor/template_test.go) refuses work before binding and rejects a second identity. |
| [Pressure during a job](../cmd/scaletozero/pressure_test.go) | Verify CPU 2 → 1 → 2 → 1, memory 512 → 480 → 448 MiB, migration, fast recovery to 512 MiB and a stable hold under memory load. Check the adjustment count, unchanged attempt, zero OOM kills, one result per task, standby and port cleanup. |
| [Sampling gap and concurrent work](../cmd/scaletozero/pressure_test.go) | Hide QMP during an object read for longer than the reduction window. Verify no shrink, require a fresh window once sampling resumes and restore full capacity for the second slot with idle standby disabled. |
| [Partial balloon failure](../internal/vmruntime/pressure_live_test.go) | Deliver the first 16 MiB reduction to QEMU and interrupt the second command. Verify restoration to 512 MiB, release of the admission lock and a successful later reduction to 480 MiB. Check both object streams for replay and corruption. |
| [Migration via the public API](../cmd/scaletozero/remote_vm_test.go) | Hold one object read, leave a slot free and interrupt destination preparation. A new job waits without spending an attempt. Reject concurrent moves and resizes. Move the same worker successfully and finish the original job without repeating the read. |
| [Standby and restoration](../cmd/scaletozero/remote_vm_test.go) | Measure 1 CPU and 384 MiB before and after migration, then 2 CPUs and 512 MiB on new work. Keep a GET in flight past the reclaim interval. Confirm scale-to-zero after release. |
| [Unreachable monitor](../cmd/scaletozero/remote_vm_test.go) | Hide a disposable guest's QMP socket. Three failed restores drain that VM. A fresh worker succeeds even with a one-attempt limit. |
| [Node loss](../cmd/scaletozero/remote_vm_test.go) | Stop A with a live claim. Launch a fresh worker on the configured fallback B. Verify two attempts, a new UID, the published key and closure of the old forward. |
| [Migration cancellation and target loss](../internal/vmruntime/failure_test.go) | Cancel before copy and stop the target after copy, before the NIC switch. Interrupt the first source monitor connection during recovery. Check concurrent commands, stale IDs, the original source TCP session, process exit, ports and private directories. |
| [Loss of one node lease](../internal/vmruntime/lease_test.go) | Start two VMs on one daemon. Drop just one launch connection and verify the survivor keeps its UID, listeners, resources and original TCP session. |

The default TCG run covers two node processes on one machine. Use the [external host procedure](vm.md#verify-the-exact-connection) to measure actual inter-host latency and KVM behavior. Test physical host or gateway failure as recovery scenarios, separate from planned live migration.

## Cluster lifecycle

[The kind runner](../tests/kind.sh) creates a unique cluster with a control plane and two worker nodes. It loads the worker and [test proxy](../tests/s3gate) images, creates temporary Secrets, starts MinIO and applies the [deployment](../deploy/kubernetes.yaml). The proxy pauses individual uploads before or after storage so each fault can be injected against the exact attempt. Control access uses a loopback port forward.

1. Cordon both workers and submit the same job twice. Wait for an unschedulable Pod with zero attempts. Allow placement on one node and require the original UID.
2. Place a second job on the other node. Release only that upload, verify the stored bytes and wait for the second worker to disappear while the first job stays active.
3. Evict a worker partway through a PUT. Require a new UID, attempt and node, followed by a complete result.
4. Deny one PUT and verify the replacement attempt by downloading its object from MinIO.
5. Fence a worker while its successful PUT awaits acknowledgement. Restart the controller on its PVC. Confirm the prior result survives and a new attempt publishes before the old response is released. Recheck the result and require an empty worker inventory.
6. Deploy the [SQLite service](../deploy/service.yaml) using an offline application image. Check GET and POST responses across two wake cycles, distinct Pod UIDs, successful wrapper installation and an empty worker inventory after each cycle.

The runner collects logs and events on failure and deletes its disposable cluster on exit. [Rootless kind](https://kind.sigs.k8s.io/docs/user/rootless/) requires cgroup v2 with delegated controllers. The scheduler, kubelet, Pod network and MinIO assertions require a successful `make kind` run on a compatible Linux host.

## Deployment-specific checks

Measure wake-to-ready and wake-to-first-result latency separately on the intended hosts. Measure the effect of CPU and memory changes on the actual engine. Compare its request timeout with the longest observed interruption under migration load. Validate recovery after physical host or gateway loss with an empty local cache.
