# Scale-to-zero design review

[Architecture](../README.md#design) · [Interaction diagram](images/scaletozero-architecture.svg) · [Test matrix](testing.md)

## What has to survive zero workers?

A stopped worker cannot receive the request that should start it. One reachable component must observe demand, and durable state must live elsewhere. The [controller](../cmd/scaletozero/main.go) hosts either the HTTP proxy or the job API along with one pool. The [job store](../internal/jobs/store.go) keeps descriptors and result pointers. Workers read and write objects directly. A controller can retain a VM template even when its worker inventory is empty.

**Assumptions.** One controller owns the pool. Workers are interchangeable. Every user operation goes through `compute_ctl` and stays observable until completion. The runtime can enumerate its allocations and protect operations against worker replacement. A new request can arrive immediately after a successful zero observation.

**Inference.** The built-in proxy and job API are sufficient wake sources for these two contracts. There is no need for a second scheduler or a separate wake service here. A server that returns success while work continues in the background violates the activity assumption. It needs a synchronous adapter. A positive warm reserve deliberately keeps compute running.

## Who owns each decision?

| Boundary | Source evidence | What would break it |
| --- | --- | --- |
| Demand and assignment | [Demand source](../internal/pool/demand.go) assigns live leases or claims durable attempts. [Endpoint](../internal/endpoint/manager.go) drops canceled waiters. | Retrying an HTTP exchange after forwarding could repeat a side effect. The [proxy tests](../internal/proxy/http_test.go) and [service suite](../tests/service_e2e.py) exercise cancellation and replay. |
| Capacity | [Scaling](../internal/scaling/policy.go) uses counts and time. [Pressure](../internal/scaling/pressure/policy.go) uses measurements. Neither imports an engine or a runtime. | CPU can be idle while an object read is blocked. [The process suite](../tests/local_e2e.py) holds a real input read across another worker's idle deadline. |
| Reconciliation | [One loop](../internal/pool/run.go) owns worker state. [Probes](../internal/pool/probe.go), [placement](../internal/pool/launch.go) and [retirement](../internal/pool/retire.go) return events. The [dispatch guard](../internal/runtime/runtime.go) lets a runtime veto admission during maintenance. | A stale UID, address, capacity or maintenance state invalidates a probe. A previous ready sample can inform diagnostics while a reply is pending. It cannot authorize assignment or drain. [I/O tests](../internal/pool/io_test.go) exercise these cases. |
| Engine execution | [Supervisor](../internal/supervisor), [command adapter](../internal/commandadapter) and [object tasks](../internal/storage/objecttask) share the wire contract. [Storage](../internal/storage) owns local and S3 access. The [example](../internal/objectworker) supplies copy, uppercase and simulated latency. | A missing byte count used to look like a successful empty result. [Wire tests](../internal/protocol/result_test.go) require an explicit count and verify compatibility with persisted results. |
| Optional VM operations | [Runtime](../internal/vmruntime) owns VM placement, activation, sizing and migration. [Gateway](../internal/vm/network) owns TCP forwarding and NAT. | Moving memory does not move the gateway. [Migration tests](../internal/vmruntime/live_test.go) keep the gateway alive and check the original TCP stream. Host loss is a separate [recovery case](../cmd/scaletozero/remote_vm_test.go). |

**Inference.** Deployment stays small for a local service. The scheduler still coordinates several asynchronous operations and uses the job store's counts and completion protocol. It is deliberately specific to the two demand sources. The VM backend has a larger operational surface than the basic pool. A separate VM node daemon is needed only for remote hosts.

## Counterexamples and regression evidence

The original failures below were observed against `1c0f788` using local probes. The regression tests use explicit barriers or simulated time where possible. Their assertions cover ordering and state, without relying on a latency target.

| Hypothesis tested | Observed counterexample | Current check |
| --- | --- | --- |
| No waiting client implies no allocation. | In Kubernetes envtest, a lost Create reply allowed zero to be reported while the API server still held a Pod. After restart an unaddressed Pending Pod remained after five startup intervals. | [LostCreateReply and PendingAfterRestart](../internal/kuberuntime/envtest_test.go) hold back a real List response or restart the controller. A later inventory must settle the launch. [Withdrawal](../internal/kuberuntime/runtime.go) rechecks UID, resource version, phase, IPs and container status. An addressed Pod can still block zero. |
| Matching engine revisions imply matching capacity. | With two configured slots and an old one-slot worker, one job was queued at simulated time 180 s while the target remained one worker. | [LaunchConfiguration](../internal/kuberuntime/envtest_test.go) changes slots, timeout, CPU or memory independently. [Startup](../cmd/scaletozero/main.go) checks retained Pods before opening the queue. |
| Parallel probes isolate slow workers. | A 300 ms probe caused a 100 ms service waiter to expire with another slot free. | [HealthyServiceWhilePeerProbeBlocked](../internal/pool/service_test.go) leases the healthy worker twice while the slow probe stays blocked. [RuntimeIOCannotBlockCompletion](../internal/pool/io_test.go) holds four different runtime calls. A slow List still delays new assignments. |
| A durable claim proves engine execution. | Closing the database after Claim and before dispatch exhausted a one-attempt job with no engine call. | [CrashBeforeFirstDispatchConsumesAttempt](../internal/jobs/store_test.go) reproduces this boundary. The job can execute zero or multiple times. Only the matching attempt may publish a result pointer. |
| One cooldown works for all VM adjustments. | A failed CPU change suppressed the next emergency RAM increase at 32 MiB available. | [Pressure tests](../internal/scaling/pressure/policy_test.go) cover failed adjustments, changed CPU count after a lost reply and fast allocations. Only failed RAM growth delays a subsequent emergency increase. |
| Any failed placement invalidates the template. | A timeout can occur before any image bytes are read. A node can reject a template but accept cold startup. | [Placement tests](../internal/vmruntime/placement_test.go) and [template tests](../internal/vmruntime/template_live_test.go) cover mixed hosts, timeout, stream failure and activation. A cold fallback can serve the current worker while the pool retains the template. |

Two changes also failed their first adversarial tests during development. With two slow idle probes, processing a late reply started another wave of probes. In a separate test, continuous demand and an unschedulable Pod caused 11–12 creates in 750 ms with a 60 ms startup timeout. The [regressions](../internal/pool/io_test.go) now check one probe per worker per wave and exponential backoff after a confirmed withdrawal. The same short experiments produced zero further probes during the next 500 ms of idle time and two creates in 750 ms. These are local observations.

## Which state survives each transition?

The [combined SQL test](testing.md#live-migration-during-sql) checks the six [core capabilities](../README.md#six-core-capabilities) through the public endpoint. This distinction matters when interpreting a successful request.

| Transition | State that must survive | What would fail the test |
| --- | --- | --- |
| Launch fails before readiness | The pending HTTP request and its deadline | The engine receives zero or multiple requests after a [forced bind collision](../tests/service_e2e.py). |
| Pressure falls during an open request | Active lease, VM identity and enough headroom to keep the task running | [Resource measurements](testing.md#guest-memory-and-node-capacity) disagree with the guest or show a free node slot while the reduced worker can still grow. |
| A live VM moves | Guest state, in-flight query, worker UID and both TCP paths through the gateway | [The long SQL test](../cmd/scaletozero/sql_migration_test.go) sees a duplicate function entry, a lost response or a changed UID. |
| The last VM exits | Controller endpoint and optional clean template | The old guest process, its listener or its node reservation survives shutdown. |
| A snapshot wakes a new VM | Initialized engine state only, before any client request | A prior query counter survives, a new input is never read or an old worker ID or UID returns. |

A marker generated before capture identifies the initialized image. Clones can share that marker, so it cannot distinguish requests. The [stream fixture](../tests/pressureengine/main.go) accepts a host-assigned request ID and reports each start separately from its progress polls. The [host check](../cmd/scaletozero/service_vm_test.go) rejects a second start for the same ID. This detects replays in the test without requiring applications to implement a new interface. HTTP clients remain responsible for handling an ambiguous result if the connection fails.

## Reproduce and interpret the evidence

```bash
go list -deps ./cmd/compute_ctl ./cmd/scaletozero | grep scaletozero/internal/
go test -count=5 -race ./internal/pool
go test -count=1 -cover ./internal/pool ./internal/scaling/... ./internal/kuberuntime ./internal/vmruntime
make check
make integration
make analytics-test
make oci-test
make vm-test
make sql-migration-test
make zero-cycle-test ZERO_CYCLES=1000
```

The dependency listing should exclude `internal/objectworker`. The [test matrix](testing.md) describes prerequisites. Statement coverage omits tests behind build tags unless selected. Even complete policy statement coverage cannot prove correctness for every ordering of samples and failures.

**Unverified limits.** A production engine must qualify its own snapshot state and memory floor. Sampling cannot guarantee freedom from OOM. Kubernetes envtest runs the API server and etcd without scheduling a real container. Run [kind](../tests/kind.sh) for that path. The local VM suite runs separate node processes on one host. It cannot establish physical host migration latency, KVM throughput, uninterrupted traffic on gateway failure or an advantage over another implementation.

### Verification on the review host

With Go 1.24.3, the untagged per-package command above reported 94.1% statement coverage for the pool, 95.0% for worker-count policy, 100% for pressure policy, 91.5% for Kubernetes and 40.9% for the VM runtime. The last figure excludes guest tests. A separate cross-package profile included the command adapter, example engine and upload fixture as callers of storage. It covered 95.5% of statements across storage and object tasks.

```bash
go test -count=1 -coverpkg=./internal/storage/... -coverprofile=/tmp/stz-storage.cover \
  ./internal/storage/... ./internal/objectworker ./internal/commandadapter ./tests/s3gate
go tool cover -func=/tmp/stz-storage.cover
```

The [analytics suite](../tests/analytics_e2e.py) ran DuckDB and Spark locally. Each woke twice and read changed data. [OCI tests](../tests/oci_vm.py) exercised HTTP and object tasks from a restored VM. The [VM suite](testing.md#test-commands) ran on QEMU 10.0.13 TCG with the legacy source rejection test also enabled. The API server tests ran against Kubernetes 1.31. The rootless Docker provider lacked the systemd delegation required to start kind, so this run has no evidence for real Pod scheduling.
