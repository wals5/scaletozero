# Distributed Spark batch integration

[ScaleToZero architecture](../../README.md#design) · Proposed native scheduling profile

For a runnable single-machine Spark service that reads a CSV object, see [Query a CSV with DuckDB or Apache Spark](analytics.md).

An hourly pipeline reads Parquet files from `s3://lake/events/hour=09/`, filters invalid rows, selects columns, and writes output under `s3://lake/clean/hour=09/`. Each partition can run again on a fresh executor. The next hour can use a completely different set of machines.

## Ownership

| Component | Responsibility |
| --- | --- |
| ScaleToZero control plane | Admit a queued application, reserve a budget, assign an attempt ID, and reclaim the attempt's pods. |
| `compute_ctl` in the driver container | Start the driver as a foreground child, supervise it, and expose readiness, progress, and exit status through the common API. |
| Spark adapter | Map the attempt specification to driver arguments, collect application and commit status, and gate termination. |
| Spark driver | Schedule tasks, request and release executors through Kubernetes, and coordinate successful output publication. |
| Kubernetes | Place the driver and executor pods and report their actual lifetimes. |

The unit of admission is **one Spark application attempt**. Its driver holds transient scheduling state. Executors can be replaced under Spark's control. A driver failure before publication may require a new attempt from the recorded inputs. The control plane never independently scales the executor pods.

## Start and scale

1. Record the submission ID, input versions, image, resource sizes, and executor bounds. Reserve the driver and a fixed executor ceiling for this attempt. If the minimum cannot fit, keep the application queued.
2. Create a driver pod with a stable attempt identity. Its entrypoint runs `compute_ctl`, which starts the actual driver process in that pod. A submission client that exits after creating a remote driver would give the wrapper the wrong process to supervise.
3. Enable Spark Dynamic Allocation. Set `spark.dynamicAllocation.minExecutors` and `spark.dynamicAllocation.maxExecutors` to the admitted bounds and keep the initial count within them. Spark uses pending tasks and executor idleness to adjust the pool.
4. Keep the application lease active while stages run or results are being committed. Idle executors and gaps between stages do not establish application completion.

For example, with 24 equal executor slots and driver capacity accounted for separately, a run capped at 16 leaves eight slots. A second run requesting up to 12 can start with a ceiling of eight if its minimum fits. A fixed ceiling simplifies admission but can leave some reserved capacity unused.

## Cache-only local disk

The initial profile allows partition-local scans, filters, projections, and format conversion. Spark's default shuffle, spill, and upload buffering can require local disk even when input and output use object storage.

- Place Spark scratch directories in memory with `spark.kubernetes.local.dirs.tmpfs=true` and include that usage in the pod memory budget.
- Configure bounded, memory-backed connector buffers and ensure temporary paths cannot fall back to writable disk. Only disposable input caches may use a disk volume.
- Validate the execution plan and storage configuration before admission. Reject workloads that require disk spill, worker-local shuffle files, or persistent worker state. If memory is exhausted, fail the attempt safely instead of falling back to disk.

## Publish and release

Executors write to distinct task paths under an attempt prefix such as `s3://lake/clean/hour=09/run-42/attempt-3/`. The driver uses an output committer to select successful task outputs, write an immutable manifest, and conditionally publish a single result pointer at `runs/run-42`. This integration requires a compatible committer with conditional publication support.

On success, the adapter reports the published URI. After failure or cancellation it reports the terminal state and any outstanding cleanup. Before retrying, the controller reconciles the recorded attempt, labeled pods, and published result. A committed run needs no second publication.

After the application exits, remove any remaining pods for its attempt. Release the reservation only after Kubernetes confirms termination. Between applications, the pool can reach zero drivers and zero executors while the external queue remains available.
