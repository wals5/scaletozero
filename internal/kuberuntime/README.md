# Kubernetes worker runtime

The controller creates one standalone Pod per worker. Each allocation gets a fresh worker ID. The Pod name and `scaletozero.io/worker-id` both carry that ID. Creation retries recover the same Pod when the pool, owner and identity match. Deletion checks ownership again and conditions the API request on the original Pod UID and the latest resource version.

## Pod contract

- The default worker image contains `/compute_ctl` and the engine executable. For an existing engine image, supply `--wrapper-image` as described below. The wrapper runs as PID 1 with UID and GID 65532. The root filesystem is read-only. A memory-backed `/tmp` counts against the container's memory limit. CPU and memory requests equal their limits.
- The wrapper receives `STZ_WORKER_TOKEN` from key `token` in the configured Secret. A separate optional Secret supplies the engine environment. Keep credentials out of arguments. The worker has no mounted Kubernetes API token.
- The controller connects directly to Pod IPs on TCP 9090. The kubelet checks `GET /readyz`. Management access remains available during drain. A Pod IP alone does not establish readiness. Restrict this HTTP traffic to a trusted, isolated network.
- Pending workers occupy capacity until removed. The controller can withdraw a timed-out launch only if the API still shows a Pending Pod with no IP and no started worker container. The same UID and resource version must match at deletion. Only `Succeeded` and `Failed` phases confirm exit for a running Pod. Pods use `restartPolicy: Never` and stay visible to reconciliation through deletion. A successful delete request does not confirm process exit.

## Use an existing engine image

Set `--image` to your application image and `--wrapper-image` to the matching ScaleToZero image. An init container runs `/compute_ctl --install-dir=/stz`. It places a static supervisor on an emptyDir volume that the application mounts at `/stz`. The application container starts `/stz/compute_ctl` with the explicit engine argv. This reserves the `/stz` mount. The image entrypoint is overridden.

For a Python filter use `--adapter=command --engine-secret=stz-engine -- python3 /app/uppercase.py` after the Kubernetes flags. The engine Secret provides S3 settings. Plan for concurrent output files in memory-backed scratch. Use a different pool and database when changing engine revisions. A Pod in the same pool with a missing or different revision blocks inventory instead of silently accepting work.

## Run an HTTP service

The standalone [HTTP manifest](../../deploy/service.yaml) runs one controller with a built-in HTTP proxy. Its Kubernetes Service selects the controller on port 8080. The controller stays reachable at zero workers. Each request waits for an available slot and travels to `compute_ctl` on the Pod's management port. The supervisor forwards it to the application on loopback. Kubernetes probes target the controller's management listener, so they do not trigger a wake.

Build a plain [Python and SQLite application](../../examples/query.py) and load both images onto your cluster nodes. The application image does not need any project binaries.

```bash
make image
docker build -t stz-query:dev -f - examples <<'DOCKERFILE'
FROM python:3.13-slim
COPY query.py /app/query.py
DOCKERFILE
kind load docker-image scaletozero:dev stz-query:dev
```

For a named kind cluster add `--name CLUSTER` to the last command. For a registry, publish your own images and update the controller image, `--wrapper-image` and `--image` in the manifest. Create the `scaletozero` namespace and the two token Secrets in the table below. This example has no S3 or queue volume dependency.

```bash
kubectl apply -f deploy/service.yaml
kubectl -n scaletozero rollout status deployment/stz-query
kubectl -n scaletozero port-forward service/stz-query 8080:8080
```

In another terminal, run `curl http://127.0.0.1:8080/query`. The result is `42`. Watch with `kubectl -n scaletozero get pods -l scaletozero.io/pool=query -w`. After five seconds of continuous idle time the controller starts draining the Pod. Once it disappears, repeat the request at the same URL. A new Pod handles that request. Let all workers exit before removing the controller with `kubectl delete -f deploy/service.yaml`.

## Permissions and job deployment

The [example manifest](../../deploy/kubernetes.yaml) grants the controller `get`, `list`, `create` and `delete` on Pods in one namespace. Creating Pods can indirectly provide access to Secrets in that namespace. Use a dedicated namespace, trusted images and a single controller per pool. The example uses one persistent queue volume, one replica and a `Recreate` deployment strategy.

Before applying the manifest, create namespace `scaletozero` and provision these Secrets there.

| Name | Required keys |
| --- | --- |
| `stz-api` | `token` for the submission API |
| `stz-worker` | A separate `token` shared by controller and workers |
| `stz-engine` | `STZ_S3_ENDPOINT`, `STZ_S3_BUCKET`, `STZ_S3_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` |

The example needs a default StorageClass and the `scaletozero:dev` image on cluster nodes. For another registry, update both the controller image and its `--image` flag.

## Tests

From the repository root, run `go test ./internal/kuberuntime` for Pod construction, lifecycle mapping and pool boundaries. With `KUBEBUILDER_ASSETS` pointing to local Kubernetes 1.31 envtest binaries, run `go test -count=1 -tags integration ./internal/kuberuntime`. The integration test starts an isolated API server and etcd, checks duplicate creation and deletion, rejects stale writes and verifies that a stale UID cannot delete a replacement. It also checks the wrapped HTTP worker spec and rejects attempts to cancel a Pod that obtained an IP after the last observation. A real controller withdraws a canceled HTTP wake and, in a separate pool, processes an over-capacity queue, verifies that pending Pods hold their slots and checks replacement after a simulated Pod failure and a UID-conditional eviction through the policy API.

Envtest provides no scheduler, kubelet or traffic path. [The kind test](../../tests/kind.sh) checks the S3 worker and drives two HTTP wake cycles against the same Kubernetes Service using an offline Python fixture. [The Docker test](../../tests/oci_container.py) separately exercises the shared wrapper and application image in both command and service modes.
