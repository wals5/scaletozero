#!/usr/bin/env bash
# Run after make image. All Kubernetes commands use a fresh disposable cluster.
set -euo pipefail
shopt -s inherit_errexit
cd "$(dirname "$0")/.."
for tool in docker go kind kubectl curl jq openssl timeout python3 ldd; do
  command -v "$tool" >/dev/null || { echo "Missing $tool" >&2; exit 1; }
done
docker image inspect scaletozero:dev >/dev/null
umask 077
name="stz-$(openssl rand -hex 6)"
tmp=$(mktemp -d)
export KUBECONFIG="$tmp/kubeconfig"
ns=scaletozero
selector='app.kubernetes.io/managed-by=scaletozero,scaletozero.io/pool=example'
forwards=()

kube() { timeout 210 kubectl --context "kind-$name" -n "$ns" "$@"; }
cleanup() {
  local rc=$?
  set +e
  if ((rc != 0)) && [[ -s $KUBECONFIG ]]; then
    kube get nodes,pods,pvc -o wide
    kube get events --sort-by=.metadata.creationTimestamp
    kube logs deployment/scaletozero --tail=80
    kube logs deployment/stz-query --tail=80
    kube logs -l "$selector" --tail=30
    kube logs minio -c gate --tail=30
    for log in "$tmp"/*.log; do tail -20 "$log"; done
  fi
  for pid in "${forwards[@]}"; do kill "$pid" 2>/dev/null; done
  timeout 120 kind delete cluster --name "$name" || rc=1
  docker image rm "stz-gate:$name" >/dev/null
  docker image rm "stz-query:$name" >/dev/null 2>&1
  rm -rf -- "$tmp"
  exit "$rc"
}
trap cleanup EXIT
mkdir "$tmp/gate"
CGO_ENABLED=0 GOOS=linux go build -trimpath -o "$tmp/gate/gate" ./tests/s3gate
docker build -t "stz-gate:$name" -f - "$tmp/gate" <<'DOCKER'
FROM scratch
COPY --chmod=0555 gate /gate
USER 65532:65532
ENTRYPOINT ["/gate"]
DOCKER
kind create cluster --name "$name" --wait 120s --config=- \
  --image kindest/node:v1.31.6@sha256:28b7cbb993dfe093c76641a0c95807637213c9109b761f1d422c2400e22b8e87 <<'YAML'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
  - role: worker
YAML
kind load docker-image scaletozero:dev "stz-gate:$name" --name "$name"
kube wait --for=condition=Ready nodes --all --timeout=120s
kube create namespace "$ns"

# Keep credentials in the disposable namespace and private local files.
for secret in stz-api stz-worker; do
  printf %s "$(openssl rand -hex 32)" >"$tmp/$secret"
  kube create secret generic "$secret" --from-file="token=$tmp/$secret"
done
printf 'Authorization: Bearer %s\n' "$(cat "$tmp/stz-api")" >"$tmp/api-header"
access=$(openssl rand -hex 8)
password=$(openssl rand -hex 24)
printf 'user = "%s:%s"\n' "$access" "$password" >"$tmp/s3-curl"
cat >"$tmp/engine" <<EOF
STZ_S3_ENDPOINT=http://minio:9010
STZ_S3_REGION=us-east-1
STZ_S3_BUCKET=stz-tests
AWS_ACCESS_KEY_ID=$access
AWS_SECRET_ACCESS_KEY=$password
EOF
kube create secret generic stz-engine --from-env-file="$tmp/engine"
kube apply -f - <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: minio
  labels: {app: minio}
spec:
  automountServiceAccountToken: false
  containers:
    - name: gate
      image: stz-gate:$name
      imagePullPolicy: Never
      ports: [{containerPort: 9010}]
      readinessProbe:
        tcpSocket: {port: 9010}
        periodSeconds: 2
    - name: minio
      image: quay.io/minio/minio:RELEASE.2025-09-07T16-13-09Z
      args: ["server", "/data"]
      env:
        - name: MINIO_ROOT_USER
          valueFrom:
            secretKeyRef: {name: stz-engine, key: AWS_ACCESS_KEY_ID}
        - name: MINIO_ROOT_PASSWORD
          valueFrom:
            secretKeyRef: {name: stz-engine, key: AWS_SECRET_ACCESS_KEY}
      readinessProbe:
        httpGet: {path: /minio/health/ready, port: 9000}
        periodSeconds: 2
YAML
kube expose pod minio --port=9010 --target-port=9010
kube wait --for=condition=Ready pod/minio --timeout=180s
kube apply -f deploy/kubernetes.yaml
kube rollout status deployment/scaletozero --timeout=180s

forward() {
  local log="$tmp/$2-${#forwards[@]}.log" deadline=$((SECONDS+15)) port
  : >"$log"
  kubectl --context "kind-$name" -n "$ns" port-forward --address=127.0.0.1 "$1" ":$2" >"$log" 2>&1 &
  forwards+=("$!")
  while ((SECONDS < deadline)); do
    port=$(sed -nE 's/^Forwarding from 127\.0\.0\.1:([0-9]+) .*/\1/p' "$log")
    if [[ -n $port ]]; then endpoint="http://127.0.0.1:$port"; return; fi
    sleep 0.2
  done
  cat "$log" >&2
  return 1
}
forward pod/minio 9000
bucket=$endpoint/stz-tests
forward pod/minio 9011
gate=$endpoint
controller() {
  forward service/scaletozero 7070
  base=$endpoint/v1
  curl -fsS --max-time 5 "$endpoint/healthz"
}
controller
s3() { curl -fsS --max-time 20 --aws-sigv4 aws:amz:us-east-1:s3 --config "$tmp/s3-curl" "$@"; }
api() { curl -fsS --max-time 10 -H "@$tmp/api-header" "$@"; }
openssl rand -out "$tmp/input" 131072
LC_ALL=C tr '[:lower:]' '[:upper:]' <"$tmp/input" >"$tmp/expected"
s3 -X PUT "$bucket"
s3 -X PUT --data-binary "@$tmp/input" "$bucket/inputs/example.txt"

submit() {
  local status
  status=$(api -H 'Content-Type: application/json' -d "{\"id\":\"$1\",\"input\":\"inputs/example.txt\"}" \
    -o "$tmp/job" -w '%{http_code}' "$base/jobs")
  [[ $status == "${2:-202}" ]] || { cat "$tmp/job" >&2; return 1; }
}

# Relist full inventories. A stale watch or a completed Pod must never be
# mistaken for zero. Wait for the reconciler to observe the same state.
workers() {
  local deadline=$((SECONDS+90)) pods snapshot
  while ((SECONDS < deadline)); do
    pods=$(kube get pods -l "$selector" -o json | jq -c '[.items[] |
      {name:.metadata.name, uid:.metadata.uid, node:.spec.nodeName}]')
    snapshot=$(api "$base/pool")
    jq -e 'length <= 2' <<<"$pods" >/dev/null
    if [[ $(jq length <<<"$pods") == "$1" ]] && jq -e --argjson n "$1" '
       .workers == $n and ($n > 0 or (.queued == 0 and .running == 0 and .target == 0))
       ' <<<"$snapshot" >/dev/null; then
      echo "Observed $1 workers $pods" >&2
      echo "$pods"
      return
    fi
    sleep 0.25
  done
  echo "Expected $1 workers, found $pods, pool=$snapshot" >&2
  return 1
}

# The gate returns the precise attempt it has stopped. Match this with the
# running lease before changing a node, controller or worker.
held() {
  local attempt
  attempt=$(curl -fsS --max-time 100 "$gate/wait/${2:-$1}")
  api "$base/jobs/$1" | jq -ce --arg a "$attempt" --argjson tries "${3:-1}" '
    select(.state == "running" and .attempts == $tries and .attempt == $a and .result == null)'
}
release() { curl -fsS --max-time 5 -X POST "$gate/release/$1"; }

verify() {
  local deadline=$((SECONDS+90)) job key
  while ((SECONDS < deadline)); do
    job=$(api "$base/jobs/$1")
    case $(jq -r .state <<<"$job") in
      succeeded)
        key=$(jq -er --arg id "$1" --argjson tries "$2" '
          select(.id == $id and .attempts == $tries and .result.bytes == 131072)
          | select(.attempt | test("^[0-9a-f]{24}$"))
          | select(.result.output == "results/" + $id + "/" + .attempt + "/data")
          | .result.output' <<<"$job")
        s3 "$bucket/$key" -o "$tmp/output"
        cmp "$tmp/expected" "$tmp/output"
        echo "Verified $1 at $key" >&2
        echo "$job"
        return
        ;;
      queued|running) sleep 0.25 ;;
      *) break ;;
    esac
  done
  echo "Job $1 did not succeed: $job" >&2
  return 1
}

left=$name-worker
right=$name-worker2
workers 0 >/dev/null
echo 'Block placement and keep the pending allocation'
kube cordon "$left"
kube cordon "$right"
submit a
submit a 200
pending=$(workers 1)
pod=$(jq -r '.[0].name' <<<"$pending")
uid=$(jq -r '.[0].uid' <<<"$pending")
kube wait --for=condition=PodScheduled=false "pod/$pod" --timeout=60s
kube get pod "$pod" -o json | jq -e '
  .status.phase == "Pending" and .spec.nodeName == null and
  any(.status.conditions[]; .reason == "Unschedulable")'
api "$base/jobs/a" | jq -e '.state == "queued" and .attempts == 0'
api "$base/pool" | jq -e '.queued == 1 and .ready == 0 and .running == 0'
kube uncordon "$left"
a=$(held a)
jq -e --arg pod "$pod" '.worker == $pod' <<<"$a"
first=$(workers 1)
jq -e --arg uid "$uid" --arg node "$left" '.[0].uid == $uid and .[0].node == $node' <<<"$first"

echo 'Scale to two workers and release only the second result'
kube cordon "$left"
kube uncordon "$right"
submit b
b=$(held b)
both=$(workers 2)
jq -e --argjson first "$first" --argjson job "$b" --arg node "$right" '
  contains($first) and (map(.uid) | unique | length == 2) and
  any(.[]; .name == $job.worker and .node == $node)' <<<"$both"
release b
verify b 1 >/dev/null
[[ $(workers 1) == "$first" ]]
api "$base/jobs/a" | jq -e --argjson original "$a" '. == $original'
release a
saved=$(verify a 1)
workers 0 >/dev/null

echo 'Evict during upload and retry on the other node'
submit evict
lost=$(held evict)
original=$(workers 1)
jq -e --argjson old "$both" --argjson job "$lost" --arg node "$right" '
  .[0] as $p | $p.name == $job.worker and $p.node == $node and all($old[]; .uid != $p.uid)' <<<"$original"
pod=$(jq -r '.worker' <<<"$lost")
uid=$(jq -r '.[0].uid' <<<"$original")
kube cordon "$right"
kube uncordon "$left"
kube create --raw "/api/v1/namespaces/$ns/pods/$pod/eviction" -f - <<EOF
{"apiVersion":"policy/v1","kind":"Eviction","metadata":{"name":"$pod","namespace":"$ns"},
 "deleteOptions":{"gracePeriodSeconds":1,"preconditions":{"uid":"$uid"}}}
EOF
kube wait --for=delete "pod/$pod" --timeout=60s
release evict
retried=$(held evict replacement 2)
jq -e --argjson old "$lost" '.attempt != $old.attempt and .worker != $old.worker' <<<"$retried"
kube get pod "$(jq -r '.worker' <<<"$retried")" -o json | jq -e \
  --arg uid "$uid" --arg node "$left" '.metadata.uid != $uid and .spec.nodeName == $node'
release replacement
verify evict 2 >/dev/null
workers 0 >/dev/null

echo 'Recover from a denied S3 PUT'
submit fault
verify fault 2 >/dev/null
workers 0 >/dev/null

echo 'Restart the controller with a draining worker and an unacknowledged PUT'
# The controller PVC may be pinned to either node.
kube uncordon "$right"
submit restart
stale=$(held restart)
old=$(jq -r .worker <<<"$stale")
forward "pod/$old" 9090
oldURL=$endpoint
printf 'Authorization: Bearer %s\nX-Worker-ID: %s\n' "$(cat "$tmp/stz-worker")" "$old" >"$tmp/worker-header"
worker() { curl -sS --max-time 5 -H "@$tmp/worker-header" "$@"; }
# The worker fences admission but cannot confirm an empty drain yet.
[[ $(worker -X POST -o /dev/null -w '%{http_code}' "$oldURL/drain") == 409 ]]
worker "$oldURL/status" | jq -e '.phase == "Draining" and .active == 1'
kube rollout restart deployment/scaletozero
kube rollout status deployment/scaletozero --timeout=120s
controller
api "$base/jobs/a" | jq -e --argjson saved "$saved" '. == $saved'
published=$(verify restart 2)
jq -e --argjson old "$stale" '.worker != $old.worker and .attempt != $old.attempt' <<<"$published"
worker "$oldURL/status" | jq -e '.phase == "Draining" and .active == 1'
release restart
workers 0 >/dev/null
submit restart 200
api "$base/jobs/restart" | jq -e --argjson published "$published" '. == $published'
workers 0 >/dev/null

echo 'Wake a wrapped HTTP service twice through the same endpoint'
# Build the same offline Python fixture used by the Docker and VM suites.
PYTHONPATH=tests python3 -B - "$tmp" "$name" <<'PY'
from pathlib import Path
import subprocess
import sys
from oci_vm import python_image

with python_image(Path(sys.argv[1])) as ref:
    subprocess.run(["docker", "tag", ref, "stz-query:" + sys.argv[2]], check=True)
PY
kind load docker-image "stz-query:$name" --name "$name"
sed "s/stz-query:dev/stz-query:$name/" deploy/service.yaml | kube apply -f -
kube rollout status deployment/stz-query --timeout=120s
selector='app.kubernetes.io/managed-by=scaletozero,scaletozero.io/pool=query'
forward deployment/stz-query 7070
base=$endpoint/v1
forward service/stz-query 8080
query=$endpoint/query

workers 0 >/dev/null
previous=''
for wake in 1 2; do
  [[ $(curl -fsS --max-time 75 "$query") == 42 ]]
  [[ $(curl -fsS --max-time 15 -d '[3,5]' "$query") == 8 ]]
  current=$(workers 1)
  uid=$(jq -er '.[0].uid' <<<"$current")
  [[ $uid != "$previous" ]]
  previous=$uid
  kube get pod "$(jq -r '.[0].name' <<<"$current")" -o json | jq -e '
    .status.initContainerStatuses[0].state.terminated.exitCode == 0 and
    .spec.containers[0].command == ["/stz/compute_ctl"]'
  workers 0 >/dev/null
  echo "HTTP wake $wake completed on $uid"
done
