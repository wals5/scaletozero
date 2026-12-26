#!/usr/bin/env bash
# Run the production entrypoint with a read-only filesystem and no credentials.
set -euo pipefail
image=${IMAGE:-scaletozero:dev}
id=
cleanup() {
    local code=$?
    if [[ -n "$id" ]]; then
        if (( code )); then docker logs "$id" >&2 || true; fi
        docker rm -f "$id" >/dev/null
    fi
}
trap cleanup EXIT
for mode in api signal; do
    id=$(docker run -d --read-only --cap-drop=ALL --security-opt=no-new-privileges \
        -p 127.0.0.1::9090 -e STZ_WORKER_TOKEN=smoke --entrypoint /compute_ctl \
        "$image" --id=one --listen=:9090 -- /object-worker --root=/)
    url=http://$(docker port "$id" 9090/tcp)
    http() { curl --noproxy '*' -fsS --max-time 5 -H 'Authorization: Bearer smoke' -H 'X-Worker-ID: one' "$@"; }
    http --retry 6 --retry-all-errors --retry-delay 1 "$url/readyz"
    http "$url/status" | grep -q '"phase":"Ready"'
    http "$url/metrics" | grep -q '^stz_worker_active 0'
    if [[ $mode == api ]]; then
        http -X POST "$url/drain"
        http -X POST "$url/terminate"
    else
        docker kill --signal=TERM "$id" >/dev/null
    fi
    [[ $(timeout 30 docker wait "$id") == 0 ]]
    docker rm "$id" >/dev/null
    id=
    echo "Passed read-only worker shutdown ($mode)"
done
