#!/usr/bin/env bash
# Generate a deterministic initramfs as an ordinary user, including /dev/console.
set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ -n ${VM_IMAGE:-} && -n ${VM_ENGINE:-} ]]; then
    echo 'choose VM_IMAGE or VM_ENGINE, not both' >&2
    exit 1
fi
out=${STZ_INITRD_OUTPUT:-bin/vm/initramfs.cpio.gz}
if [[ -e "$out.json" || -L "$out.json" || ( -n ${VM_IMAGE:-} && ( -e "$out" || -L "$out" ) ) ]]; then
    echo "choose a new output path. $out or its image metadata already exists" >&2
    exit 1
fi
mkdir -p "$(dirname "$out")"
tmp=$(mktemp -d "$(dirname "$out")/.guest.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
export CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOAMD64=v1
go build -trimpath -buildvcs=false -ldflags="-s -w -buildid=" -o "$tmp/" \
    ./cmd/vm-init ./cmd/compute_ctl ./cmd/object-worker
mv "$tmp/vm-init" "$tmp/init"
cp "${CA_BUNDLE:-/etc/ssl/certs/ca-certificates.crt}" "$tmp/ca-certificates.crt"
if [[ -n ${VM_ENGINE:-} ]]; then
    headers=$(LC_ALL=C readelf -lh "$VM_ENGINE")
    if [[ $headers != *"Advanced Micro Devices X86-64"* || $headers == *INTERP* ]]; then
        echo 'VM_ENGINE must be a static Linux x86-64 executable' >&2
        exit 1
    fi
    cp "$VM_ENGINE" "$tmp/engine"
fi
python3 -B vm/guest/initramfs.py "$tmp"
if [[ -n ${VM_IMAGE:-} ]]; then
    # Stage on the destination filesystem. Publish the archive last without
    # replacing either file, even if another build picked the same name.
    ln -T -- "$tmp/initramfs.cpio.gz.json" "$out.json"
    if ! ln -T -- "$tmp/initramfs.cpio.gz" "$out"; then
        rm -- "$out.json"
        exit 1
    fi
else
    mv -T -- "$tmp/initramfs.cpio.gz" "$out"
fi
