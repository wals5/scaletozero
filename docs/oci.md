# Run a Docker image in a VM

Use a local Linux amd64 Docker image to bring an interpreter, shared libraries and application files into the [VM guest](vm.md). Docker is needed only on the build host. Each VM boots the project's Linux kernel and starts `compute_ctl`. You supply the engine command.

## Serve HTTP from a local image

Install Docker and the [guest build dependencies](vm.md#build-the-guest). From the repository root, build the [query service](../examples/query.py) and launch the [VM service example](../examples/service-vm.yaml).

```bash
make build vm-kernel
docker build --platform=linux/amd64 -t stz-query:dev -f - examples <<'DOCKERFILE'
FROM python:3.13-slim
COPY query.py /app/query.py
DOCKERFILE
bin/stz up -f examples/service-vm.yaml
curl -fsS http://localhost:8080/query
bin/stz wait --zero --timeout 60s
bin/stz status
curl -fsS http://localhost:8080/query
bin/stz down
```

Both queries return `42`. With `startup.mode: snapshot`, a compatible first worker supplies a ready, unassigned template. At zero workers, look for `Snapshot ready`. A later request can restore the template while this controller is running. Review the [snapshot constraints](vm.md#snapshot-restore) before using your own application.

For local VMs, `engine.image` (flag `--vm-image`) packages a local Linux amd64 image into a temporary initramfs once per controller startup. This path requires Docker and the source tree on the controller. Running `stz doctor` builds and discards a separate temporary artifact. For repeated starts or a host without Docker, use the explicit build below and set `runtime.initrd` instead. The two settings are mutually exclusive. For remote nodes, install the same prebuilt artifacts on every node.

## Build a Python worker

From the repository root, install the [VM build dependencies](vm.md#build-the-guest) and Docker. This example needs the Python base image locally or access to pull it.

```bash
make build vm-kernel
docker build --platform=linux/amd64 -t uppercase:1 -f - examples <<'DOCKERFILE'
FROM python:3.13-slim
WORKDIR /app
COPY uppercase.py .
DOCKERFILE

bin/stz image build --image uppercase:1 --output bin/vm/uppercase-1.cpio.gz
cat bin/vm/uppercase-1.cpio.gz.json
```

Use a new output path for each build. The builder resolves a local image ID, creates a stopped container, exports its flattened filesystem and removes the container. It never starts the image. The companion JSON records the source reference, immutable Docker image ID, platform, working directory, uncompressed regular file bytes and SHA-256 of the generated archive. Pin and distribute the same kernel and initramfs to every [migration host](vm.md#register-two-migration-hosts). For remote nodes set `--engine-revision` to an identifier for the exact artifacts on the hosts. The local VM runtime hashes both files automatically.

## Start a pool

Set the [S3 variables](../README.md#s3-and-kubernetes) for a bucket with `inputs/hello.txt`. The guest can reach a service on the controller host at `10.0.2.2`. The [VM pool](../examples/vm.yaml) uses TCG, enables pressure-based resizing and keeps a snapshot while the controller is running. Stop any local demo with `bin/stz down` before starting the VM pool from the same directory.

```bash
bin/stz doctor -f examples/vm.yaml
bin/stz up -f examples/vm.yaml
bin/stz submit inputs/hello.txt --wait
bin/stz status
```

After 15 seconds of continuous idleness, run `bin/stz status` again. Wait for `Workers  0/2` and `Snapshot ready`. Keep the controller running between submissions. Submit the input under a new automatically generated job ID.

```bash
bin/stz submit inputs/hello.txt --wait
bin/stz status
bin/stz down
```

The command adapter runs a fresh process for each task, pipes the input object to stdin and publishes stdout on success. Use stderr for logs. The snapshot warms Linux and the adapter. Python still starts per task. To confirm a restore, [inspect the running VM](vm.md#inspect-resize-and-move) before it drains and check for `startup: snapshot` in `GET /v1/vms`. Stopping the controller discards its snapshot.

## Compatibility

- Supply explicit argv. Docker `ENTRYPOINT`, `CMD`, `USER` and exposed ports do not control execution. Use an explicit interpreter for scripts. The supervisor and commands run as UID/GID 65532. Image files and `WORKDIR` must be accessible to this account.
- The guest uses image `ENV` and `WORKDIR`. Runtime `--vm-env` overrides matching keys. The guest owns `/init`, `/compute_ctl`, `/object-worker`, `/.stz-image.json`, virtual filesystems, network configuration and the CA bundle. It skips image values for `STZ_WORKER_TOKEN`, `STZ_API_TOKEN`, `STZ_ENGINE_ADDR` and sets `PWD` from `WORKDIR`. Use `CA_BUNDLE` at build time to select the bundle.
- Files, directories, symbolic links and regular file hard links are supported. Images with declared Docker volumes, unsupported special files, paths beyond Linux filename limits or individual files of 4 GiB or more cannot be packed. Bind mounts, devices and Docker network configuration are absent.
- Use small images. Budget guest RAM for unpacking, the filesystem, the engine and concurrent command outputs staged in temporary files. `/tmp` is writable. All guest writes disappear on removal. Inspect kernel and guest console logs for memory pressure or missing command dependencies.

Run `make oci-test` on an x86-64 Linux host with Docker, `/usr/bin/python3` and `ldd`. It builds a scratch image from the local interpreter and libraries. It checks the SQLite service across two wakes, then verifies Python transformations through a loopback S3 fixture before and after a snapshot restore. The image build needs no registry access.
