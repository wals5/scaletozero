"""Emit Linux newc with stable inode numbers, ownership, ordering and timestamps."""
import gzip
import os
import shutil
import subprocess
import tarfile
from pathlib import Path
import stat
import sys

import docker_rootfs


def pack(root, archive, image=None):
    sequence = 0

    def entry(name, mode, data=b"", device=(0, 0), *, uid=0, gid=0, size=None, inode=None, links=1):
        nonlocal sequence
        sequence += 1
        path = os.fsencode(name) + b"\0"
        if size is None:
            size = len(data)
        if len(path) > 4096 or (stat.S_ISLNK(mode) and size >= 4096):
            raise ValueError(f"path or symlink too long for Linux initramfs: {name}")
        if stat.S_ISDIR(mode):
            links = 2
        fields = (inode or sequence, mode, uid, gid, links, 0, size, 0, 0, *device, len(path), 0)
        if any(n < 0 or n > 0xffffffff for n in fields):
            raise ValueError(f"file size or metadata exceeds newc limits: {name}")
        header = b"070701" + b"".join(b"%08x" % field for field in fields)
        archive.write(header + path)
        archive.write(bytes(-(len(header) + len(path)) % 4))
        if isinstance(data, bytes):
            archive.write(data)
        else:
            shutil.copyfileobj(data, archive, 1 << 20)
        archive.write(bytes(-size % 4))
        return inode or sequence

    for folder in ("dev", "proc", "sys", "etc", "etc/ssl", "etc/ssl/certs"):
        entry(folder, stat.S_IFDIR | 0o755)
    entry("tmp", stat.S_IFDIR | 0o1777)
    entry("dev/console", stat.S_IFCHR | 0o600, device=(5, 1))
    entry("etc/resolv.conf", stat.S_IFREG | 0o444, b"nameserver 10.0.2.3\n")
    entry("etc/hosts", stat.S_IFREG | 0o444, b"127.0.0.1 localhost\n")
    certs = (root / "ca-certificates.crt").read_bytes()
    entry("etc/ssl/certs/ca-certificates.crt", stat.S_IFREG | 0o444, certs)
    for binary in ("init", "compute_ctl", "object-worker", "engine"):
        if binary != "engine" or (root / binary).exists():
            entry(binary, stat.S_IFREG | 0o555, (root / binary).read_bytes())
    if image is not None:
        image["rootfs_bytes"] = docker_rootfs.add_image(root, entry)
    entry("TRAILER!!!", 0)


def main(folder):
    image = None
    if os.getenv("VM_IMAGE"):
        image = docker_rootfs.export(folder, os.environ["VM_IMAGE"])
    path = folder / "initramfs.cpio.gz"
    with path.open("wb") as output:
        with gzip.GzipFile(fileobj=output, filename="", mode="wb", mtime=0,
                           compresslevel=6 if image else 9) as stream:
            pack(folder, stream, image)
    if image is not None:
        docker_rootfs.write_metadata(path, image)


if __name__ == "__main__":
    try:
        main(Path(sys.argv[1]))
    except (OSError, ValueError, subprocess.CalledProcessError, tarfile.TarError) as exc:
        sys.exit(f"initramfs build failed: {exc}")
