"""Emit Linux newc with stable inode numbers, ownership, ordering and timestamps."""
import gzip
from pathlib import Path
import stat
import sys


def pack(root, archive):
    inode = 0

    def entry(name, mode, data=b"", device=(0, 0)):
        nonlocal inode
        inode += 1
        path = name.encode() + b"\0"
        links = 2 if stat.S_ISDIR(mode) else 1
        fields = (inode, mode, 0, 0, links, 0, len(data), 0, 0, *device, len(path), 0)
        header = b"070701" + b"".join(b"%08x" % field for field in fields)
        archive.write(header + path)
        archive.write(bytes(-(len(header) + len(path)) % 4))
        archive.write(data)
        archive.write(bytes(-len(data) % 4))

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
    entry("TRAILER!!!", 0)


if __name__ == "__main__":
    folder = Path(sys.argv[1])
    with (folder / "initramfs.cpio.gz").open("wb") as output:
        with gzip.GzipFile(fileobj=output, filename="", mode="wb", mtime=0) as stream:
            pack(folder, stream)
