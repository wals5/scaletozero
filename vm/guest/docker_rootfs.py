"""Convert the filesystem of a stopped Docker container directly into newc."""
from collections import Counter
import hashlib
import json
import os
from pathlib import PurePosixPath
import posixpath
import stat
import sys
import subprocess
import tarfile


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def export(root, ref):
    # Inspect before creating so a missing local tag cannot trigger a pull.
    image = json.loads(docker("image", "inspect", "--format={{json .}}", "--", ref))
    platform = image["Os"] + "/" + image["Architecture"]
    if platform != "linux/amd64":
        raise ValueError(f"VM_IMAGE must be linux/amd64, got {platform}")
    cfg = image["Config"]
    if cfg.get("Volumes"):
        raise ValueError("VM_IMAGE declares VOLUME paths, which docker export cannot include")
    if cfg.get("User") not in (None, "", "65532", "65532:65532"):
        print("VM_IMAGE USER is ignored. The engine runs as UID/GID 65532.", file=sys.stderr)
    workdir = cfg.get("WorkingDir") or "/"
    if not workdir.startswith("/") or "\0" in workdir:
        raise ValueError("VM_IMAGE WORKDIR must be an absolute Linux path")
    workdir = posixpath.normpath(workdir)
    env = [
        "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        "HOME=/tmp", "TMPDIR=/tmp",
    ]
    for value in cfg.get("Env") or []:
        key, sep, _ = value.partition("=")
        if not key or not sep or "\0" in value:
            raise ValueError("VM_IMAGE contains an invalid ENV entry")
        if key not in {"STZ_WORKER_TOKEN", "STZ_API_TOKEN", "STZ_ENGINE_ADDR", "PWD"}:
            env.append(value)
    env.append("PWD=" + workdir)
    (root / "image.json").write_text(json.dumps({"env": env, "workdir": workdir}))

    # Use the inspected ID even if the local tag changes. Never start the
    # container or depend on the image having a default command.
    cid = docker("create", "--pull=never", "--entrypoint=/init", image["Id"])
    try:
        docker("export", "--output", str(root / "rootfs.tar"), cid)
    finally:
        docker("rm", "-v", cid)
    return {"source": ref, "image_id": image["Id"], "platform": platform, "workdir": workdir}


# These entries belong to PID 1 or the guest's virtual filesystems.
DIRECTORIES = {"dev", "proc", "sys", "tmp", "etc", "etc/ssl", "etc/ssl/certs"}
RESERVED = {"init", "compute_ctl", "object-worker", ".stz-image.json", ".dockerenv",
            "etc/hosts", "etc/resolv.conf", "etc/hostname", "etc/ssl/certs/ca-certificates.crt"}


def name_of(raw):
    path = PurePosixPath(raw)
    if path.is_absolute() or ".." in path.parts or str(path) == "TRAILER!!!":
        raise ValueError(f"unsupported rootfs path {raw!r}")
    if any(len(os.fsencode(part)) > 255 for part in path.parts):
        raise ValueError(f"rootfs path component exceeds the Linux filename limit: {raw!r}")
    return str(path)


def append_rootfs(source, entry):
    # Sort independently of the daemon's walk order. Work from the tar file
    # directly so container symlinks are never resolved on the build host.
    members = {}
    for item in source:
        name = name_of(item.name)
        if name == "." or name.split("/", 1)[0] in {"dev", "proc", "sys"}:
            continue
        if name in DIRECTORIES and not item.isdir():
            raise ValueError(f"guest mount point /{name} must be a directory")
        if name in RESERVED and item.isdir():
            raise ValueError(f"guest file /{name} conflicts with an image directory")
        if name in DIRECTORIES or name in RESERVED:
            continue
        if name in members:
            raise ValueError(f"duplicate rootfs entry /{name}")
        members[name] = item

    # A flattened export contains directories, never children underneath
    # a symlink or a file. Linux would silently skip invalid parents.
    for name in members:
        parent = posixpath.dirname(name)
        if parent and parent not in DIRECTORIES and (parent not in members or not members[parent].isdir()):
            raise ValueError(f"rootfs entry /{name} has no parent directory")
    links = Counter(name_of(m.linkname) for m in members.values() if m.islnk())
    total = 0
    inodes = {}
    # Linux requires parents before children, and hard links after their data.
    for name in sorted(members, key=lambda n: (members[n].islnk(), n)):
        item = members[name]
        owner = {"uid": item.uid, "gid": item.gid}
        if item.isdir():
            entry(name, stat.S_IFDIR | item.mode, **owner)
        elif item.issym():
            entry(name, stat.S_IFLNK | item.mode, os.fsencode(item.linkname), **owner)
        elif item.isfile():
            with source.extractfile(item) as data:
                ino = entry(name, stat.S_IFREG | item.mode, data, size=item.size,
                            links=1 + links[name], **owner)
            if links[name]:
                inodes[name] = ino
            total += item.size
        elif item.islnk():
            target = name_of(item.linkname)
            if target not in inodes:
                raise ValueError(f"unsupported hard link /{name} to /{target}")
            original = members[target]
            entry(name, stat.S_IFREG | original.mode, inode=inodes[target],
                  links=1 + links[target], uid=original.uid, gid=original.gid)
        else:
            raise ValueError(f"unsupported special file /{name} in VM_IMAGE")
    return total


def add_image(root, entry):
    entry(".stz-image.json", stat.S_IFREG | 0o400, (root / "image.json").read_bytes())
    with tarfile.open(root / "rootfs.tar", "r:") as source:
        return append_rootfs(source, entry)


def write_metadata(output, info):
    digest = hashlib.sha256()
    with output.open("rb") as data:
        for block in iter(lambda: data.read(1 << 20), b""):
            digest.update(block)
    info["initrd_sha256"] = digest.hexdigest()
    output.with_name(output.name + ".json").write_text(json.dumps(info, sort_keys=True) + "\n")
