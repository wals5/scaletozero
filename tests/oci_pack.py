"""Small offline tests for the Docker exporter and the Linux newc overlay."""
import io
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "vm/guest"))
import docker_rootfs
import initramfs


def unpack(data):
    # Read headers independently of the writer, including four-byte padding.
    offset = 0
    while True:
        header = data[offset:offset + 110]
        assert header[:6] == b"070701"
        fields = [int(header[i:i+8], 16) for i in range(6, 110, 8)]
        offset += 110
        name = data[offset:offset + fields[11] - 1].decode()
        offset = (offset + fields[11] + 3) & ~3
        if name == "TRAILER!!!":
            return
        yield name, (fields, data[offset:offset + fields[6]])
        offset = (offset + fields[6] + 3) & ~3


class ImageTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for file in ("init", "compute_ctl", "object-worker", "ca-certificates.crt", "image.json"):
            (self.root / file).write_bytes(b"guest")

    def pack(self, files):
        with tarfile.open(self.root / "rootfs.tar", "w") as tar:
            for name, kind, content in files:
                item = tarfile.TarInfo(name)
                item.type = kind
                item.mode, item.uid, item.gid = 0o755, 900, 901
                if item.isfile():
                    item.size = len(content)
                else:
                    item.linkname = content
                tar.addfile(item, io.BytesIO(content) if item.isfile() else None)
        archive = io.BytesIO()
        meta = {}
        initramfs.pack(self.root, archive, meta)
        return meta["rootfs_bytes"], archive.getvalue()

    def test_overlay_and_links(self):
        files = [("app", tarfile.DIRTYPE, ""), ("app/tool", tarfile.REGTYPE, b"ELF"),
                 ("app/alias", tarfile.LNKTYPE, "app/tool"), ("bin", tarfile.SYMTYPE, "app"),
                 ("compute_ctl", tarfile.REGTYPE, b"from Docker"),
                 ("etc/resolv.conf", tarfile.REGTYPE, b"from Docker"),
                 ("dev/other", tarfile.CHRTYPE, "")]
        size, data = self.pack(files)
        self.assertEqual(size, 3)
        self.assertEqual(data, self.pack(reversed(files))[1])
        entries = dict(unpack(data))
        self.assertEqual(entries["compute_ctl"][1], b"guest")
        self.assertIn(b"10.0.2.3", entries["etc/resolv.conf"][1])
        self.assertNotIn("dev/other", entries)
        self.assertEqual(entries["tmp"][0][1], stat.S_IFDIR | 0o1777)
        header, body = entries["app/tool"]
        self.assertEqual(header[1:5], [stat.S_IFREG | 0o755, 900, 901, 2])
        self.assertEqual(body, b"ELF")
        self.assertEqual(entries["app/alias"][0][0], header[0])
        self.assertTrue(stat.S_ISLNK(entries["bin"][0][1]))
        self.assertEqual(entries["bin"][1], b"app")

    def test_unsupported_entries(self):
        for item in [("tmp", tarfile.SYMTYPE, "app"), ("worker", tarfile.FIFOTYPE, ""),
                     ("alias", tarfile.LNKTYPE, "absent"), ("a" * 256, tarfile.REGTYPE, b""),
                     ("init", tarfile.DIRTYPE, ""), ("sub/file", tarfile.REGTYPE, b""),
                     ("link", tarfile.SYMTYPE, "a" * 4096), ("../file", tarfile.REGTYPE, b"")]:
            with self.subTest(item=item), self.assertRaises(ValueError):
                self.pack([item])

    def test_newc_size_limit(self):
        # Exercise the 32-bit size field without allocating a 4 GiB fixture.
        def oversized(root, entry):
            entry("too-large", stat.S_IFREG | 0o644, io.BytesIO(), size=1 << 32)

        with patch("docker_rootfs.add_image", oversized), self.assertRaisesRegex(ValueError, "newc limits"):
            initramfs.pack(self.root, io.BytesIO(), {})

    def test_existing_output_is_preserved(self):
        out = self.root / "fixture.cpio.gz"
        script = Path(__file__).resolve().parents[1] / "vm/guest/build-initramfs.sh"
        env = dict(os.environ, VM_IMAGE="fixture", STZ_INITRD_OUTPUT=str(out))
        env.pop("VM_ENGINE", None)
        for path in (out, Path(str(out) + ".json")):
            path.write_bytes(b"existing")
            proc = subprocess.run(["bash", script], env=env, capture_output=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn(b"already exists", proc.stderr)
            self.assertEqual(path.read_bytes(), b"existing")
            path.unlink()

    @patch("docker_rootfs.docker")
    def test_export_uses_id_and_always_removes_container(self, docker):
        image = {"Id": "sha256:immutable", "Os": "linux", "Architecture": "amd64",
                 "Config": {"Entrypoint": ["ignored"], "WorkingDir": "/app", "Env": ["KEY=value"]}}
        docker.side_effect = [json.dumps(image), "owned-id", OSError("export failed"), "owned-id"]
        with self.assertRaisesRegex(OSError, "export failed"):
            docker_rootfs.export(self.root, "test:mutable")
        self.assertEqual(docker.call_args_list[1].args,
                         ("create", "--pull=never", "--entrypoint=/init", image["Id"]))
        docker.assert_called_with("rm", "-v", "owned-id")
        defaults = json.loads((self.root / "image.json").read_text())
        self.assertEqual(defaults["workdir"], "/app")
        self.assertIn("KEY=value", defaults["env"])
        self.assertIn("HOME=/tmp", defaults["env"])
        self.assertNotIn("Entrypoint", defaults)

    @patch("docker_rootfs.docker")
    def test_incompatible_images(self, docker):
        for change in [{"Architecture": "arm64"}, {"Os": "windows"},
                       {"Config": {"Volumes": {"/data": {}}}}, {"Config": {"WorkingDir": "relative"}}]:
            image = {"Id": "unused", "Os": "linux", "Architecture": "amd64", "Config": {}, **change}
            docker.return_value = json.dumps(image)
            with self.subTest(change=change), self.assertRaises(ValueError):
                docker_rootfs.export(self.root, "example")
            self.assertEqual(docker.call_args.args[0:2], ("image", "inspect"))


if __name__ == "__main__":
    unittest.main()
