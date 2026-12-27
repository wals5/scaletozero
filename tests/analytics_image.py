"""Build an offline Linux amd64 image from the installed analytics dependencies."""
import argparse
import importlib.metadata
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import sysconfig
import tempfile

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples/analytics"
IGNORED = shutil.ignore_patterns("__pycache__", "*.pyc", "site-packages", "dist-packages")
ENGINES = {"sqlite": [], "duckdb": ["duckdb"], "spark": ["pyspark", "py4j"]}


def executable(name):
    path = shutil.which(name)
    if not path:
        raise SystemExit(f"Missing {name} on PATH for the analytics VM image")
    return Path(path)


def populate(root, engine, migration=False):
    def copy(source, dest=None):
        source = Path(source)
        target = root / (dest or str(source).lstrip("/"))
        target.parent.mkdir(exist_ok=True, parents=True)
        if source.is_dir():
            shutil.copytree(source, target, ignore=IGNORED)
        else:
            shutil.copyfile(source, target)
            target.chmod(source.stat().st_mode & 0o777)
        return target

    python = Path(sys.executable).resolve()
    copy(python, "usr/bin/python3")
    stdlib = Path(sysconfig.get_path("stdlib"))
    copy(stdlib, "usr/lib/" + stdlib.name)
    packages = ENGINES[engine].copy()
    if migration:
        # The Go test supplies the SQL fixture as a Python command.
        if engine == "duckdb":
            packages.append("numpy")  # Required for Python scalar UDFs.
    else:
        copy(EXAMPLES / "server.py", "app/server.py")
        copy(EXAMPLES / "sales.csv", "app/sales.csv")
        packages += ["boto3", "botocore", "s3transfer", "jmespath", "python-dateutil", "six", "urllib3"]
    for name in packages:
        try:
            dist = importlib.metadata.distribution(name)
        except importlib.metadata.PackageNotFoundError:
            requirements = "numpy==2.2.6" if name == "numpy" else "-r examples/analytics/requirements.txt"
            raise SystemExit(f"Missing {name}. Run python3 -m pip install {requirements}")
        for item in dist.files:
            if ".." in item.parts or "__pycache__" in item.parts or item.suffix == ".pyc":
                continue
            copy(dist.locate_file(item), "opt/packages/" + str(item))
    tools = []
    if engine == "spark":
        java = executable("java").resolve().parents[1]
        for subdir in ("bin", "conf", "lib"):
            copy(java / subdir, "opt/java/" + subdir)
        for name in ("bash", "env", "dirname", "uname", "id", "getent", "head", "chmod", "rm", "ls", "whoami", "tty"):
            tools.append(executable(name))
            copy(tools[-1], "usr/bin/" + name)
        (root / "bin").symlink_to("usr/bin")
        (root / "usr/bin/sh").symlink_to("bash")
    # Supply runtime dependencies at the paths used by the ELF loader.
    libraries = [python, *tools, *root.rglob("*.so")]
    if engine == "spark":
        libraries.append(root / "opt/java/bin/java")
    for line in subprocess.check_output(["ldd", *libraries], text=True).splitlines():
        if line.endswith(":") or not line.strip():
            continue
        lib = line.split("=>")[-1].strip().split()[0]
        if lib.startswith("/") and not Path(lib).is_relative_to(root):
            # A relocatable CPython may find libpython relative to its
            # original executable. The guest has no host ld.so.cache.
            if Path(lib).name.startswith("libpython"):
                copy(lib, "usr/lib/" + Path(lib).name)
            else:
                copy(lib)
    etc = root / "etc"
    etc.mkdir(exist_ok=True)
    (etc / "passwd").write_text("compute:x:65532:65532:Compute:/tmp:/bin/sh\n")
    (etc / "group").write_text("compute:x:65532:\n")
    for path in root.rglob("*"):
        if not path.is_symlink():
            path.chmod(0o755 if path.is_dir() or path.stat().st_mode & 0o111 else 0o644)


def build(engine, tag, *, migration=False):
    if platform.system() != "Linux" or platform.machine() != "x86_64":
        raise SystemExit("Packaging the local analytics environment requires Linux x86-64")
    executable("docker")
    executable("ldd")
    if engine == "spark":
        executable("java")
    with tempfile.TemporaryDirectory() as folder:
        context = Path(folder)
        populate(context / "rootfs", engine, migration)
        spec = """FROM scratch
COPY rootfs /
ENV PATH=/usr/bin PYTHONPATH=/opt/packages PYTHONHOME=/usr PYTHONDONTWRITEBYTECODE=1 HOME=/tmp
WORKDIR /app
"""
        if engine == "spark":
            spec += """ENV SPARK_HOME=/opt/packages/pyspark JAVA_HOME=/opt/java SPARK_LOCAL_IP=127.0.0.1 SPARK_LOCAL_HOSTNAME=localhost SPARK_USER=compute
ENV JAVA_TOOL_OPTIONS="-Djava.net.preferIPv4Stack=true -XX:TieredStopAtLevel=1 -XX:+UseSerialGC"
"""
        (context / "Dockerfile").write_text(spec)
        subprocess.run(["docker", "build", "--network=none", "-t", tag, context], check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("engine", choices=ENGINES)
    parser.add_argument("--migration", action="store_true", help="package the SQL migration test runtime")
    parser.add_argument("tag")
    args = parser.parse_args()
    if args.engine == "sqlite" and not args.migration:
        parser.error("sqlite requires --migration")
    build(args.engine, args.tag, migration=args.migration)
