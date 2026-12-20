#!/usr/bin/env python3
"""Build a native release archive; never publish it or contact a target host."""
from __future__ import annotations

import argparse
import base64
import gzip
import hashlib
import io
import json
from pathlib import Path
import platform
import re
import subprocess
import tarfile

import deploy
from mysql84_tools import load_catalog as load_mysql84_catalog
from postgres16_tools import database_runtime_image
from controller_release import build_metadata
from release_postgres16 import load_catalog

ROOT = Path(__file__).resolve().parents[1]
VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+(?:[-.][0-9A-Za-z.-]+)?")
IMAGE = re.compile(r"[a-z0-9][a-z0-9._:/-]*@sha256:[0-9a-f]{64}")
ARCHES = {"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}


def payload(version: str, agent: str | None, runner: str, arch: str,
            postgres_catalog: bytes, mysql_catalog: bytes) -> dict[str, bytes]:
    sources = [deploy.CONTROLLER, deploy.CONTROLLER_METADATA, deploy.CLI,
               deploy.RELEASE_STAGER, deploy.BOOTSTRAP_HELPER, deploy.UPDATE_CLIENT,
               deploy.CONTROLLER_UNIT, deploy.TMPFILES, deploy.CONFIG_EXAMPLE,
               ROOT / "openapi.json",
               ROOT / "scripts" / "install_bundle.py", ROOT / "scripts" / "install_agent.py",
               ROOT / "scripts" / "postgres16_tools.py",
               ROOT / "scripts" / "mysql84_tools.py",
               ROOT / "scripts" / "release_selection.py"]
    files = {source.name: source.read_bytes() for source in sources}
    metadata = build_metadata(files["controller-release.json"])
    if metadata["controller_version"] != f"controller/v{version}":
        raise ValueError("Controller metadata version differs from requested release")
    if metadata["controller_sha256"] != "sha256:" + hashlib.sha256(files["controller"]).hexdigest():
        raise ValueError("Controller bytes differ from build metadata")
    files["install-runtime.sh"] = deploy.REMOTE_INSTALL.encode()
    files["setup-host.sh"] = deploy.REMOTE_SETUP.encode()
    files["postgres16-release.json"] = postgres_catalog
    files["mysql84-release.json"] = mysql_catalog
    postgres = json.loads(postgres_catalog)
    manifest = {"schema": 1, "version": version, "os": "linux", "arch": arch,
                "agent_image": agent, "runner_image": runner,
                "postgres_image": database_runtime_image(postgres["database_image"]),
                "postgres_tools_image": postgres["image"],
                "files": {name: hashlib.sha256(data).hexdigest() for name, data in files.items()}}
    files["bundle.json"] = (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode()
    return files


def write_archive(destination: Path, files: dict[str, bytes]) -> None:
    # Stable archive headers; build once and distribute these exact bytes.
    with destination.open("xb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as compressed:
            with tarfile.open(fileobj=compressed, mode="w") as archive:
                for name, data in sorted(files.items()):
                    member = tarfile.TarInfo(name)
                    member.size, member.mtime = len(data), 0
                    member.mode = 0o700 if name in ("controller", "groundplane") else 0o600
                    archive.addfile(member, io.BytesIO(data))


def write_release_archives(destination: Path, files: dict[str, bytes]) -> None:
    """Keep bootstrap's Agent selection out of independently selectable Controller assets."""
    selected = [(destination, files)]
    manifest = json.loads(files["bundle.json"])
    if manifest["agent_image"] is not None:
        controller = destination.parent / "controller" / destination.name
        controller.parent.mkdir(exist_ok=True)
        manifest["agent_image"] = None
        scoped = dict(files, **{"bundle.json": (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode()})
        selected.append((controller, scoped))
    for archive, payload_files in selected:
        write_archive(archive, payload_files)
        checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
        with archive.with_suffix(archive.suffix + ".sha256").open("x") as out:
            out.write(f"{checksum}  {archive.name}\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True)
    parser.add_argument("--agent-image", help="published repository@sha256:digest; omitted for Controller-only")
    parser.add_argument("--controller-only", action="store_true")
    parser.add_argument("--runner-image", required=True, help="published repository@sha256:digest")
    parser.add_argument("--postgres16-release", required=True, help="native-pair managed PostgreSQL release catalog")
    parser.add_argument("--mysql84-release", required=True, help="native-pair MySQL Shell release catalog")
    parser.add_argument("--output", default=".tmp/releases", help="new artifacts below repository .tmp")
    args = parser.parse_args()
    if not VERSION.fullmatch(args.version) or len(args.version) > 100:
        parser.error("version must be an explicit numeric release, not dev/latest")
    if bool(args.agent_image) == args.controller_only:
        parser.error("supply --agent-image for both components, or --controller-only without it")
    if any(not IMAGE.fullmatch(ref) for ref in (args.agent_image, args.runner_image) if ref is not None):
        parser.error("Agent and Runner images must be immutable registry references")
    if platform.system() != "Linux" or platform.machine() not in ARCHES:
        parser.error("build natively on Linux amd64 or arm64; emulation is not qualification")
    # Reuse the canonical path validator, including its symlink rejection.
    output = subprocess.check_output(
        ["bash", "-c", 'source scripts/repo-env.sh; repo_temp_dir "$1"', "--", args.output],
        cwd=ROOT, text=True).strip()
    destination = Path(output) / f"groundplane-{args.version}-linux-{ARCHES[platform.machine()]}.tar.gz"
    checksum_path = destination.with_suffix(destination.suffix + ".sha256")
    if any(path.exists() or path.is_symlink() for path in (destination, checksum_path)):
        parser.error(f"release already exists; choose a new version or output directory: {destination}")
    deploy.require_capacity(ROOT)
    environment = deploy.build_environment() | {
        "GOMAXPROCS": "2", "CGO_ENABLED": "0", "GOFLAGS": "-p=2 -trimpath",
        "GOOS": "linux", "GOARCH": ARCHES[platform.machine()], "GOAMD64": "v1", "GOARM64": "v8.0",
        "GP_CONSOLE_RELEASE": f"console/v{args.version}",
    }
    postgres_catalog, _ = load_catalog(Path(args.postgres16_release), published=True)
    environment["POSTGRES16_RELEASE_BASE64"] = base64.b64encode(postgres_catalog).decode("ascii")
    mysql_catalog, _ = load_mysql84_catalog(Path(args.mysql84_release))
    environment["MYSQL84_RELEASE_BASE64"] = base64.b64encode(mysql_catalog).decode("ascii")
    if subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=normal"], cwd=ROOT):
        raise ValueError("release Controller requires a clean source checkout")
    source_commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    subprocess.run(["bash", "scripts/repo-env.sh", "make", "controller", "cli", f"VERSION=controller/v{args.version}",
                    "SOURCE_KIND=release", f"SOURCE_COMMIT={source_commit}"],
                   cwd=ROOT, env=environment, check=True)
    files = payload(args.version, args.agent_image, args.runner_image, ARCHES[platform.machine()],
                    postgres_catalog, mysql_catalog)
    write_release_archives(destination, files)
    checksum = hashlib.sha256(destination.read_bytes()).hexdigest()
    print(f"Bundle: {destination}\nSHA256: {checksum}")
    print("Not published. Qualify these exact artifacts before uploading release assets.")


if __name__ == "__main__":
    main()
