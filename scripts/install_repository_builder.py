#!/usr/bin/env python3
"""Provision the opt-in native repository builder without activating it."""
from __future__ import annotations

import argparse
import errno
import fcntl
import grp
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import platform
import pwd
import re
import shutil
import stat
import struct
import subprocess
import sys
import tarfile
import tempfile


BUILDKIT_VERSION = "v0.35.1"
BPFTOOL_VERSION = "v7.7.0"
BUILDKIT_SHA256 = {
    "amd64": "b248c2b91698aafef11818fe8b681dc5e341581f7d5676709ff45ca1f29b0408",
    "arm64": "46c7d1799250bd8b31266ed718715ab9d3464bad0455d5bfbe48e2eeb92ca965",
}
BPFTOOL_SHA256 = {
    "amd64": "09150596f09356b0ff632dd7f9856e0ea86bf96b269e9bc94278d9a9432a268c",
    "arm64": "d68443d945c146080151eb215bebaa400294ab7ada22af4f5d0a940f5992b9d9",
}
ARCH = {"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}
TOOLS_ROOT = Path("/usr/local/lib/groundplane")
TOOLS = TOOLS_ROOT / f"repository-builder-{BUILDKIT_VERSION}-bpftool-{BPFTOOL_VERSION}"
DATA_BASE = Path("/var/lib/groundplane")
DATA = DATA_BASE / "repository-build"
ACCOUNT = "gp-repository-builder"
NOLOGIN = "/usr/sbin/nologin"
START, COUNT = 1900000000, 65536
END = START + COUNT - 1
MAX_ARCHIVE = 256 << 20
MAX_METADATA = 1 << 20
MAX_BUDGET = 32 << 30
COPY_SIZE = 1 << 20
CONTROL_ENV = {"LANG": "C", "LC_ALL": "C", "PATH": "/usr/sbin:/usr/bin:/sbin:/bin"}
REQUIRED = (
    "/usr/bin/systemctl", "/usr/bin/systemd-run", "/usr/bin/rootlesskit",
    "/usr/bin/slirp4netns", "/usr/bin/prlimit", "/usr/bin/newuidmap", "/usr/bin/newgidmap",
    "/usr/sbin/setcap", "/usr/sbin/usermod", "/usr/sbin/useradd", NOLOGIN,
)


def trusted_directory(path: Path) -> None:
    if not path.is_absolute() or path.resolve(strict=True) != path:
        raise ValueError(f"{path} must be a canonical host directory")
    for parent in (path, *path.parents):
        info = parent.stat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
            raise ValueError(f"{parent} is not a trusted root directory")


def protected_bytes(path: Path, mode: int | None = None) -> bytes:
    trusted_directory(path.parent)
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022
            or info.st_size > MAX_METADATA
            or (mode is not None and (info.st_gid != 0 or stat.S_IMODE(info.st_mode) != mode))):
        raise ValueError(f"{path} is not a protected regular file")
    return path.read_bytes()


def runner_pools(configuration: bytes) -> dict[str, tuple[int, int]]:
    try:
        import yaml
    except ImportError as error:
        raise ValueError("the system Python needs python3-yaml to verify Runner ID pools") from error

    def field(mapping, name):
        if not isinstance(mapping, yaml.MappingNode):
            raise ValueError("Controller Runner ID pools require an explicit YAML mapping")
        matches = [value for key, value in mapping.value
                   if isinstance(key, yaml.ScalarNode) and key.value == name]
        if len(matches) != 1:
            raise ValueError(f"Controller configuration must explicitly name one {name}")
        return matches[0]

    try:
        runner = field(yaml.compose(configuration, Loader=yaml.SafeLoader), "runner")
        pools = {}
        for key in ("host_uid_range", "subuid_range", "subgid_range"):
            node = field(runner, key)
            if not isinstance(node, yaml.ScalarNode) or node.tag != "tag:yaml.org,2002:str":
                raise ValueError(f"Controller runner.{key} must name an inclusive range")
            match = re.fullmatch(r"(0|[1-9][0-9]{0,9})-(0|[1-9][0-9]{0,9})", node.value)
            if match is None:
                raise ValueError(f"Controller runner.{key} must name a canonical inclusive range")
            first, last = map(int, match.groups())
            if first > last or last >= 1 << 32:
                raise ValueError(f"Controller runner.{key} has an invalid ID range")
            pools[key] = (first, last)
    except yaml.YAMLError:
        raise ValueError("Controller configuration could not be read as a single YAML document") from None
    if any(first <= END and START <= last for first, last in pools.values()):
        raise ValueError("repository builder subordinate IDs overlap a configured Runner pool")
    return pools


def subordinate_entry(content: str, uid: int | None) -> bool:
    names = {ACCOUNT} if uid is None else {ACCOUNT, str(uid)}
    found = False
    for line in content.splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        parts = line.split(":")
        if len(parts) != 3 or not parts[0] or not all(
            re.fullmatch(r"[0-9]{1,10}", value) for value in parts[1:]
        ):
            raise ValueError("cannot verify an existing subordinate ID allocation")
        name, first, count = parts[0], int(parts[1]), int(parts[2])
        if count <= 0 or first + count > 1 << 32:
            raise ValueError("cannot verify an existing subordinate ID allocation")
        numeric_uid = uid is not None and re.fullmatch(r"[0-9]{1,10}", name) and int(name) == uid
        if name in names or numeric_uid:
            if found or first != START or count != COUNT:
                raise ValueError("repository builder account has an unexpected subordinate mapping")
            found = True
        elif first <= END and START < first + count:
            raise ValueError("repository builder subordinate IDs overlap an existing account")
    return found


def trusted_executable(path: Path) -> Path:
    trusted_directory(path.parent)
    resolved = path.resolve(strict=True)
    trusted_directory(resolved.parent)
    info = resolved.stat()
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022
            or not info.st_mode & stat.S_IXUSR):
        raise ValueError(f"{path} is not a trusted executable")
    return resolved


def run(*arguments: str, timeout: int = 30) -> None:
    subprocess.run(arguments, check=True, timeout=timeout, env=CONTROL_ENV, stdin=subprocess.DEVNULL)


SUBORDINATE_FILES = {name: Path(f"/etc/{name}") for name in ("subuid", "subgid")}


def verify_subordinate_mappings(uid: int) -> None:
    if not all(subordinate_entry(protected_bytes(path).decode(), uid) for path in SUBORDINATE_FILES.values()):
        raise ValueError("repository builder subordinate mappings were not retained")


def ensure_account(pools: dict[str, tuple[int, int]]) -> tuple[int, int]:
    try:
        user = pwd.getpwnam(ACCOUNT)
    except KeyError:
        try:
            grp.getgrnam(ACCOUNT)
        except KeyError:
            pass
        else:
            raise ValueError("the repository builder group already exists without its account")
        for path in SUBORDINATE_FILES.values():
            if subordinate_entry(protected_bytes(path).decode(), None):
                raise ValueError("orphan subordinate allocation for the repository builder account")
        run("/usr/sbin/useradd", "--system", "--user-group", "--no-create-home",
            "--home-dir", "/nonexistent", "--shell", NOLOGIN, ACCOUNT)
        user = pwd.getpwnam(ACCOUNT)

    group = grp.getgrnam(ACCOUNT)
    accounts = pwd.getpwall()
    groups = grp.getgrall()
    if (user.pw_uid == 0 or user.pw_gid == 0 or group.gr_gid != user.pw_gid
            or group.gr_mem or os.getgrouplist(ACCOUNT, user.pw_gid) != [user.pw_gid]
            or any(owner.pw_name != ACCOUNT and (owner.pw_gid == user.pw_gid or owner.pw_uid == user.pw_uid)
                   for owner in accounts)
            or any(owner.gr_name != ACCOUNT and owner.gr_gid == user.pw_gid for owner in groups)
            or any(START <= owner.pw_uid <= END or START <= owner.pw_gid <= END for owner in accounts)
            or any(START <= owner.gr_gid <= END for owner in groups)
            or user.pw_dir != "/nonexistent" or user.pw_shell != NOLOGIN
            or any(first <= user.pw_uid <= last or first <= user.pw_gid <= last for first, last in pools.values())):
        raise ValueError("the repository builder requires a dedicated account outside the Runner pools")

    for name, path in SUBORDINATE_FILES.items():
        if not subordinate_entry(protected_bytes(path).decode(), user.pw_uid):
            run("/usr/sbin/usermod", f"--add-{name}s", f"{START}-{END}", ACCOUNT)
    verify_subordinate_mappings(user.pw_uid)
    return user.pw_uid, user.pw_gid


def copy_bounded(source, output, maximum: int) -> str:
    digest = hashlib.sha256()
    size = 0
    while chunk := source.read(COPY_SIZE):
        size += len(chunk)
        if size > maximum:
            raise ValueError("repository builder artifact exceeds its size limit")
        if output is not None:
            output.write(chunk)
        digest.update(chunk)
    if not size:
        raise ValueError("repository builder artifact is empty")
    return digest.hexdigest()


def stage_archive(workspace: Path, offline: Path | None, url: str, checksum: str) -> Path:
    name = url.rsplit("/", 1)[-1]
    archive = workspace / name
    if offline is not None:
        descriptor = os.open(offline / name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(descriptor, "rb") as source, archive.open("xb") as output:
            if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
                raise ValueError(f"{name} must be a regular archive")
            digest = copy_bounded(source, output, MAX_ARCHIVE)
    else:
        run("/usr/bin/curl", "--disable", "--fail", "--silent", "--show-error", "--location",
            "--proto", "=https", "--proto-redir", "=https", "--max-redirs", "3",
            "--connect-timeout", "20", "--max-time", "180", "--max-filesize", str(MAX_ARCHIVE),
            "--output", str(archive), url, timeout=195)
        if not 0 < archive.stat().st_size <= MAX_ARCHIVE:
            raise ValueError(f"{name} is empty or exceeds its size limit")
        with archive.open("rb") as source:
            digest = copy_bounded(source, None, MAX_ARCHIVE)
    if digest != checksum:
        raise ValueError(f"{name} does not match the pinned SHA-256")
    return archive


def stage_tools(workspace: Path, offline: Path | None, architecture: str) -> None:
    buildkit = stage_archive(
        workspace, offline,
        f"https://github.com/moby/buildkit/releases/download/{BUILDKIT_VERSION}/buildkit-{BUILDKIT_VERSION}.linux-{architecture}.tar.gz",
        BUILDKIT_SHA256[architecture],
    )
    bpftool = stage_archive(
        workspace, offline,
        f"https://github.com/libbpf/bpftool/releases/download/{BPFTOOL_VERSION}/bpftool-{BPFTOOL_VERSION}-{architecture}.tar.gz",
        BPFTOOL_SHA256[architecture],
    )
    for path, names in ((buildkit, ("bin/buildctl", "bin/buildkitd", "bin/buildkit-runc")), (bpftool, ("bpftool",))):
        with tarfile.open(path, "r:gz") as archive:
            members = archive.getmembers()
            for name in names:
                matches = [member for member in members if member.name == name]
                member = matches[0] if len(matches) == 1 else None
                if member is None or not member.isfile() or not 0 < member.size <= MAX_ARCHIVE:
                    raise ValueError(f"invalid executable member {name} in pinned release archive")
                with archive.extractfile(member) as source, (workspace / Path(name).name).open("xb") as output:
                    copy_bounded(source, output, member.size)


def ensure_directory(path: Path, mode: int, group: int = 0) -> None:
    try:
        path.mkdir(mode=mode)
    except FileExistsError:
        pass
    else:
        os.chown(path, 0, group)
        path.chmod(mode)
    info = path.lstat()
    if (not stat.S_ISDIR(info.st_mode) or (info.st_uid, info.st_gid) != (0, group)
            or stat.S_IMODE(info.st_mode) != mode or path.resolve(strict=True) != path):
        raise ValueError(f"will not reuse an unexpected directory at {path}")


def verify_executable(source: Path, installed: Path, mode: int, group: int, expected_cap: bytes | None) -> None:
    info = installed.lstat()
    if (not stat.S_ISREG(info.st_mode) or (info.st_uid, info.st_gid) != (0, group)
            or stat.S_IMODE(info.st_mode) != mode or info.st_size != source.stat().st_size):
        raise ValueError(f"will not reuse an unexpected executable at {installed}")
    try:
        actual_cap = os.getxattr(installed, "security.capability", follow_symlinks=False)
    except OSError as error:
        if error.errno != errno.ENODATA:
            raise
        actual_cap = None
    with source.open("rb") as expected, installed.open("rb") as actual:
        matches = copy_bounded(expected, None, MAX_ARCHIVE) == copy_bounded(actual, None, MAX_ARCHIVE)
    if actual_cap != expected_cap or not matches:
        raise ValueError(f"will not reuse a differing executable at {installed}")


def exact_executable(source: Path, installed: Path, mode: int, group: int, capability: tuple[str, int] | None) -> None:
    expected_cap = None if capability is None else struct.pack("<IIIII", 0x02000001, 1 << capability[1], 0, 0, 0)
    if capability is not None and os.statvfs(installed.parent).f_flag & os.ST_NOSUID:
        raise ValueError("the repository builder tool directory disables file capabilities")
    if os.path.lexists(installed):
        verify_executable(source, installed, mode, group, expected_cap)
        return
    with tempfile.NamedTemporaryFile(dir=installed.parent, prefix=".candidate-") as candidate:
        with source.open("rb") as content:
            copy_bounded(content, candidate, MAX_ARCHIVE)
        candidate.flush()
        os.fchown(candidate.fileno(), 0, group)
        os.fchmod(candidate.fileno(), mode)
        if capability is not None:
            run("/usr/sbin/setcap", f"{capability[0]}=ep", candidate.name)
        verify_executable(source, Path(candidate.name), mode, group, expected_cap)
        os.fsync(candidate.fileno())
        os.link(candidate.name, installed, follow_symlinks=False)


def sync_directories(*directories: Path) -> None:
    for path in directories:
        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def companion_bytes(args) -> bytes:
    resolver = ipaddress.IPv4Address(args.resolver)
    denied = [ipaddress.ip_network(value, strict=True) for value in args.deny_network]
    if not resolver.is_global or resolver.is_multicast or any(resolver in network for network in denied):
        raise ValueError("the repository builder resolver must be a routable allowed IPv4 address")
    if not (10 <= args.cpu_percent <= 1600 and 128 << 20 <= args.memory_bytes <= MAX_BUDGET
            and 16 << 20 <= args.storage_bytes <= MAX_BUDGET and 1 << 20 <= args.output_bytes <= MAX_BUDGET):
        raise ValueError("repository builder CPU, memory, storage, or output budget is out of range")
    # JSON is a YAML subset and prevents operator values from introducing YAML syntax.
    return (json.dumps({
        "user": ACCOUNT, "state_root": str(DATA / "state"), "staging_root": str(DATA / "staging"),
        "buildctl": str(TOOLS / "buildctl"), "buildkitd": str(TOOLS / "buildkitd"), "bpftool": str(TOOLS / "bpftool"),
        "resolver": str(resolver), "denied_networks": [str(network) for network in denied],
        "cpu_percent": args.cpu_percent, "memory_bytes": args.memory_bytes,
        "storage_bytes": args.storage_bytes, "output_bytes": args.output_bytes,
    }, indent=2) + "\n").encode()


def provision(args) -> None:
    architecture = ARCH.get(platform.machine())
    if os.geteuid() != 0 or platform.system() != "Linux" or architecture is None:
        raise ValueError("repository builder provisioning requires root on native Linux amd64 or arm64")
    if not Path("/sys/fs/cgroup/cgroup.controllers").is_file() or not stat.S_ISCHR(Path("/dev/net/tun").stat().st_mode):
        raise ValueError("repository builds require cgroup v2 and /dev/net/tun")
    os.umask(0o077)
    configuration = args.controller_config.absolute()
    pools = runner_pools(protected_bytes(configuration))
    companion = configuration.with_name(configuration.name + ".repository-build.yaml")
    expected = companion_bytes(args)
    trusted_directory(DATA_BASE)
    trusted_directory(TOOLS_ROOT.parent)
    trusted_directory(Path("/run"))
    for executable in REQUIRED + (("/usr/bin/curl",) if args.artifact_dir is None else ()):
        trusted_executable(Path(executable))
    lock = os.open("/run/groundplane-repository-builder-install.lock",
                   os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    with os.fdopen(lock, "wb") as lease:
        info = os.fstat(lease.fileno())
        if not stat.S_ISREG(info.st_mode) or (info.st_uid, info.st_gid) != (0, 0) or stat.S_IMODE(info.st_mode) != 0o600:
            raise ValueError("repository builder installation lock has unexpected ownership")
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if os.path.lexists(companion) and protected_bytes(companion, 0o600) != expected:
            raise ValueError("will not replace a differing repository build companion")
        if shutil.disk_usage(DATA_BASE).free < MAX_ARCHIVE * 3:
            raise ValueError("insufficient free disk space for verified repository builder staging")
        with tempfile.TemporaryDirectory(dir=DATA_BASE, prefix=".repository-builder-install-") as stage:
            workspace = Path(stage)
            stage_tools(workspace, args.artifact_dir, architecture)
            uid, group = ensure_account(pools)
            for directory in (TOOLS_ROOT, TOOLS):
                ensure_directory(directory, 0o755)
            ensure_directory(TOOLS / "idmap", 0o750, group)
            for name in ("buildctl", "buildkitd", "buildkit-runc", "bpftool"):
                exact_executable(workspace / name, TOOLS / name, 0o755, 0, None)
            for name, capability in (("newuidmap", ("cap_setuid", 7)), ("newgidmap", ("cap_setgid", 6))):
                source = trusted_executable(Path("/usr/bin") / name)
                exact_executable(source, TOOLS / "idmap" / name, 0o750, group, capability)
            for directory in (DATA, DATA / "state", DATA / "staging"):
                ensure_directory(directory, 0o700)
        if runner_pools(protected_bytes(configuration)) != pools:
            raise ValueError("Controller Runner allocation changed during repository builder installation")
        verify_subordinate_mappings(uid)
        sync_directories(TOOLS / "idmap", TOOLS, TOOLS_ROOT, TOOLS_ROOT.parent,
                         DATA / "state", DATA / "staging", DATA, DATA_BASE)
        if not os.path.lexists(companion):
            with tempfile.NamedTemporaryFile(dir=configuration.parent, prefix=".repository-build-") as candidate:
                candidate.write(expected)
                candidate.flush()
                os.fsync(candidate.fileno())
                os.link(candidate.name, companion, follow_symlinks=False)
            sync_directories(configuration.parent)
        if protected_bytes(companion, 0o600) != expected:
            raise ValueError("the repository build companion changed during installation")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--controller-config", type=Path, default=Path("/etc/groundplane/controller.yaml"))
    parser.add_argument("--artifact-dir", type=Path, help="directory with the original pinned release archives")
    parser.add_argument("--resolver", default="1.1.1.1")
    parser.add_argument("--deny-network", action="append", default=[], metavar="CIDR")
    parser.add_argument("--cpu-percent", type=int, default=100)
    parser.add_argument("--memory-bytes", type=int, default=1024 << 20)
    parser.add_argument("--storage-bytes", type=int, default=640 << 20)
    parser.add_argument("--output-bytes", type=int, default=384 << 20)
    args = parser.parse_args()
    try:
        provision(args)
    except (OSError, ValueError, subprocess.SubprocessError, tarfile.TarError) as error:
        print(f"Repository builder installation stopped: {error}", file=sys.stderr)
        raise SystemExit(1) from None
    print("Repository builder provisioned. Controller restart was not requested.")


if __name__ == "__main__":
    main()
