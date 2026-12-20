#!/usr/bin/env python3
"""Verified-bundle host orchestration; activation stays in the existing updater."""
from __future__ import annotations

import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess

from controller_bootstrap import GUARD, UNIT, Layout
from controller_release import RELEASE_ROOT, build_metadata
import install_agent
import mysql84_tools
import release_selection
import postgres16_tools


def validate(bundle: Path, version: str, arch: str) -> dict:
    manifest = json.loads((bundle / "bundle.json").read_text())
    if (manifest.get("schema") != 1 or manifest.get("version") != version
            or manifest.get("os") != "linux" or manifest.get("arch") != arch):
        raise ValueError("bundle version/platform does not match requested installation")
    for name, digest in manifest["files"].items():
        path = bundle / name
        if Path(name).name != name or path.is_symlink() or not path.is_file():
            raise ValueError("unsafe bundle member")
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise ValueError(f"bundle member checksum mismatch: {name}")
    for role in ("agent_image", "runner_image", "postgres_image", "postgres_tools_image"):
        if role == "agent_image" and manifest[role] is None:
            continue
        if not re.fullmatch(r"[a-z0-9][a-z0-9._:/-]*@sha256:[0-9a-f]{64}", manifest[role]):
            raise ValueError(f"{role} must be a registry digest")
    metadata = build_metadata((bundle / "controller-release.json").read_bytes())
    if (metadata["controller_version"] != f"controller/v{version}" or metadata["controller_sha256"] !=
            "sha256:" + hashlib.sha256((bundle / "controller").read_bytes()).hexdigest()):
        raise ValueError("Controller does not match its release descriptor")
    postgres_catalog = bundle / "postgres16-release.json"
    if postgres_catalog.name not in manifest["files"] or postgres_catalog.stat().st_size > 16384:
        raise ValueError("managed PostgreSQL catalog is missing or exceeds its bound")
    postgres = json.loads(postgres_catalog.read_bytes())
    if (postgres.get("schema") != 1
            or postgres16_tools.database_runtime_image(postgres.get("database_image", "")) != manifest["postgres_image"]
            or postgres.get("image") != manifest["postgres_tools_image"]
            or [image["manifest"]["architecture"] for image in postgres.get("images", [])] != ["amd64", "arm64"]):
        raise ValueError("managed PostgreSQL catalog does not match the bundle")
    mysql_catalog = bundle / "mysql84-release.json"
    if mysql_catalog.name not in manifest["files"]:
        raise ValueError("MySQL Shell catalog is missing")
    mysql84_tools.load_catalog(mysql_catalog)
    return manifest


def install(bundle: Path, args, manifest: dict, layout: Layout) -> None:
    mode = layout.mode()  # Fail on incomplete recovery authority before any host setup.
    if mode != "native":
        if args.stage_only:
            raise ValueError("--stage-only requires an existing native installation")
        if Path("/usr/local/libexec/groundplane/controller").exists():
            raise ValueError("incompatible installation: guarded updates require native recovery")
    elif args.config:
        raise ValueError("--config is initial-install only; normal updates preserve configuration")
    if shutil.disk_usage(bundle).free < 2 * 1024**3:
        raise ValueError("installation requires at least 2 GiB free; nothing was deleted")
    next_agent = None
    missing_agent = False
    if mode == "native":
        current = install_agent.installed_image()
        missing_agent = current is None
        if (not args.controller_only and not args.stage_only) or missing_agent:
            next_agent = release_selection.agent_image(args.agent_tag)
        manifest["agent_image"] = (current or next_agent) if args.controller_only or args.stage_only else next_agent
    elif manifest["agent_image"] is None:
        manifest["agent_image"] = release_selection.agent_image()
    if args.config:
        configuration = Path(args.config)
        if not configuration.is_file() or configuration.is_symlink():
            raise ValueError("--config must name a regular startup YAML file")
        (bundle / "controller.yaml.example").write_bytes(configuration.read_bytes())
    if mode != "native":
        subprocess.run(["sh", str(bundle / "setup-host.sh")], check=True)
    # Preload the new managed database artifact without replacing any running
    # database. Existing Backings and their retained recovery images stay pinned.
    roles = ("agent_image", "postgres_image", "postgres_tools_image") if mode == "native" else ("agent_image", "runner_image", "postgres_image", "postgres_tools_image")
    for role in roles:
        install_agent.pull_image(manifest[role])
    postgres = json.loads((bundle / "postgres16-release.json").read_bytes())
    postgres16_tools.install(postgres, manifest["arch"])
    _, mysql = mysql84_tools.load_catalog(bundle / "mysql84-release.json")
    install_agent.pull_image(mysql84_tools.native_reference(mysql, manifest["arch"]))
    subprocess.run(["sh", str(bundle / "install-runtime.sh"), str(bundle), args.version,
                     manifest["agent_image"], manifest["runner_image"], args.listen_ip,
                     "1" if args.stage_only else "0", "1" if args.controller_only else "0"], check=True)
    if next_agent is not None and not args.stage_only and not args.controller_only:
        install_agent.install(next_agent, allow_enroll=missing_agent)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True)
    parser.add_argument("--listen-ip", default="127.0.0.1")
    parser.add_argument("--stage-only", action="store_true")
    parser.add_argument("--config")
    parser.add_argument("--controller-only", action="store_true")
    parser.add_argument("--agent-tag")
    args = parser.parse_args()
    address = ipaddress.ip_address(args.listen_ip)
    if address.is_unspecified or address.is_multicast or not (address.is_private or address.is_loopback
                    or address in ipaddress.ip_network("100.64.0.0/10")):
        parser.error("listener must be an explicit trusted private, Tailscale or loopback IP")
    if address.version != 4:
        parser.error("this installer currently accepts an IPv4 listener only")
    if os.geteuid() != 0:
        parser.error("installation requires root")
    arch = {"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(platform.machine())
    bundle = Path(__file__).resolve().parent
    manifest = validate(bundle, args.version, arch)
    install(bundle, args, manifest, Layout(RELEASE_ROOT, GUARD, UNIT, 0))


if __name__ == "__main__":
    main()
