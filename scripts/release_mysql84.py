#!/usr/bin/env python3
"""Build and publish one smoke-tested native MySQL Shell image."""
import argparse
import json
from pathlib import Path
import platform
import re
import subprocess

from mysql84_tools import DIGEST


ROOT = Path(__file__).resolve().parents[1]
ARCHITECTURES = {"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}


def output(*args: str) -> str:
    return subprocess.check_output(args, cwd=ROOT, text=True, timeout=120).strip()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True, help="native release repository:tag")
    parser.add_argument("--output", default=".tmp/release-images")
    args = parser.parse_args()
    arch = ARCHITECTURES.get(platform.machine())
    if platform.system() != "Linux" or arch is None:
        parser.error("build on a native Linux amd64 or arm64 runner")
    if not re.fullmatch(r"[a-z0-9][a-z0-9._:/-]*:[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}", args.image):
        parser.error("an explicit native image tag is required")
    destination = Path(output("bash", "-c",
                              'source scripts/repo-env.sh; repo_temp_dir "$1"', "--", args.output))
    metadata_path = destination / f"mysql84-{arch}.json"
    if metadata_path.exists() or metadata_path.is_symlink():
        parser.error("native release output already exists")
    subprocess.run(["bash", "scripts/build-mysql84-tools.sh", "--image", args.image], cwd=ROOT, check=True)
    inspected, = json.loads(output("docker", "image", "inspect", args.image))
    image_id = inspected["Id"]
    variants = (None, "", "v8") if arch == "arm64" else (None, "")
    if (not DIGEST.fullmatch(image_id) or inspected["Os"] != "linux" or inspected["Architecture"] != arch
            or inspected.get("Variant") not in variants):
        raise ValueError("tested MySQL Shell image differs from the native build platform")
    subprocess.run(["docker", "push", args.image], cwd=ROOT, check=True, timeout=1200)
    repository = args.image.rsplit(":", 1)[0]
    published, = json.loads(output("docker", "image", "inspect", image_id))
    references = [ref for ref in published["RepoDigests"] if ref.startswith(repository + "@")
                  and DIGEST.fullmatch(ref.split("@", 1)[1])]
    if len(references) != 1:
        raise ValueError("published MySQL Shell image did not return one repository digest")
    reference = references[0]
    remote = json.loads(output("docker", "manifest", "inspect", reference))
    config = remote.get("config", {}).get("digest", "")
    manifest = reference.split("@", 1)[1]
    if (remote.get("schemaVersion") != 2 or "manifests" in remote or not DIGEST.fullmatch(config)
            or image_id not in {config, manifest} or config == manifest):
        raise ValueError("published MySQL Shell manifest does not bind the tested native image")
    record = {"architecture": arch, "variant": inspected.get("Variant") or "",
              "repository_digest": reference, "config_digest": config}
    with metadata_path.open("x") as file:
        file.write(json.dumps(record, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
