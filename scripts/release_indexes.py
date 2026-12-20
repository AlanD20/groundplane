#!/usr/bin/env python3
"""Publish native image pairs and verify registry-readback platform identities."""
import json
import os
from pathlib import Path
import re
import subprocess

from mysql84_tools import NATIVE_ARCHITECTURES, load_catalog as load_mysql84_catalog


def checked_index(index: dict, children: dict[str, str]) -> None:
    manifests = index.get("manifests", [])
    if len(manifests) != 2:
        raise ValueError("release index must contain exactly two native children")
    seen = set()
    for child in manifests:
        platform = child.get("platform", {})
        arch = platform.get("architecture")
        if (arch not in children or arch in seen or platform.get("os") != "linux"
                or platform.get("variant") not in ((None, "v8") if arch == "arm64" else (None,))
                or child.get("digest") != children[arch].split("@", 1)[1]):
            raise ValueError("registry index differs from the tested native images")
        seen.add(arch)


def output(*args: str) -> str:
    return subprocess.check_output(args, text=True, timeout=120).strip()


def publish_mysql84_catalog(image_root: str, version: str) -> None:
    directory = Path(".tmp/release-images")
    repository = f"{image_root}-mysql84-tools"
    images = []
    for arch in NATIVE_ARCHITECTURES:
        image = json.loads((directory / f"mysql84-{arch}.json").read_bytes())
        reference = image["repository_digest"]
        if (image["architecture"] != arch
                or not re.fullmatch(re.escape(repository) + r"@sha256:[0-9a-f]{64}", reference)):
            raise ValueError("native MySQL Shell publication identity changed")
        observed = json.loads(output("docker", "manifest", "inspect", reference))
        if (observed.get("schemaVersion") != 2 or "manifests" in observed
                or observed.get("config", {}).get("digest") != image["config_digest"]):
            raise ValueError("native MySQL Shell configuration digest changed")
        images.append(image)
    children = {image["architecture"]: image["repository_digest"] for image in images}
    tag = f"{repository}:v{version}"
    subprocess.run(["docker", "manifest", "create", tag, *children.values()], check=True, timeout=120)
    digest = output("docker", "manifest", "push", tag).splitlines()[-1]
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise ValueError("registry did not return a MySQL Shell index digest")
    reference = f"{repository}@{digest}"
    checked_index(json.loads(output("docker", "manifest", "inspect", reference)), children)
    path = directory / "mysql84-release.json"
    with path.open("x") as catalog_file:
        catalog_file.write(json.dumps({"schema": 1, "image": reference, "images": images}, separators=(",", ":")) + "\n")
    load_mysql84_catalog(path)


def main() -> None:
    root, version = os.environ["IMAGE_ROOT"], os.environ["VERSION"]
    scope = os.environ.get("RELEASE_SCOPE", "both")
    if scope not in {"agent", "controller", "both"}:
        raise ValueError("invalid release scope")
    kinds = ("agent",) if scope == "agent" else ("runner", "postgres16")
    if scope == "both":
        kinds = ("agent", *kinds)
    for kind in kinds:
        repository = f"{root}-{kind}-tools" if kind == "postgres16" else f"{root}-{kind}"
        children = {arch: Path(f".tmp/release-images/{kind}-{arch}").read_text().strip()
                    for arch in ("amd64", "arm64")}
        if any(not re.fullmatch(re.escape(repository) + r"@sha256:[0-9a-f]{64}", ref)
               for ref in children.values()) or len(set(children.values())) != 2:
            raise ValueError("native build did not supply two distinct repository digests")
        tag = f"{repository}:v{version}"
        subprocess.run(["docker", "manifest", "create", tag, *children.values()],
                       check=True, timeout=120)
        digest = output("docker", "manifest", "push", tag).splitlines()[-1]
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            raise ValueError("registry did not return an index digest")
        ref = f"{repository}@{digest}"
        checked_index(json.loads(output("docker", "manifest", "inspect", ref)), children)
        if kind == "postgres16":
            natives = {}
            for arch in ("amd64", "arm64"):
                native = json.loads(Path(f".tmp/release-images/postgres16-{arch}.json").read_bytes())
                if (set(native) != {"database_image", "repository_digest", "image_id", "manifest"}
                        or native["repository_digest"] != children[arch]
                        or native["manifest"]["architecture"] != arch
                        or native["manifest"]["os"] != "linux"
                        or not re.fullmatch(r"sha256:[0-9a-f]{64}", native["image_id"])):
                    raise ValueError("managed PostgreSQL native release identity changed")
                remote = json.loads(output("docker", "manifest", "inspect", children[arch]))
                if remote.get("config", {}).get("digest") != native["image_id"]:
                    raise ValueError("managed PostgreSQL native manifest configuration changed")
                natives[arch] = native
            database = natives["amd64"].pop("database_image")
            if natives["arm64"].pop("database_image") != database:
                raise ValueError("native backup tools use different upstream PostgreSQL selections")
            catalog = {"schema": 1, "image": ref, "database_image": database,
                       "images": [natives["amd64"], natives["arm64"]]}
            with Path(".tmp/release-images/postgres16-release.json").open("x") as catalog_file:
                catalog_file.write(json.dumps(catalog, separators=(",", ":")) + "\n")
        with open(os.environ["GITHUB_OUTPUT"], "a") as result:
            result.write(f"{kind}={ref}\n")
    if scope != "agent":
        publish_mysql84_catalog(root, version)


if __name__ == "__main__":
    main()
