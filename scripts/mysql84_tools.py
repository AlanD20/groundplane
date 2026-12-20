"""Verify the checksum-protected catalog of native MySQL Shell release images."""
import json
from pathlib import Path
import re


NATIVE_ARCHITECTURES = ("amd64", "arm64")
REFERENCE = re.compile(r"[a-z0-9][a-z0-9._:/-]*@sha256:[0-9a-f]{64}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
MAXIMUM_CATALOG_BYTES = 4096


def load_catalog(path: Path) -> tuple[bytes, dict]:
    with path.open("rb") as source:
        raw = source.read(MAXIMUM_CATALOG_BYTES + 1)
    if not raw or len(raw) > MAXIMUM_CATALOG_BYTES:
        raise ValueError("MySQL Shell catalog is missing or exceeds its bound")
    data = json.loads(raw)
    if (type(data) is not dict or list(data) != ["schema", "image", "images"] or type(data["schema"]) is not int
            or data["schema"] != 1 or not isinstance(data["image"], str) or not REFERENCE.fullmatch(data["image"])
            or type(data["images"]) is not list or len(data["images"]) != 2):
        raise ValueError("MySQL Shell catalog is invalid")
    entries = data["images"]
    for arch, image in zip(NATIVE_ARCHITECTURES, entries, strict=True):
        if (type(image) is not dict or list(image) != ["architecture", "variant", "repository_digest", "config_digest"]
                or image["architecture"] != arch or image["variant"] not in (("", "v8") if arch == "arm64" else ("",))
                or not isinstance(image["repository_digest"], str)
                or not REFERENCE.fullmatch(image["repository_digest"]) or not isinstance(image["config_digest"], str)
                or not DIGEST.fullmatch(image["config_digest"])
                or image["repository_digest"].split("@")[0] != data["image"].split("@")[0]
                or image["repository_digest"] == data["image"] or data["image"].endswith("@" + image["config_digest"])
                or image["repository_digest"].endswith("@" + image["config_digest"])):
            raise ValueError("native MySQL Shell release identity is invalid")
    if (len({entry["repository_digest"] for entry in entries}) != 2
            or len({entry["config_digest"] for entry in entries}) != 2
            or json.dumps(data, separators=(",", ":")).encode() != raw.strip()):
        raise ValueError("MySQL Shell catalog is not canonical")
    return raw, data


def native_reference(catalog: dict, arch: str) -> str:
    for image in catalog["images"]:
        if image["architecture"] == arch:
            return image["repository_digest"]
    raise ValueError("MySQL Shell release does not support this platform")
