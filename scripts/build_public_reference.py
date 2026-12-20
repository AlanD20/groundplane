#!/usr/bin/env python3
"""Publish the operator documentation and its machine-readable index."""

import posixpath
import re
from pathlib import Path
from urllib.parse import quote, urlsplit, urlunsplit


SITE = "https://gp.aland20.com"
REPOSITORY = "https://github.com/AlanD20/groundplane"

# Only these source files become part of the site. Keep this list aligned with
# the operator and feature sections of docs/README.md.
GUIDES = (
    "docs/README.md",
    "docs/deployment.md",
    "docs/mvp.md",
    "docs/capabilities.md",
    "docs/api-cli.md",
    "docs/blueprint.md",
)
FEATURES = (
    "docs/features/platform.md",
    "docs/features/hierarchy.md",
    "docs/features/console-and-api.md",
    "docs/features/operator-chat.md",
    "docs/features/components.md",
    "docs/features/router-template.md",
    "docs/features/services-and-releases.md",
    "docs/features/blueprints.md",
    "docs/features/backing-services.md",
    "docs/features/storage-and-entries.md",
    "docs/features/secrets-and-connectors.md",
    "docs/features/setup-scripts.md",
    "docs/features/tasks-and-logs.md",
    "docs/features/monitoring.md",
    "docs/features/backups.md",
    "docs/features/runners.md",
    "docs/features/pr-previews.md",
    "docs/features/upgrade-safety.md",
)
EXAMPLES = ("examples/gp-demo/README.md", "CHANGELOG.md")
DOWNLOADS = {
    "openapi.json": "OpenAPI schema",
    "examples/gp-demo/blueprint/groundplane.yml": "Demo Blueprint",
    "examples/github-actions/groundplane-build.yml": "GitHub Actions workflow",
}
MAINTAINER_SECTIONS = {
    "docs/README.md": "## Maintainers",
    "docs/api-cli.md": "## For maintainers",
    "docs/blueprint.md": "## Implementation references",
    "docs/deployment.md": "## Maintainer deployment helper",
}
SITE_PATHS = set(GUIDES + FEATURES + EXAMPLES) | DOWNLOADS.keys()

# Preserve inline code and fenced examples while updating prose links.
INLINE = re.compile(
    r"(?P<code>(?P<ticks>`+).*?(?P=ticks))"
    r"|(?P<link>!?\[(?P<label>[^\[\]]+)\]\((?P<target>[^\s()]+)\))"
)
FENCE = re.compile(r"^ {0,3}(?P<marker>`{3,}|~{3,})(?P<suffix>.*)$")
INTRO = (
    "> Groundplane is a self-hosted control plane for running multiple projects "
    "on Linux hosts through a Console, CLI and API.\n\n"
    "These guides describe the source revision used to build the website. "
    "For an installed release, use `groundplane --help` and "
    "`groundplane <resource> <action> --help` for its commands and flags and "
    "read `/openapi.json` on its Controller for the exact HTTP contract. "
    "Keep the Console and API on trusted private interfaces.\n"
)


def source_file(root: Path, path: str) -> Path:
    source = root / path
    if source.resolve(strict=True) != source or not source.is_file():
        raise ValueError(f"{path} must be a regular repository file")
    return source


def prose_link(match: re.Match, source: str) -> str:
    if match["code"]:
        return match[0]

    url = urlsplit(match["target"])
    if url.scheme or url.netloc:
        return match[0]

    if url.path.startswith("/"):
        path = posixpath.normpath(url.path).lstrip("/")
    elif url.path:
        path = posixpath.normpath(posixpath.join(posixpath.dirname(source), url.path))
    else:
        path = source

    if path in SITE_PATHS:
        base = f"{SITE}/{quote(path)}"
    elif path in {"docs/acceptance.md", "docs/qa-matrix.md", "docs/releasing.md"} or (
        path.startswith(("docs/decisions/", "docs/issues/")) and path.endswith(".md")
    ):
        # Existing public evidence and decisions remain available at their source.
        base = f"{REPOSITORY}/blob/main/{quote(path)}"
    else:
        return match["label"]

    target = urlunsplit(("", "", base, url.query, url.fragment))
    return f"[{match['label']}]({target})"


def public_markdown(text: str, source: str) -> str:
    cutoff = MAINTAINER_SECTIONS.get(source)
    if cutoff:
        text, separator, _ = text.partition(f"\n{cutoff}\n")
        if not separator:
            raise ValueError(f"{source} is missing the public documentation boundary {cutoff}")

    lines = []
    prose = []

    def flush_prose():
        # A link label may wrap onto the next line.
        if prose:
            lines.append(INLINE.sub(lambda link: prose_link(link, source), "\n".join(prose)))
            prose.clear()

    fence = ""
    for line in text.splitlines():
        match = FENCE.match(line)
        if match and not fence:
            flush_prose()
            fence = match["marker"]
        elif match and match["marker"].startswith(fence) and not match["suffix"].strip():
            fence = ""
        elif not fence:
            prose.append(line)
            continue
        lines.append(line)
    flush_prose()
    return "\n".join(lines).rstrip() + "\n"


def index_entry(label: str, path: str) -> str:
    return f"- [{label}]({SITE}/{path})"


def build_public_reference(root: Path, output: Path) -> None:
    """Write the selected docs, OpenAPI and LLM references into the Pages build."""
    root = root.resolve(strict=True)
    docs = {}
    titles = {}
    for path in GUIDES + FEATURES + EXAMPLES:
        text = source_file(root, path).read_text(encoding="utf-8")
        docs[path] = public_markdown(text, path)
        title = docs[path].split("\n", 1)[0].removeprefix("# ")
        titles[path] = title

    index = ["# Groundplane", INTRO]
    for section, paths in (("Operator guides", GUIDES), ("Features", FEATURES)):
        index.append(f"## {section}\n\n" + "\n".join(index_entry(titles[path], path) for path in paths))
    index.append(
        "## API and CLI\n\n"
        + index_entry(DOWNLOADS["openapi.json"], "openapi.json")
        + "\n"
        + index_entry("CLI command help and installation", "docs/api-cli.md#connect-and-configure-the-cli")
        + "\n"
        + index_entry("Standalone CLI installer", "install-cli.sh")
        + "\n"
        + index_entry("Complete operator reference", "llms-full.txt")
    )
    index.append(
        "## Optional\n\n"
        + "\n".join(
            index_entry(label, path)
            for path, label in (
                *((path, titles[path]) for path in EXAMPLES),
                *((path, label) for path, label in DOWNLOADS.items() if path != "openapi.json"),
            )
        )
    )
    index_text = "\n\n".join(index) + "\n"

    full = [index_text.rstrip()]
    for path, text in docs.items():
        title, _, body = text.partition("\n")
        full.append(f"---\n\n## {title.removeprefix('# ')}\n\n"
                    f"Source: {SITE}/{path}\n{body.rstrip()}")
        file = output / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")

    for path in DOWNLOADS:
        file = output / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_bytes(source_file(root, path).read_bytes())

    (output / "llms.txt").write_text(index_text, encoding="utf-8")
    (output / "llms-full.txt").write_text("\n\n".join(full) + "\n", encoding="utf-8")
