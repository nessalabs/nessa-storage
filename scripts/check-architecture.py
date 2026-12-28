#!/usr/bin/env python3

import json
from os.path import relpath
from pathlib import Path
import re
import subprocess
import sys


WORKSPACE_EDGES = {
    "core": set(),
    "project": {"core"},
    "reader": {"core"},
    "records": {"project"},
    "journal": {"project", "records"},
    "s3": {"core", "reader", "project", "records"},
    "mount": {"core", "reader", "project"},
    "cli": {"core", "reader", "s3", "mount", "project", "journal"},
}

REGISTRY_EDGES = {
    "core": set(),
    "project": {"sha2"},
    "reader": {"lru"},
    "records": {"serde", "serde_json"},
    "journal": {"libc", "tempfile"},
}

DOMAIN_EFFECTS = re.compile(
    r'//[^\n]*|/\*.*?\*/|\b(?:b|c)?r(?P<hashes>#+)".*?"(?P=hashes)|"(?:\\.|[^"\\])*"|'
    r"(?P<effect>"
    r"\bstd\s*::\s*(?:\{\s*(?:[^{};,]*(?:\{[^{};]*\}[^{};,]*)?,\s*)*)?"
    r"(?:(?:env|fs|io|net|os|process|thread|time)\b|\*)|"
    r"\b(?:dbg|eprint|eprintln|print|println|include|include_bytes|include_str|env|option_env)\s*!"
    r")",
    re.DOTALL,
)


def main():
    root = Path(__file__).resolve().parents[1]
    metadata = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked", "--offline"],
        cwd=root,
        stdout=subprocess.PIPE,
        text=True,
    )
    if metadata.returncode:
        return metadata.returncode

    packages = json.loads(metadata.stdout)["packages"]
    layers = {root / "crates" / layer: layer for layer in WORKSPACE_EDGES}
    present = set()
    errors = []
    for package in packages:
        manifest = Path(package["manifest_path"])
        manifest_label = relpath(manifest, root)
        layer = layers.get(manifest.parent)
        if layer is None:
            errors.append(f"{manifest_label}: workspace package has no assigned layer")
            continue

        present.add(layer)
        for dependency in package["dependencies"]:
            name = dependency["name"]
            kind = dependency["kind"] or "normal"
            path = dependency.get("path")
            if path:
                allowed = layers.get(Path(path)) in WORKSPACE_EDGES[layer]
            elif layer in REGISTRY_EDGES:
                allowed = (
                    name in REGISTRY_EDGES[layer]
                    and (dependency["source"] or "").startswith("registry+")
                    and (layer != "journal" or kind == ("dev" if name == "tempfile" else "normal"))
                )
            else:
                allowed = True
            if not allowed:
                errors.append(f"{manifest_label}: {kind} dependency {name} is forbidden")

        if layer == "core":
            files = set(manifest.parent.rglob("*.rs"))
            files.update(Path(target["src_path"]) for target in package["targets"])
            for file in sorted(files):
                source = file.read_text(encoding="utf-8")
                for match in DOMAIN_EFFECTS.finditer(source):
                    if match["effect"]:
                        line = source.count("\n", 0, match.start()) + 1
                        effect = " ".join(match["effect"].split())
                        errors.append(f"{relpath(file, root)}:{line}: domain effect {effect!r}")

    for layer in sorted(WORKSPACE_EDGES.keys() - present):
        errors.append(f"crates/{layer}: required workspace layer is missing")

    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print("Architecture checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
