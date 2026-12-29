#!/usr/bin/env python3

import json
import os
from pathlib import Path
import re
import subprocess
import sys


DOMAIN = "NessaStorageDomain"
APPLICATION = "NessaStorageApplication"
EXECUTABLE = "NessaStorage"
APPLICATION_TESTS = "NessaStorageTests"
DOMAIN_TESTS = "NessaStorageDomainTests"
MAC_TESTS = "NessaStorageMacTests"

MAC_TARGETS = {EXECUTABLE, MAC_TESTS}

TARGET_EDGES = {
    DOMAIN: set(),
    APPLICATION: {DOMAIN},
    EXECUTABLE: {APPLICATION, DOMAIN},
    APPLICATION_TESTS: {APPLICATION, DOMAIN},
    DOMAIN_TESTS: {DOMAIN},
    MAC_TESTS: {EXECUTABLE, DOMAIN},
}

IMPORTS = {
    DOMAIN: {"Swift"},
    APPLICATION: {"Swift", "Foundation", DOMAIN},
}

MODULE_IMPORT = re.compile(
    r"^[ \t]*(?:(?:@\w+(?:\([^()\n]*\))?|public|package|internal|fileprivate|private)[ \t]+)*"
    r"import[ \t]+(?:(?:typealias|struct|class|enum|protocol|let|var|func)[ \t]+)?(\w+)",
    re.MULTILINE,
)


def main():
    root = Path(__file__).resolve().parents[1]
    package_root = root / "apps" / "macos"
    swift = os.environ.get("SWIFT", "swift")
    manifest = subprocess.run(
        [swift, "package", "--package-path", str(package_root), "dump-package"],
        cwd=root,
        stdout=subprocess.PIPE,
        text=True,
    )
    if manifest.returncode:
        return manifest.returncode

    errors = []
    targets = json.loads(manifest.stdout)["targets"]
    required = set(TARGET_EDGES)
    if sys.platform != "darwin":
        required -= MAC_TARGETS
    for name in sorted(required - {target["name"] for target in targets}):
        errors.append(f"Package.swift: required target {name} is missing")

    for target in targets:
        name = target["name"]
        if name not in TARGET_EDGES:
            errors.append(f"Package.swift: target {name} has no assigned layer")
            continue

        for dependency in target["dependencies"]:
            kind, details = next(iter(dependency.items()))
            dependency_name = details[0]
            if kind not in {"byName", "target"} or dependency_name not in TARGET_EDGES[name]:
                errors.append(f"Package.swift: {name} dependency {dependency_name} is forbidden")

        if name in IMPORTS:
            source_dir = package_root / (target.get("path") or f"Sources/{name}")
            files = sorted(source_dir.rglob("*.swift"))
            if not files:
                errors.append(f"Package.swift: {name} has no Swift sources")
            for file in files:
                source = file.read_text(encoding="utf-8")
                for match in MODULE_IMPORT.finditer(source):
                    module = match[1]
                    if module not in IMPORTS[name]:
                        line = source.count("\n", 0, match.start()) + 1
                        label = os.path.relpath(file, root)
                        errors.append(f"{label}:{line}: {name} import {module} is forbidden")

    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print("Swift architecture checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
