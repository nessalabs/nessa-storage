#!/bin/bash
set -euo pipefail

if [[ "$(uname -s)" != Darwin ]]; then
    printf '%s\n' 'Use macOS with Xcode command-line tools to package this app.' >&2
    exit 1
fi

if (( $# > 1 )); then
    printf 'Usage: %s [path-to-macOS-nessa-storage]\n' "$0" >&2
    exit 1
fi

package_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
repo_dir=$(cd -- "$package_dir/../.." && pwd -P)
cli=${1:-"$repo_dir/target/release/nessa-storage"}
if [[ ! -f "$cli" || ! -x "$cli" ]]; then
    printf 'Build the macOS CLI first. No executable exists at %s\n' "$cli" >&2
    exit 1
fi
if [[ "$(file -b "$cli")" != *Mach-O*executable* ]]; then
    printf 'Expected a macOS Mach-O executable at %s\n' "$cli" >&2
    exit 1
fi

output_dir="$repo_dir/target/macos"
scratch_dir="$output_dir/swift-build"
bundle="$output_dir/Nessa Storage.app"
mkdir -p "$output_dir"
swift build --package-path "$package_dir" --scratch-path "$scratch_dir" -c release --product NessaStorage
binary_dir=$(swift build --package-path "$package_dir" --scratch-path "$scratch_dir" -c release --show-bin-path)

staging=$(mktemp -d "$output_dir/.package.XXXXXXXX")
trap 'rm -rf -- "$staging"' EXIT
staged_bundle="$staging/Nessa Storage.app"
mkdir -p "$staged_bundle/Contents/MacOS"
install -m 0644 "$package_dir/Info.plist" "$staged_bundle/Contents/Info.plist"
install -m 0755 "$binary_dir/NessaStorage" "$staged_bundle/Contents/MacOS/NessaStorage"
install -m 0755 "$cli" "$staged_bundle/Contents/MacOS/nessa-storage"

codesign --force --sign - "$staged_bundle/Contents/MacOS/nessa-storage"
codesign --force --sign - "$staged_bundle"
codesign --verify --strict "$staged_bundle"

rm -rf -- "$bundle"
mv -- "$staged_bundle" "$bundle"
printf '%s\n' "$bundle"
