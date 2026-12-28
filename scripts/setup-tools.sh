#!/usr/bin/env bash
set -euo pipefail

just_version=1.60.0
nextest_version=0.9.154
spec_revision=58adaf909a5573b5df0b03c89940677e7c9efd4f

case "$(uname -s):$(uname -m)" in
  Linux:x86_64)
    just_target=x86_64-unknown-linux-musl
    nextest_target="$just_target"
    just_sha=c8f0c3c43a4ad4061857a491dce23427f2828f24cff2ebb6dd8d8024ba79a131
    nextest_sha=20e8811cceb5e48aadaec635b5f8429933d358ab701891f2eebb31a8e1c080a1
    ;;
  Linux:aarch64)
    just_target=aarch64-unknown-linux-musl
    nextest_target="$just_target"
    just_sha=0f87f3faa0b6de4316e75e599543d9011476299702015191ad085870466125ca
    nextest_sha=175cfa276c1a5f13e26ea45ff75fed7e97e22b38d06bcd1dd0645d9c420c6358
    ;;
  Darwin:arm64)
    just_target=aarch64-apple-darwin
    nextest_target=universal-apple-darwin
    just_sha=e106705404a9d8a6309378437503bc32d5e81c60afb194996ea8079f0936debd
    nextest_sha=0418664e66de28e13d9e2cf8c3e0db947b2f59c6d5133c593538aef4e23f4ca8
    ;;
  Darwin:x86_64)
    just_target=x86_64-apple-darwin
    nextest_target=universal-apple-darwin
    just_sha=b6eb1eac785f2cde6257b5414848e45402151b491ca1fa18db622c7c8554eb77
    nextest_sha=0418664e66de28e13d9e2cf8c3e0db947b2f59c6d5133c593538aef4e23f4ca8
    ;;
  *)
    printf '%s\n' 'Tool setup supports x86_64 and ARM64 on Linux and macOS.' >&2
    exit 1
    ;;
esac

if ! command -v uv >/dev/null; then
  printf '%s\n' 'Install uv and Python 3.11 or later before running tool setup.' >&2
  exit 1
fi

work_dir=$(mktemp -d)
trap 'rm -rf -- "$work_dir"' EXIT
cd "$work_dir"

just_archive="just-$just_version-$just_target.tar.gz"
nextest_archive="cargo-nextest-$nextest_version-$nextest_target.tar.gz"
curl -fsSL --retry 3 -o "$just_archive" \
  "https://github.com/casey/just/releases/download/$just_version/$just_archive"
curl -fsSL --retry 3 -o "$nextest_archive" \
  "https://github.com/nextest-rs/nextest/releases/download/cargo-nextest-$nextest_version/$nextest_archive"

printf '%s  %s\n' "$just_sha" "$just_archive" "$nextest_sha" "$nextest_archive" |
  shasum -a 256 -c -
tar -xzf "$just_archive" just
tar -xzf "$nextest_archive" cargo-nextest

git init -q spec-test
GIT_TERMINAL_PROMPT=0 git -C spec-test fetch -q --depth 1 \
  https://github.com/Varuas37/spec-test.git "$spec_revision"
git -C spec-test checkout -q --detach "$spec_revision"
test "$(git -C spec-test rev-parse HEAD)" = "$spec_revision"

bin_dir="$HOME/.local/bin"
spec_env="$HOME/.local/share/spec-test-$spec_revision"
UV_PROJECT_ENVIRONMENT="$spec_env" UV_PYTHON_DOWNLOADS=never uv sync \
  --project spec-test --locked --no-dev --no-editable --python '>=3.11'

mkdir -p "$bin_dir"
install -m 0755 just cargo-nextest "$bin_dir"
ln -sfn "$spec_env/bin/spec-test" "$bin_dir/spec-test"
"$bin_dir/just" --version
"$bin_dir/cargo-nextest" nextest --version
"$bin_dir/spec-test" --version
