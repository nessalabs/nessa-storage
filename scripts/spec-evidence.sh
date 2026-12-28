#!/usr/bin/env bash
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
revision=$(git rev-parse --verify HEAD)
clean_checkout() {
  local status
  status=$(git status --porcelain --untracked-files=normal --ignore-submodules=none)
  if [ "$(git rev-parse --verify HEAD)" != "$revision" ] || [ -n "$status" ]; then
    printf '%s\n' \
      'Spec evidence requires a clean checkout at the tested revision.' \
      'Use just test unit on a dirty checkout and commit before verifying specs.' >&2
    exit 1
  fi
}
clean_checkout

evidence_dir=$(mktemp -d)
trap 'rm -rf -- "$evidence_dir"' EXIT

python3 - "$evidence_dir" <<'PY'
import json
from pathlib import Path
import sys

directory = Path(sys.argv[1]).resolve()
config = Path(".config/nextest.toml").read_text()
store = json.dumps(str(directory), ensure_ascii=False)
(directory / "nextest.toml").write_text(f"[store]\ndir = {store}\n\n{config}")
PY

cargo nextest run --workspace --locked --profile spec --retries 0 --run-ignored default \
  --no-tests fail --user-config-file none --config-file "$evidence_dir/nextest.toml"
clean_checkout

receipt="$evidence_dir/receipt.json"
control="$evidence_dir/missing-scenario.json"
spec-test receipt junit "$evidence_dir/spec/junit.xml" \
  --runner nextest --revision "$revision" -o "$receipt"

verify() {
  spec-test verify --require-features \
    --evidence "$1" --evidence-revision "$revision"
}

python3 - "$receipt" "$control" <<'PY'
import json
from pathlib import Path
import sys

receipt, control = map(Path, sys.argv[1:])
record = json.loads(receipt.read_text())
scenarios = set()
removed_index = None
for index, check in enumerate(record["checks"]):
    if check["status"] != "passed":
        raise SystemExit(f"{check['name']}: evidence status is {check['status']}")
    if scenario := check.get("scenario"):
        key = (check["spec_id"], check["kind"], scenario)
        if key in scenarios:
            raise SystemExit(f"{key[0]}: duplicate {key[1]} evidence for {scenario}")
        scenarios.add(key)
        if key == ("READ-002", "test", "shared-miss"):
            removed_index = index

if removed_index is None:
    raise SystemExit("READ-002: no shared-miss evidence for the negative control")
del record["checks"][removed_index]
control.write_text(json.dumps(record))
PY

verify "$receipt"
status=0
verify "$control" >"$evidence_dir/negative.log" 2>&1 || status=$?
if [ "$status" -ne 2 ] || ! grep -q 'shared-miss' "$evidence_dir/negative.log"; then
  cat "$evidence_dir/negative.log" >&2
  printf '%s\n' 'Spec verifier did not reject the missing shared-miss scenario.' >&2
  exit 1
fi
clean_checkout
printf '%s\n' 'Spec verifier rejected the missing shared-miss scenario.'
