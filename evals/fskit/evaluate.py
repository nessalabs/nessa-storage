import hashlib
import json
from pathlib import Path
import platform
import re
import subprocess
import sys
import tempfile

from profile_lab import profile, demand

ROOT = Path(__file__).resolve().parent
SWIFT = ["xcrun", "swiftc", "-swift-version", "5", "-target", "arm64-apple-macos26.0",
         "-application-extension", "-warnings-as-errors"]
READER = ["Ranges/RangeModel.swift", "Ranges/MovieSource.swift",
          "Ranges/LabSource.swift", "Ranges/MeterHTTP.swift"]
PORTABLE = ["ingest", "regional", "recovery", "accounting", "profile"]
ALL = ["reads", "retry", "volume", "scale", "trace", "jitter"] + PORTABLE


def run(args, timeout=90, stdin=None):
    proc = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=timeout, input=stdin)
    if proc.returncode:
        print(proc.stderr[-2400:], file=sys.stderr)
        raise RuntimeError(f"{Path(args[0]).name} exited {proc.returncode}")
    return proc.stdout.strip()


def checks(module, minimum):
    proc = subprocess.run([sys.executable, "-B", "-O", "-m", "unittest", module], cwd=ROOT,
                          capture_output=True, text=True, timeout=60)
    match = re.search(r"Ran (\d+) tests", proc.stderr)
    if proc.returncode or not match or int(match[1]) < minimum or "skipped" in proc.stderr:
        print(proc.stderr[-1500:], file=sys.stderr)
        raise RuntimeError(f"{module} scenarios incomplete")
    return {"tests": int(match[1]), "passed": True}


def capture():
    data = (ROOT/"capture.json").read_bytes()
    expected = (ROOT/"capture.sha256").read_text().strip()
    demand(hashlib.sha256(data).hexdigest() == expected, "capture changed or incomplete")
    return profile(json.loads(data))


def check_budget(measured, limits, trials):
    demand(measured.keys() == limits.keys(), "workload coverage changed")
    for name, row in measured.items():
        for key in ("fetched_B", "range_GETs", "cache_peak_B"):
            actual, budget = row[key], limits[name][key]
            demand(0 < actual <= budget, f"{name}.{key}={actual} outside 1..{budget}")
        demand(row["fetched_B"] >= trials[name]["distinct_requested_B"], f"{name} incomplete cold reads")
        demand(row["cache_peak_B"] <= row["fetched_B"], f"{name} impossible peak")
        for key in ("requested_B", "reads"):
            demand(row[key] == limits[name][key] == trials[name][key], f"{name}.{key} workload changed")


def suite(which):
    if which == "ingest":
        return checks("test_ingest", 21)
    if which == "regional":
        return checks("test_direct_transport", 9)
    if which == "recovery":
        return checks("test_guard.GuardTests", 32)
    if which == "accounting":
        return checks("test_profile", 9)
    if which == "profile":
        return capture()
    if platform.system() != "Darwin" or platform.machine() != "arm64":
        raise RuntimeError("Use macOS 26 on Apple silicon, or run just eval fskit portable")
    if which == "replay":
        return json.loads(run([sys.executable, "-B", "Replay/replay.py"], timeout=240))
    with tempfile.TemporaryDirectory(prefix="nessa-eval-") as scratch:
        binary = Path(scratch)/"test"
        if which == "jitter":
            from dataclasses import asdict
            from impairment import SHORT, LONG, BURST

            scenarios = json.dumps({item.mode: asdict(item) for item in (SHORT, LONG, BURST)})
            run(SWIFT + ["-O", READER[0], "JitterReplay.swift", "-o", str(binary)])
            return json.loads(run([str(binary)], stdin=scenarios))
        if which == "volume":
            merged = Path(scratch)/"metadata.swift"
            merged.write_text((ROOT/"Volume/LabVolume.swift").read_text()+"\n"+
                              (ROOT/"Volume/Tests/Metadata.swift").read_text())
            inputs = ["Ranges/MovieSource.swift", str(merged)]
        elif which in ("scale", "trace"):
            if which == "trace":
                trials = capture()["trials"]
            inputs = READER + ["Accounting.swift", "Scale.swift" if which == "scale" else "TraceReplay.swift"]
        else:
            test = "RangeTests" if which == "reads" else "RetryTests"
            inputs = READER + [f"Ranges/Tests/{test}.swift"]
        flags = ["-O"] if which == "trace" else []
        run(SWIFT + flags + inputs + ["-o", str(binary)])
        result = run([str(binary)])
        demand(result, f"missing evidence for {which}")
        if which not in ("scale", "trace"):
            return result
        measures = json.loads(result)
        if which == "trace":
            check_budget(measures, json.loads((ROOT/"budgets.json").read_text()), trials)
        else:
            demand([r["virtual_B"] for r in measures] == [2**30, 2**40, 2**50], "scale coverage")
            for r in measures:
                demand(r["cache_peak_B"] <= 20*2**20 and r["fetched_B"] <= 64*2**20
                       and r["range_GETs"] <= 128 and r["requested_B"] == 2**20,
                       "sparse read budget exceeded")
        return measures


def main():
    choice = sys.argv[1:] or ["all"]
    results = {}
    name = "arguments"
    try:
        if choice == ["all"]:
            choice = ALL
        elif choice == ["portable"]:
            choice = PORTABLE
        elif len(choice) != 1 or choice[0] not in ALL + ["replay"]:
            raise ValueError("expected one of " + ", ".join(["all", "portable"] + ALL + ["replay"]))
        for name in choice:
            results[name] = suite(name)
    except (OSError, RuntimeError, subprocess.SubprocessError, ValueError, TypeError, KeyError) as error:
        print(json.dumps({"namespace": "fskit", "ok": False, "failed": name,
                          "error": str(error), "completed": results}, sort_keys=True))
        return 1
    print(json.dumps({"namespace": "fskit", "ok": True, "suites": results}, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
