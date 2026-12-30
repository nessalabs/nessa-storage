"""Compute historical counters from the sanitized Mac and Floci capture."""
import json
from pathlib import Path
from statistics import median


def demand(valid, message):
    if not valid:
        raise ValueError(message)


def union(spans, length):
    end = total = 0
    for start, count in sorted(spans):
        demand(0 <= start <= start + count <= length, "out-of-bounds interval")
        total += max(0, start + count - max(start, end))
        end = max(end, start + count)
    return total


def percentiles(us):
    values = sorted(us)
    return [median(values)/1000, values[(95*len(values)-1)//100]/1000]


def trial(case, length):
    calls, reads = case["ranges"], case["reads"]
    demand(calls and reads, "missing reader or service trace")
    demand(all(n > 0 and 0 <= a <= b and 0 <= c <= d and pool in (0, 1)
               for _, n, a, b, c, d, pool in calls), "invalid transfer")
    spans = [pair[:2] for pair in calls]
    unique = union(spans, length)
    total = sum(n for _, n in spans)
    demand([len(calls), total, unique] == case["expected"], "billing counters differ")
    requested = union(reads, length)
    extra = union(spans + reads, length) - requested
    observed = case["observed"]
    exit_bytes = observed["exit_B"]
    demand(exit_bytes is None or 0 <= exit_bytes <= total, "invalid exit cursor")
    names = ("upstream_first_chunk", "upstream_total", "meter_headers", "meter_total")
    latency = {key: percentiles(row[i] for row in calls) for i, key in enumerate(names, 2)}
    return dict(observed, reads=len(reads), requested_B=sum(n for _, n in reads),
                distinct_requested_B=requested, range_GETs=len(calls), payload_B=total,
                distinct_payload_B=unique, duplicate_B=total-unique, outside_reads_B=extra,
                after_exit_B=None if exit_bytes is None else total-exit_bytes,
                reused=sum(row[6] for row in calls), p50_p95_ms=latency)


def profile(capture):
    size = capture["size_B"]
    results = {key: trial(case, size) for key, case in capture["trials"].items()}
    for field, total in (("range_GETs", "content_GETs"), ("payload_B", "content_B")):
        demand(sum(r[field] for r in results.values()) == capture[total], "unaccounted traffic")
    r = capture["renderer"]
    demand(r["frame1"] != r["frame1153"] == r["mounted1153"], "frame controls differ")
    demand(r["native_export"] == r["mounted_export"] == r["recovered_export"], "export differs")
    demand(results["guard"]["errors"] > 0 and r["recovery_ranges"] > 0, "missing recovery")
    return dict(capture, stale_interrupted_frame=r["interrupted"] != r["frame1153"],
                interrupted_matches_first=r["interrupted"] == r["frame1"], kind="recorded_mac_floci", trials=results)


if __name__ == "__main__":
    print(json.dumps(profile(json.loads(Path(__file__).with_name("capture.json").read_text())), sort_keys=True))
