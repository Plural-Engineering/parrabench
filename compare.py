"""Print a hardware table for repeated runs of the same frozen workload."""
import argparse
from dataclasses import dataclass
from datetime import date
import json
import math
from pathlib import Path
import re
from statistics import median

PROFILE = ("machine", "vcpu", "memory_bytes", "architecture", "kernel", "storage", "runtime")
DIGEST = re.compile(r"[a-f0-9]{64}")
SLOWDOWN_LIMIT = 2.0
CLAUDE_FIRST_RECORDING = "0952f75f04365f8e97e66cf6a0fa4ba07aa1d4e60534a125e049f2cc0f033484"
CLAUDE_FIRST_SERIAL_REPAIR = "3678-repair1"
REFERENCE_MACHINE = "c7g.xlarge"
CALL_COUNTS = ("expected", "served", "missing", "extra", "rejected", "delivery_errors",
               "background", "model_catalog", "token_count")


@dataclass
class HostScore:
    profile: tuple
    label: str
    batches: list
    capacity: str
    first_failure: int | None
    first_limit: str
    throughput: float | None
    lower_bound: str | None
    passing_status: str


def timeout_events(result):
    attempts = {("agent", label) for label, status in (result.get("attempts") or {}).items()
                if status == 124}
    evaluations = {(phase, label) for label, evaluation in (result.get("evaluations") or {}).items()
                   for phase in ("build", "tests") if evaluation.get(phase) == 124}
    return attempts | evaluations


def timed_out(result):
    return bool(timeout_events(result))


def slowdown_seconds(row):
    repair = row.get("recorded_timeout_stream")
    if "recorded_timeout_stream" not in row and row.get("recording_sha256") == CLAUDE_FIRST_RECORDING:
        repair = CLAUDE_FIRST_SERIAL_REPAIR
    if not repair or row.get("baseline") == "solo-replay":
        return row.get("wall_seconds_max")
    timings = row.get("copy_timings", [])
    if len(timings) != row["copies"]:
        return None
    elapsed = []
    for copy in timings:
        wall = copy.get("wall_seconds")
        duration = copy.get("stream_seconds", {}).get(repair)
        if (type(wall) not in (float, int) or type(duration) not in (float, int)
                or not math.isfinite(wall) or not 0 < duration < wall):
            return None
        elapsed.append(wall - duration)
    return max(elapsed, default=None)


def failure(row):
    if row.get("oom_killed"):
        if row.get("container_oom_copies"):
            return "invalid: per-copy memory cap"
        if row.get("host_oom_copies") and not row.get("unknown_oom_copies"):
            return "memory"
        return "memory (scope unknown)"
    if row.get("timeout_mismatch_copies"):
        return "timeout divergence"
    if ("timeout_mismatch_copies" not in row
            and (row.get("timed_out_copies") or timed_out(row))):
        return "timeout"
    if row.get("completed_copies", row["copies"]) != row["copies"]:
        return "incomplete"
    if row.get("baseline") == "solo-replay":
        if row["smoke_failure"]:
            return row["smoke_failure"]
    else:
        if row.get("all_landing_trees_reproduced") is not True:
            return "tree mismatch"
        if row.get("all_replays_matched") is not True:
            return "replay mismatch"
    wall = slowdown_seconds(row)
    if wall is None or not math.isfinite(wall) or wall <= 0:
        return "timing unavailable"
    return None


def scores(rows):
    reference = rows[0].get("solo_baseline_seconds")
    single = [reference] if reference is not None else [
        slowdown_seconds(row) for row in rows if row["copies"] == 1 and not failure(row)]
    observed = [seconds for row in rows if row["copies"] == 1
                and (seconds := slowdown_seconds(row)) is not None
                and math.isfinite(seconds) and seconds > 0]
    baseline = median(single or observed) if single or observed else None
    for row in rows:
        wall = slowdown_seconds(row)
        slowdown = wall / baseline if baseline and wall is not None else None
        cause = failure(row)
        if cause is None:
            if not single:
                cause = "baseline unavailable"
            elif slowdown > SLOWDOWN_LIMIT:
                cause = "cpu (>2× wall time)"
        yield row, slowdown, cause


def load(paths):
    rows = []
    expected = None
    for path in paths:
        row = json.loads(path.read_text())
        host = row.get("host") or {}
        if (not isinstance(host, dict) or any(not host.get(key) for key in PROFILE)
                or type(host.get("emulated")) is not bool):
            raise ValueError(f"{path}: incomplete host profile")
        if host["emulated"]:
            raise ValueError(f"{path}: emulated replay")
        recording, image = row.get("recording_sha256", ""), row.get("replay_image", "")
        if (not isinstance(recording, str) or not DIGEST.fullmatch(recording)
                or not isinstance(image, str) or not image.startswith("sha256:")
                or not DIGEST.fullmatch(image[7:])):
            raise ValueError(f"{path}: missing recording or image digest")
        identity = recording, image
        if expected is None:
            expected = identity
        if expected != identity:
            raise ValueError(f"{path}: different recording or replay image")
        sweep_path = path.parent.parent / "sweep.json"
        if path.parent.name == f"n-{row['copies']}" and sweep_path.is_file():
            sweep = json.loads(sweep_path.read_text())
            if (sweep.get("recording_sha256"), sweep.get("replay_image")) != identity:
                raise ValueError(f"{sweep_path}: different recording or replay image")
            row["sweep_stop"] = sweep.get("stop_reason")
        rows.append(row)
    return rows


def smoke_signatures(path, row):
    paths = [path] if row["copies"] == 1 else [
        path.parent / f"copy-{i:03}" / "result.json" for i in range(1, row["copies"] + 1)]
    signatures = []
    for copy in paths:
        if not copy.is_file():
            continue
        run = json.loads(copy.read_text())
        if not run.get("tests"):
            continue
        calls = {label: tuple(attempt.get(key, 0) for key in CALL_COUNTS)
                 for label, attempt in run["model_call_diagnostics"].items()}
        if not calls or any(not attempt for attempt in run["model_call_diagnostics"].values()):
            continue
        signatures.append({
            "tree mismatch": [(item["task"], item.get("tree"), item["status"]) for item in run["landings"]],
            "test mismatch": (run["tests"], run.get("evaluations"),
                              [(item.get("tests"), item.get("counts")) for item in run["landings"]]),
            "call mismatch": calls,
            "worker mismatch": run["attempts"],
        })
    return signatures


def use_solo_baseline(paths, rows, baseline_path, baseline):
    if (baseline["copies"] != 1 or baseline.get("timed_out_copies") or timed_out(baseline)
            or failure(baseline) not in (None, "replay mismatch", "tree mismatch")):
        raise ValueError("solo baseline must be a completed N=1 result without an OOM or timeout")
    signatures = smoke_signatures(baseline_path, baseline)
    if len(signatures) != 1:
        raise ValueError("solo baseline is missing test or model-call data")
    reference = signatures[0]
    if any(counts[0] != counts[1] or any(counts[2:6])
           for counts in reference["call mismatch"].values()):
        raise ValueError("solo baseline has missing, extra, rejected or undelivered calls")
    scored = []
    for path, row in zip(paths, rows):
        if row["host"] != baseline["host"]:
            raise ValueError(f"{path}: solo smoke runs must use the reference host")
        copies = smoke_signatures(path, row)
        reason = "incomplete" if len(copies) != row["copies"] else next(
            (key for key in reference if any(copy[key] != reference[key] for copy in copies)), None)
        scored.append({**row, "baseline": "solo-replay", "smoke_failure": reason,
                       "solo_baseline_seconds": baseline["wall_seconds_max"],
                       "completed_copies": row.get("completed_copies", len(copies))})
    return scored


def show(rows, prices, price_date=None):
    grouped = {}
    for row in rows:
        key = tuple(row["host"][field] for field in PROFILE)
        grouped.setdefault(key, []).append(row)
    hosts = []
    for profile, machine_rows in sorted(grouped.items()):
        machine = profile[0]
        label = machine + (" (local smoke)" if "Mac VM" in profile[-1] else "")
        solo = machine_rows[0].get("baseline") == "solo-replay"
        historical = any(row.get("recording_origin") != "in-image" for row in machine_rows)
        first_claude = machine_rows[0].get("recording_sha256") == CLAUDE_FIRST_RECORDING
        fidelity_only = any((row.get("timed_out_copies") or 0) > 0 for row in machine_rows)
        if historical:
            label += " (cross-OS baseline)"
        scored = list(scores(sorted(machine_rows, key=lambda row: row["copies"])))
        failures = [(row["copies"], cause) for row, _, cause in scored if cause]
        first_n, first_cause = min(failures, key=lambda item: item[0]) if failures else (None, "none reached")
        passing = [row for row, _, cause in scored
                   if cause is None and (first_n is None or row["copies"] < first_n)]
        capacity = max((row["copies"] for row in passing), default=0)
        capacity_score = "invalid" if any(cause == "invalid: per-copy memory cap" for _, cause in failures) else str(capacity)
        if solo or historical or fidelity_only:
            capacity_score = "excluded"
        throughput = None
        lower_bound = None
        if capacity and capacity_score.isdigit():
            wall = median(slowdown_seconds(row) for row in passing if row["copies"] == capacity)
            throughput = capacity * 3600 / wall
            if first_n != capacity + 1:
                if any(row.get("sweep_stop") == "budget" for row in machine_rows):
                    lower_bound = "budget"
                else:
                    lower_bound = "no failing batch" if first_n is None else "unmeasured boundary"
        passing_status = "smoke match" if solo else "historical" if historical else "pass"
        if fidelity_only and not solo and not historical:
            passing_status = "matched, fidelity-only"
            if first_claude:
                passing_status += " (contains 420 s recorded wait)"
        hosts.append(HostScore(profile, label, scored, capacity_score, first_n, first_cause,
                               throughput, lower_bound, passing_status))

    references = [host.throughput for host in hosts
                  if host.profile[0] == REFERENCE_MACHINE and host.throughput and not host.lower_bound]
    reference = references[0] if len(references) == 1 else None
    print(f"Recording `{rows[0].get('recording_sha256')}` · Image `{rows[0].get('replay_image')}`\n")
    print("| Host | Swarms/hour | Relative score | Swarms/hour/vCPU | Cost/swarm ($) | Score status |")
    print("|---|---:|---:|---:|---:|---|")
    for host in hosts:
        throughput, lower_bound = host.throughput, host.lower_bound
        price = prices.get(host.profile[0])
        if throughput is None:
            status = host.capacity if host.capacity != "0" else "no passing batch"
            print(f"| {host.label} | unavailable | unavailable | unavailable | unavailable | {status} |")
            continue
        prefix = "≥" if lower_bound else ""
        ratio = f"{prefix}{throughput / reference:.2f}×" if reference else "unavailable"
        cost = f"{price / throughput:.4g}" if price is not None and price_date else "unavailable"
        if lower_bound and cost != "unavailable":
            cost = f"≤{cost}"
        status = f"lower bound (stopped at N={host.capacity}, {lower_bound})" if lower_bound else "measured"
        print(f"| {host.label} | {prefix}{throughput:.4g} | {ratio} | "
              f"{prefix}{throughput / host.profile[1]:.4g} | {cost} | {status} |")
    if reference is None:
        print(f"\nRelative scores require one eligible, completed {REFERENCE_MACHINE} reference for this recording and image.")
    if price_date:
        print(f"\nOn-demand prices checked {price_date}.")

    print("\n| Host | N | CPU (s) | Peak RSS (MiB) | Host memory used (%) | Slowdown (×) | Cost/attempt ($) | Completed/started | OOM copies (host/cap/unknown) | Result |")
    print("|---|---:|---:|---:|---:|---:|---:|---|---|---|")
    wall_times = []
    for host in hosts:
        label = host.label
        price = prices.get(host.profile[0])
        for row, slowdown, cause in host.batches:
            n = row["copies"]
            memory = row.get("peak_sampled_resident_bytes")
            cost = price * row["batch_wall_seconds"] / 3600 / n if price is not None else None
            completed = row.get("completed_copies", n if row.get("all_replays_matched") else "?")
            if row.get("oom_killed"):
                oom = "/".join(str(row.get(key, "?")) for key in
                               ("host_oom_copies", "container_oom_copies", "unknown_oom_copies"))
            else:
                oom = "0/0/0"
            values = [row.get("cpu_seconds"),
                      memory / 2**20 if memory is not None else None,
                      100 * memory / row["host"]["memory_bytes"] if memory is not None else None, slowdown, cost]
            rendered = " | ".join("unavailable" if value is None else f"{value:.4g}" for value in values)
            status = cause or host.passing_status
            print(f"| {label} | {n} | {rendered} | {completed}/{row.get('started_copies', n)} | {oom} | {status} |")
            times = " | ".join("unavailable" if value is None else f"{value:.4g}" for value in
                               (row.get("wall_seconds_p50"), row.get("wall_seconds_max")))
            wall_times.append(f"| {label} | {n} | {times} |")
    print("\n| Host | vCPU | Architecture | Capacity (copies) | Capacity / ($/hour) | First failing N | First limit |")
    print("|---|---:|---|---:|---:|---:|---|")
    for host in hosts:
        profile, capacity = host.profile, host.capacity
        price = prices.get(profile[0])
        efficiency = f"{int(capacity) / price:.4g}" if capacity.isdigit() and price else "unavailable"
        print(f"| {host.label} | {profile[1]} | {profile[3]} | {capacity} | {efficiency} | "
              f"{host.first_failure or '—'} | {host.first_limit} |")
    print("\nRaw wall times include any recorded waits.")
    if rows[0].get("recording_sha256") == CLAUDE_FIRST_RECORDING:
        print("The first Claude recording includes a 420 s timeout floor when the serial repair reaches its timeout.")
    print("\n| Host | N | Raw wall p50 (s) | Raw wall max (s) |")
    print("|---|---:|---:|---:|")
    print("\n".join(wall_times))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hourly-price", metavar="HOST=PRICE", action="append", default=[])
    parser.add_argument("--price-date", metavar="YYYY-MM-DD", type=date.fromisoformat,
                        help="date the supplied on-demand prices were checked")
    parser.add_argument("--solo-baseline", type=Path, metavar="N1_RESULT",
                        help="compare local smoke runs against an explicit single-copy replay")
    parser.add_argument("results", nargs="+", type=Path)
    args = parser.parse_args()
    try:
        prices = {}
        for item in args.hourly_price:
            host, price = item.rsplit("=", 1)
            prices[host] = float(price)
            if not host or not math.isfinite(prices[host]) or prices[host] < 0:
                raise ValueError("hourly price must be a finite nonnegative number")
        paths = args.results
        if args.solo_baseline:
            paths = [args.solo_baseline, *(path for path in paths if path.resolve() != args.solo_baseline.resolve())]
            rows = load(paths)
            print("baseline: solo-replay (smoke only)")
            show(use_solo_baseline(paths, rows, paths[0], rows[0]), prices, args.price_date)
        else:
            show(load(paths), prices, args.price_date)
    except (OSError, KeyError, TypeError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
