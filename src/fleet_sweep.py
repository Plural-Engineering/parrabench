"""Bracket conventional fleet capacity with repeated open-loop replays."""

import argparse
import hashlib
import json
from pathlib import Path
import statistics
import subprocess
import sys

from capacity import bracket
from fleet_score import NS
from fleet_runner import SCENARIOS, canonical, recompute


def summarize(values):
    return {"median": statistics.median(values), "min": min(values), "max": max(values)}


def sweep(args):
    args.output.mkdir(parents=True, exist_ok=False)
    runner = Path(__file__).with_name("fleet_runner.py")
    results = {}

    def run(name, fleet, scenario, rate, *, calibration=False):
        output = args.output / name
        command = [
            sys.executable, "-B", str(runner), str(args.plan), str(output),
            "--tool-image", args.tool_image, "--postgres-image", args.postgres_image,
            "--fleet", str(fleet), "--scenario", scenario, "--seed", str(args.seed),
            "--duration", str(args.duration), "--rate", str(rate),
        ]
        if calibration:
            command += ["--calibrate"]
        elif scenario != "startup":
            command += ["--warmup", str(args.warmup)]
        if args.hotspot is not None and scenario == "hotspot":
            command += ["--hotspot", str(args.hotspot)]
        if args.budget_dollars_per_hour is not None:
            command += ["--budget-dollars-per-hour", str(args.budget_dollars_per_hour)]
        completed = subprocess.run(command)
        if not output.is_file():
            raise RuntimeError(f"Run aborted at F={fleet} in {scenario}, exit {completed.returncode}")
        data = output.read_bytes()
        bundle = json.loads(data)
        card = recompute(bundle)
        if card != bundle["result"] or completed.returncode != int(not card["passed"]):
            raise ValueError(f"Runner and recompute disagree for {output}")
        if not card["measurement_valid"]:
            raise RuntimeError(f"Load generator invalidated {output}: {card['measurement_invalid_reasons']}")
        return bundle, {"file": output.name, "sha256": hashlib.sha256(data).hexdigest(), "result": card}

    cycles = {}
    calibrations = {}
    for scenario in SCENARIOS:
        if scenario == "startup":
            continue
        bundle, measurement = run(f"calibration-{scenario}.json", 1, scenario, 1, calibration=True)
        manifest = bundle["manifest"]
        if measurement["result"]["validated_tasks"] != manifest["calibration_tasks"]:
            raise RuntimeError(f"Unloaded {scenario} calibration did not validate every template")
        durations = [(task["completed_ns"] - task["admitted_ns"]) / NS
                     for task in bundle["tasks"] if task["scheduled_ns"] >= manifest["start_ns"]]
        cycles[scenario] = statistics.mean(durations)
        calibrations[scenario] = {**measurement, "cycle_seconds": {
            "mean": cycles[scenario], **summarize(durations)
        }}

    def trial(fleet):
        results[fleet] = {}
        for scenario in SCENARIOS:
            runs = []
            for repeat in range(args.repetitions):
                rate = .7 * fleet / cycles[scenario] if scenario in cycles else 1
                _, measurement = run(f"f{fleet}-{scenario}-{repeat}.json", fleet, scenario, rate)
                runs.append(measurement)
            results[fleet][scenario] = {
                "passed": all(run["result"]["passed"] for run in runs), "runs": runs,
                "p99_read_ns": summarize([run["result"]["operations"]["read"]["p99_ns"]
                                         for run in runs if "read" in run["result"]["operations"]])
                if any("read" in run["result"]["operations"] for run in runs) else None,
            }
        return all(row["passed"] for row in results[fleet].values())

    boundary = bracket(trial, args.max_fleet)
    report = {"format": 2, "plan": args.plan.name, "seed": args.seed,
              "measured_duration_seconds": args.duration, "warmup_seconds": args.warmup,
              "budget_dollars_per_hour": args.budget_dollars_per_hour,
              "unloaded_cycle_seconds": cycles, "calibration": calibrations,
              "repetitions": args.repetitions, "scenarios": list(SCENARIOS),
              "bracket": boundary, "sizes": results}
    (args.output / "sweep.json").write_bytes(canonical(report) + b"\n")
    return boundary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--tool-image", required=True)
    parser.add_argument("--postgres-image", required=True)
    parser.add_argument("--max-fleet", type=int, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--duration", type=float, default=1200)
    parser.add_argument("--warmup", type=float, default=300)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--hotspot", type=float, help="Override the hotspot scenario's Zipf skew")
    parser.add_argument("--budget-dollars-per-hour", type=float)
    args = parser.parse_args()
    if (args.max_fleet < 1 or args.repetitions < 1 or args.warmup < 0 or args.duration <= 10
            or (args.hotspot is not None and args.hotspot < 0)):
        parser.error("Require positive sizes and repeats, non-negative warmup and skew, and duration over 10 seconds")
    print(json.dumps(sweep(args), sort_keys=True))


if __name__ == "__main__":
    main()
