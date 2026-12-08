"""Compute fleet gates from a run manifest, operation events and task arrivals."""

from collections import defaultdict
from math import ceil


NS = 1_000_000_000
READ_GATES = {"read": 50_000_000, "search": NS, "mem_get": 100_000_000}
GATES = ("private edits", "correct", "fresh", "fast shared reads", "sustained")


def percentile(values, p):
    if not values:
        return None
    values = sorted(values)
    return values[ceil(p * len(values)) - 1]


def slope(points):
    if len(points) < 2:
        return 0.0
    mean_x = sum(x for x, _ in points) / len(points)
    mean_y = sum(y for _, y in points) / len(points)
    return sum((x - mean_x) * (y - mean_y) for x, y in points) / sum(
        (x - mean_x) ** 2 for x, _ in points
    )


def score(manifest, events, tasks):
    start = manifest["start_ns"]
    end = manifest["end_ns"]
    duration = (end - start) / NS
    if duration <= 0:
        raise ValueError("Measurement window must have positive duration")

    operation_latencies = defaultdict(list)
    op_queues = []
    errors = defaultdict(int)
    failures = defaultdict(list)
    checks = defaultdict(int)
    executor_lag = []
    visibility_lags = []
    visibility_unobserved = 0
    for event in events:
        if event["task_scheduled_ns"] < start or event["scheduled_ns"] >= end:
            continue
        operation = event["operation"]
        if "publish_to_visible_ns" in event:
            visibility_lags.append(event["publish_to_visible_ns"])
        visibility_unobserved += int(event.get("visibility_unobserved", False))
        if event.get("checked_gate"):
            checks[event["checked_gate"]] += 1
        if "executor_lag_ns" in event:
            executor_lag.append(event["executor_lag_ns"])
        ok = event["verdict"] == "ok"
        errors[operation] += int(not ok)
        if not ok:
            failures[event["verdict"]].append(event)
        latency = event["completed_ns"] - event["scheduled_ns"]
        read_limited = operation == "read" and (event.get("read_bytes") or 0) > 65536
        if event.get("measure", True) and not read_limited:
            operation_latencies[operation].append(latency)
        if event.get("measure", True):
            op_queues.append(event["sent_ns"] - event["scheduled_ns"] + event["adapter_queue_ns"])

    active = [task for task in tasks if start <= task["scheduled_ns"] < end]
    completed = [task for task in active if task["completed_ns"] <= end]
    validated = sum(task["validated"] for task in completed)
    exhausted = len(failures["sustained"])
    assessable = sum(not task.get("publication_retry_exhausted") for task in completed)
    backlog = []
    arrivals = sorted(task["scheduled_ns"] for task in tasks if task["scheduled_ns"] < end)
    finishes = sorted(task["completed_ns"] for task in tasks if task["completed_ns"] <= end)
    arrived = finished = 0
    for elapsed in range(ceil(duration) + 1):
        time = min(start + elapsed * NS, end)
        while arrived < len(arrivals) and arrivals[arrived] <= time:
            arrived += 1
        while finished < len(finishes) and finishes[finished] <= time:
            finished += 1
        backlog.append([time, arrived - finished])
    growth = slope([((time - start) / NS, depth) for time, depth in backlog])
    # A task still waiting at cutoff contributes its observed wait so far.
    waits = [min(task["admitted_ns"] or end, end) - task["scheduled_ns"] for task in active]
    p99_queue = percentile(waits, .99)

    metrics = {}
    for name, times in sorted(operation_latencies.items()):
        metrics[name] = {"count": len(times), "errors": errors[name],
                         **{f"p{p}_ns": percentile(times, p / 100) for p in (50, 95, 99)}}
    missing_reads = [name for name in READ_GATES if name not in metrics]
    slow_reads = [name for name, limit in READ_GATES.items()
                  if name in metrics and metrics[name]["p99_ns"] > limit]
    fidelity = validated / assessable if assessable else (None if exhausted else 0.0)
    completion_rate = len(completed) / len(active) if active else 0.0
    arrival_lag_p99 = percentile(manifest.get("arrival_schedule_lag_ns", []), .99)
    executor_lag_p99 = percentile(executor_lag, .99)
    load_cpu = manifest.get("load_generator_cpu_seconds")
    cpu_fraction = load_cpu / duration if load_cpu is not None else None
    invalid = [name for name, value, limit in (
        ("arrival scheduling", arrival_lag_p99, 1_000_000),
        ("executor dispatch", executor_lag_p99, 1_000_000),
        ("load generator CPU", cpu_fraction, .5),
    ) if value is None or value >= limit]
    flags = {
        "private edits": bool(checks["private edits"]) and not failures["private edits"],
        "correct": not failures["correct"] and (fidelity is None or fidelity >= .99),
        "fresh": bool(checks["fresh"]) and not failures["fresh"],
        "fast shared reads": not (missing_reads or slow_reads),
        "sustained": not exhausted and completion_rate >= .99 and growth <= .01 * len(active) / duration
                     and p99_queue is not None and p99_queue <= 5 * NS,
    }
    if manifest.get("calibration_tasks") and not exhausted:
        # A serial calibration measures service time and makes no load claim.
        flags["sustained"] = None
    failing_gates = [gate for gate in GATES if flags[gate] is False]
    rate = validated * 3600 / duration
    cost = manifest.get("budget_dollars_per_hour")
    return {
        "gates": flags, "passed": not invalid and not failing_gates,
        "measurement_valid": not invalid, "measurement_invalid_reasons": invalid,
        "checks": dict(checks),
        "publish_to_visible": {"count": len(visibility_lags), "p99_ns": percentile(visibility_lags, .99),
                               **({"unobserved": visibility_unobserved} if manifest.get("schema", 0) >= 3 else {})},
        "first_failing_gate": next(iter(failing_gates), None),
        "failure_operations": {gate: sorted({event["operation"] for event in items})
                               for gate, items in failures.items() if items},
        "slow_reads": slow_reads, "missing_reads": missing_reads,
        "operations": metrics, "queue_p99_ns": p99_queue,
        "task_admission_wait_p99_ns": p99_queue,
        "operation_queue_p99_ns": percentile(op_queues, .99),
        "tasks_waiting_at_cutoff": sum(task["admitted_ns"] is None or task["admitted_ns"] >= end
                                       for task in active),
        "arrivals": len(active), "completions": len(completed), "validated_tasks": validated,
        "replay_fidelity": fidelity, "completion_rate": completion_rate,
        "backlog": backlog, "backlog_growth_per_second": growth,
        "arrival_schedule_lag_p99_ns": arrival_lag_p99,
        "executor_dispatch_lag_p99_ns": executor_lag_p99,
        "load_generator_cpu_fraction": cpu_fraction,
        "validated_tasks_per_hour": rate,
        "cost_per_validated_task": cost / rate if cost is not None and rate else None,
        **({"probe_sandboxes": manifest["probe_sandboxes"]} if manifest.get("schema", 0) >= 3 else {}),
        **({field: manifest[field] for field in ("employees", "agents_per_employee", "active_teams")}
           if manifest.get("schema", 0) >= 4 else {}),
        **({"publication_retry_exhaustions": exhausted} if manifest.get("schema", 0) >= 5 else {}),
    }
