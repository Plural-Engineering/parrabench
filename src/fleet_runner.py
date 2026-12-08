"""Run an open-loop replay plan and write evidence for replay scoring."""

import argparse
import asyncio
from contextlib import suppress
import hashlib
import json
from pathlib import Path
import random
import time

from fleet_adapter import Identity, Operation, Reply, RepositoryInput
from fleet_score import NS, score


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def verdict(rule, event, prior):
    if event["status"] not in rule.get("statuses", ["ok"]):
        return rule.get("gate", "correct")
    expect = rule.get("sha256")
    if expect is not None and event["reply_hash"] != expect:
        if "ack" in rule and event["version"] is not None and event["version"] < rule["min_version"]:
            ack = prior[rule["ack"]]["completed_ns"]
            if event["sent_ns"] > ack + rule["bound_ns"]:
                return "fresh"
            if event["reply_hash"] in rule.get("permitted_old_hashes", []):
                return "ok"
        return rule.get("gate", "correct")
    if "cas" in rule:
        successes = sum(prior[step]["status"] == "ok" for step in rule["cas"])
        if successes != 1:
            return "correct"
    return "ok"


def verify_events(events, oracle):
    prior = {}
    for raw in events:
        event = dict(raw)
        key = (event["task"], event["step"])
        if key in prior:
            raise ValueError(f"Duplicate operation {key}")
        rule = oracle[event["task"]][event["step"]]
        prefix = {step: prior[event["task"], step] for step in rule.get("cas", [])}
        if "ack" in rule:
            prefix[rule["ack"]] = prior[event["task"], rule["ack"]]
        event["verdict"] = verdict(rule, event, prefix)
        prior[key] = event
        yield event


async def until(when):
    remaining = when - time.monotonic_ns()
    if remaining > 0:
        await asyncio.sleep(remaining / NS)


def substitute(value, variables):
    """Substitute whole-field and embedded variables in trusted replay plans."""
    if isinstance(value, str):
        for name, replacement in variables.items():
            value = value.replace("${" + name + "}", replacement)
        return value
    if isinstance(value, list):
        return [substitute(item, variables) for item in value]
    if isinstance(value, dict):
        return {name: substitute(item, variables) for name, item in value.items()}
    return value


def instantiate(template, variables):
    for step in template:
        step = substitute(step, variables)
        rule = step.setdefault("expect", {})
        if "value" in rule:
            rule["sha256"] = digest(rule.pop("value"))
        if "old_values" in rule:
            rule["permitted_old_hashes"] = [digest(value) for value in rule.pop("old_values")]
        yield step


def schedule(seed, rate, duration):
    """Generate Poisson arrival offsets independent of platform completions."""
    if rate <= 0:
        raise ValueError("Offered rate must be positive")
    rng = random.Random(seed)
    offset = 0.0
    while offset < duration:
        yield round(offset * NS)
        offset += rng.expovariate(rate)


async def replay(adapter, plan, *, fleet, seed, scenario, warmup, duration, rate, budget=None):
    if fleet < 1 or warmup < 0 or duration <= 0 or (scenario == "startup" and duration <= 10):
        raise ValueError("Require a positive fleet/duration, non-negative warmup, and over 10 s for startup")
    if scenario not in {"steady", "startup"}:
        raise ValueError(f"Unknown scenario: {scenario}")
    if scenario == "startup" and warmup:
        raise ValueError("Cold startup uses zero warmup")
    clock = time.monotonic_ns
    events, samples, tasks = [], [], []
    oracle = {}
    available = asyncio.Queue()
    dispatch_cpu = time.process_time()
    agents_per_employee = plan.get("agents_per_employee", 10)
    agents = [Identity(f"agent-{index}", f"employee-{index // agents_per_employee}", "fleet")
              for index in range(fleet)]

    async def dispatch(identity, step):
        operation = Operation(step["operation"], step.get("args", {}))
        if operation.name == "sandbox_ready":
            return await asyncio.to_thread(adapter.sandbox_create, identity, plan["views"])
        return await asyncio.to_thread(adapter.execute, identity.agent, operation)

    async def measure(identity, task, step, arrival):
        when = arrival + round(NS * step.get("offset_s", 0))
        await until(when)
        sent = clock()
        try:
            reply = await dispatch(identity, step)
        except Exception as error:
            reply = Reply("error", str(error))
        done = clock()
        event = {
            "agent": identity.agent, "task": task, "step": step["id"],
            "operation": step["operation"], "task_scheduled_ns": arrival,
            "scheduled_ns": when, "sent_ns": sent, "completed_ns": done,
            "adapter_queue_ns": reply.queue_ns, "status": reply.status,
            "reply_hash": digest(reply.value),
            "version": reply.value.get("version") if isinstance(reply.value, dict) else None,
            "target": step.get("args", {}).get("path", step.get("args", {}).get("key")),
            "measure": step.get("measure", True),
        }
        events.append(event)
        return event

    async def run_task(index, arrival, template, identity=None):
        task = str(index)
        if identity is None:
            identity = await available.get()
            pooled = True
        else:
            pooled = False
        variables = {"task": task, "agent": identity.agent, "seed": str(seed)}
        steps = list(instantiate(template, variables))
        rules = oracle[task] = {step["id"]: step["expect"] for step in steps}
        observed = {}
        try:
            for step in steps:
                event = await measure(identity, task, step, arrival)
                observed[step["id"]] = event
            # Isolation and freshness are separate gates. They do not lower the
            # replay-fidelity score and mask the broken adapter's intended fault.
            validated = all(verdict(rules[step], event, observed) != "correct"
                            for step, event in observed.items())
            tasks.append({"id": task, "scheduled_ns": arrival, "completed_ns": clock(),
                          "validated": validated})
        finally:
            if pooled:
                available.put_nowait(identity)

    async def sample():
        when = start
        while when < end:
            await until(when)
            sent = clock()
            try:
                values = await asyncio.to_thread(adapter.stats)
            except Exception as error:
                values = {"error": str(error)}
            samples.append({"scheduled_ns": when, "sent_ns": sent, "completed_ns": clock(),
                            "values": values})
            when += NS

    if scenario == "steady":
        results = await asyncio.gather(*(asyncio.to_thread(adapter.sandbox_create, agent, plan["views"])
                                         for agent in agents))
        if any(reply.status != "ok" for reply in results):
            raise RuntimeError("Sandbox creation failed before steady replay")
        for agent in agents:
            available.put_nowait(agent)

    begin = clock() + 100_000_000
    start = begin + round(warmup * NS)
    end = start + round(duration * NS)
    if scenario == "startup":
        arrivals = [round(10 * NS * index / fleet) for index in range(fleet)]
        template = [{"id": "ready", "operation": "sandbox_ready"}, *plan["steps"]]
    else:
        arrivals = schedule(seed, rate, warmup + duration)
        template = plan["steps"]

    running = set()
    sampler = asyncio.create_task(sample())
    try:
        for index, offset in enumerate(arrivals):
            when = begin + offset
            await until(when)
            identity = agents[index] if scenario == "startup" else None
            task = asyncio.create_task(run_task(index, when, template, identity))
            running.add(task)
            # Completed tasks are removed after their result is inspected.
            for finished in [job for job in running if job.done()]:
                finished.result()
                running.remove(finished)
        await until(end)
        # Cancel arrivals still waiting for a slot. In-flight tool calls drain
        # before the adapter is torn down and are scored against the cutoff.
        if running:
            _, pending = await asyncio.wait(running, timeout=plan.get("drain_seconds", 30))
            if pending:
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
            for task in running - pending:
                task.result()
    finally:
        sampler.cancel()
        with suppress(asyncio.CancelledError):
            await sampler

    known = {task["id"] for task in tasks}
    if scenario == "startup":
        arrivals = [round(10 * NS * index / fleet) for index in range(fleet)]
    else:
        arrivals = schedule(seed, rate, warmup + duration)
    for index, offset in enumerate(arrivals):
        if str(index) not in known:
            tasks.append({"id": str(index), "scheduled_ns": begin + offset,
                          "completed_ns": end + 1, "validated": False})

    manifest = {
        "schema": 1, "scenario": scenario, "start_ns": start, "end_ns": end,
        "warmup_seconds": warmup, "seed": seed, "fleet": fleet, "plan_sha256": digest(plan),
        "offered_tasks_per_second": rate if scenario == "steady" else None,
        "budget_dollars_per_hour": budget,
        "load_generator_cpu_seconds": time.process_time() - dispatch_cpu,
    }
    return {"manifest": manifest, "events": events, "tasks": tasks, "oracle": oracle, "stats": samples}


def recompute(bundle):
    events = list(verify_events(bundle["events"], bundle["oracle"]))
    by_task = {}
    for event in events:
        by_task.setdefault(event["task"], {})[event["step"]] = event["verdict"]
    tasks = []
    for task in bundle["tasks"]:
        expected = bundle["oracle"].get(task["id"], {})
        observed = by_task.get(task["id"], {})
        validated = bool(expected) and expected.keys() == observed.keys() and "correct" not in observed.values()
        tasks.append({**task, "validated": validated})
    return score(bundle["manifest"], events, tasks)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path, help="Trusted replay plan JSON")
    parser.add_argument("output", type=Path)
    parser.add_argument("--tool-image", required=True)
    parser.add_argument("--postgres-image", required=True)
    parser.add_argument("--fleet", type=int, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--scenario", choices=["steady", "startup"], required=True)
    parser.add_argument("--warmup", type=float)
    parser.add_argument("--duration", type=float, default=1200)
    parser.add_argument("--rate", type=float, required=True, help="Offered task arrivals per second in steady replay")
    parser.add_argument("--budget-dollars-per-hour", type=float)
    args = parser.parse_args()
    plan = json.loads(args.plan.read_bytes())
    from fleet_conventional import ConventionalAdapter

    adapter = ConventionalAdapter(args.tool_image, args.postgres_image)
    repos = [RepositoryInput(item["key"], args.plan.parent / item["bundle"], item["revision"])
             for item in plan["repositories"]]
    warmup = args.warmup if args.warmup is not None else (300 if args.scenario == "steady" else 0)
    try:
        adapter.org_setup(repos, plan["memory_seed"], {})
        bundle = asyncio.run(replay(adapter, plan, fleet=args.fleet, seed=args.seed,
                                    scenario=args.scenario, warmup=warmup, duration=args.duration,
                                    rate=args.rate, budget=args.budget_dollars_per_hour))
    finally:
        adapter.close()
    bundle["result"] = recompute(bundle)
    with args.output.open("xb") as output:
        output.write(canonical(bundle) + b"\n")
    print(json.dumps(bundle["result"]["gates"], sort_keys=True))
    if not bundle["result"]["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
