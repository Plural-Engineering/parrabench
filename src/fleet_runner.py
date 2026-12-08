"""Run an open-loop replay plan and write evidence for replay scoring."""

import argparse
import asyncio
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
import hashlib
import json
from pathlib import Path
import random
import time
from datetime import datetime, timezone

from fleet_adapter import Identity, Operation, Reply, RepositoryInput
from fleet_score import NS, score
from fleet_dataset import canonical_json as canonical


SCENARIOS = {"steady": (.8, 3), "startup": (.8, 2), "hotspot": (1.4, 20)}
VISIBILITY_POLL_NS = 10_000_000
FINDING_CAS_ATTEMPTS = 64
FINDING_RETRY_NS = 10_000_000


def finding_retry_exhausted(event):
    attempts = event.get("publication_attempts", ())
    return len(attempts) == FINDING_CAS_ATTEMPTS and all(
        attempt.get("put", {}).get("status") == "conflict" for attempt in attempts
    )


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def pytest_outcomes(result):
    marker = "\nPARRABENCH_TEST_OUTCOMES "
    if not isinstance(result, dict) or result.get("exit") not in {0, 1}:
        return None
    stdout = result.get("stdout", "")
    if marker not in stdout:
        return None
    try:
        return json.loads(stdout.rsplit(marker, 1)[1])
    except json.JSONDecodeError:
        return None


def verdict(rule, event, prior):
    if "ack" in rule and event["status"] == "missing":
        ack = prior[rule["ack"]]["completed_ns"]
        return "fresh" if event["sent_ns"] > ack + rule["bound_ns"] else "ok"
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
    if "exit" in rule and event.get("exit") != rule["exit"]:
        return "correct"
    if "test_outcomes_hash" in rule and event.get("test_outcomes_hash") != rule["test_outcomes_hash"]:
        return "correct"
    if "cas" in rule:
        successes = sum(prior[step]["status"] == "ok" for step in rule["cas"])
        if successes != 1:
            return "correct"
    return "ok"


def verify_events(events, oracle, *, measure_visibility=False, score_retry_exhaustion=False):
    findings = {}
    for event in events:
        rule = oracle[event["task"]][event["step"]]
        if rule.get("publishes_finding"):
            attempts = event.get("publication_attempts")
            if attempts is None or event["status"] == "ok":
                sent = attempts[-1]["put"]["sent_ns"] if attempts else event["sent_ns"]
                findings[event["target"], rule["version"], rule["sha256"]] = sent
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
        polling = measure_visibility and rule.get("visibility")
        if score_retry_exhaustion and rule.get("publishes_finding") and finding_retry_exhausted(event):
            event["verdict"] = "sustained"
        elif polling:
            ack = prefix[rule["ack"]]["completed_ns"]
            event["checked_gate"] = "fresh"
            event["verdict"] = "fresh"
            for attempt in [raw, *raw.get("visibility_polls", [])]:
                state = finding_read(rule, attempt, findings)
                if state == "correct":
                    event["verdict"] = state
                    break
                if state == "ok" and attempt["completed_ns"] <= ack + rule["bound_ns"]:
                    event["verdict"] = state
                    event["publish_to_visible_ns"] = attempt["completed_ns"] - ack
                    break
            if event["verdict"] != "ok":
                event["visibility_unobserved"] = True
        elif rule.get("shared_finding"):
            event["verdict"] = finding_read(rule, event, findings)
            if event["verdict"] == "pending":
                event["verdict"] = "fresh"
        else:
            event["verdict"] = verdict(rule, event, prefix)
        if rule.get("gate") == "private edits":
            event["checked_gate"] = "private edits"
        elif "ack" in rule and event["sent_ns"] > prefix[rule["ack"]]["completed_ns"] + rule["bound_ns"]:
            event["checked_gate"] = "fresh"
        if (not polling and rule.get("visibility") and event["status"] == "ok"
                and rule.get("sha256") == event["reply_hash"]):
            event["publish_to_visible_ns"] = event["completed_ns"] - prefix[rule["ack"]]["completed_ns"]
        prior[key] = event
        yield event


def finding_read(rule, event, findings):
    if event["status"] == "missing":
        return "pending"
    if event["status"] != "ok":
        return "correct"
    if event["reply_hash"] == rule["sha256"] and event["version"] == rule["min_version"]:
        return "ok"
    if rule.get("shared_finding"):
        published = findings.get((event["target"], event["version"], event["reply_hash"]))
        if published is not None and published <= event["completed_ns"]:
            return "ok" if event["version"] >= rule["min_version"] else "pending"
    if event["version"] is not None and event["version"] < rule["min_version"]:
        if event["reply_hash"] in rule.get("permitted_old_hashes", []):
            return "pending"
    return "correct"


async def until(when):
    while (remaining := when - time.monotonic_ns()) > 0:
        await asyncio.sleep(max(0, (remaining - 1_500_000) / NS))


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
        if "text_bytes" in rule:
            rule["value"] = {"bytes": base64.b64encode(rule.pop("text_bytes").encode()).decode()}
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


async def replay(adapter, plan, *, fleet, seed, scenario, warmup, duration, rate, budget=None, hotspot=None,
                 fanout=None, calibration=False):
    if scenario not in SCENARIOS:
        raise ValueError(f"Unknown scenario: {scenario}")
    default_hotspot, default_fanout = SCENARIOS[scenario]
    hotspot = default_hotspot if hotspot is None else hotspot
    fanout = default_fanout if fanout is None else fanout
    agents_per_employee = plan.get("agents_per_employee", 10)
    if type(agents_per_employee) is not int or agents_per_employee < 1:
        raise ValueError("Agents per employee must be a positive integer")
    # Keep a second employee in small multi-agent fleets for cross-team checks.
    if fleet > 1:
        agents_per_employee = min(agents_per_employee, fleet - 1)
    employees = len(range(0, fleet, agents_per_employee))
    if fanout < 1:
        raise ValueError("Fanout must be positive")
    # Resident agents, dedicated peer and scope probes, and telemetry.
    with ThreadPoolExecutor(max_workers=max(1, fleet) + employees + max(employees, fanout) + 8, thread_name_prefix="fleet") as executor:
        return await _replay(executor, adapter, plan, fleet=fleet, seed=seed, scenario=scenario,
                             warmup=warmup, duration=duration, rate=rate, budget=budget, hotspot=hotspot,
                             fanout=fanout, calibration=calibration, agents_per_employee=agents_per_employee)


async def _replay(executor, adapter, plan, *, fleet, seed, scenario, warmup, duration, rate, budget,
                  hotspot, fanout, calibration, agents_per_employee):
    if fleet < 1 or warmup < 0 or duration <= 0 or hotspot < 0 or (scenario == "startup" and duration <= 10):
        raise ValueError("Require a positive fleet/duration, non-negative warmup, and over 10 s for startup")
    if calibration and (fleet != 1 or scenario == "startup" or warmup):
        raise ValueError("Calibration requires F=1 and zero timed warmup in a Poisson scenario")
    if scenario == "startup" and warmup:
        raise ValueError("Cold startup uses zero warmup")
    clock = time.monotonic_ns
    started_at = datetime.now(timezone.utc).isoformat()
    arrival_jitter = []
    events, samples, tasks = [], [], []
    admissions = {}
    oracle = {}
    available = asyncio.Queue()
    loop = asyncio.get_running_loop()

    def submit(function, *args):
        return loop.run_in_executor(executor, function, *args)

    start_cpu = end_cpu = None
    locks = {}
    employees = len(range(0, fleet, agents_per_employee))
    peer_count = max(employees, fanout)
    team_count = max(2, (employees + 3) // 4)
    identity_rng = random.Random(seed ^ 0x9186)
    ids = [f"agent-{identity_rng.getrandbits(128):032x}"
           for _ in range(fleet + employees + peer_count)]
    agents = [Identity(ids[index], f"employee-{index // agents_per_employee}",
                       f"team-{index // agents_per_employee % team_count}")
              for index in range(fleet)]
    strangers = {
        employee: Identity(ids[fleet + index], f"employee-{employees + index}",
                           f"team-{(index + 1) % team_count}")
        for index, employee in enumerate(dict.fromkeys(agent.employee for agent in agents))
    }
    peers = [Identity(ids[fleet + employees + index], f"employee-{2 * employees + index}",
                      f"team-{index % team_count}")
             for index in range(peer_count)]
    probes = [*peers, *strangers.values()]
    for agent in [*agents, *probes]:
        locks[agent.agent] = asyncio.Lock()
    positions = {agent.agent: index for index, agent in enumerate(agents)}
    findings = {}

    def dispatch(identity, step):
        sent = clock()
        operation = Operation(step["operation"], step.get("args", {}))
        try:
            if operation.name == "sandbox_ready":
                reply = adapter.sandbox_create(identity, plan["views"])
                if reply.status == "ok" and "probe" in step:
                    reply = adapter.execute(identity.agent, Operation("read", step["probe"]))
            else:
                reply = adapter.execute(identity.agent, operation)
        except Exception as error:
            reply = Reply("error", str(error))
        return sent, clock(), reply

    async def measure(identity, task, step, arrival, when, *, record=True):
        await until(when)
        async with locks[identity.agent]:
            queued = clock()
            sent, done, reply = await submit(dispatch, identity, step)
        event = {
            "agent": identity.agent, "task": task, "step": step["id"],
            "operation": step["operation"], "task_scheduled_ns": arrival,
            "scheduled_ns": when, "sent_ns": sent, "completed_ns": done,
            "executor_lag_ns": sent - queued,
            "adapter_queue_ns": reply.queue_ns, "status": reply.status,
            "reply_hash": digest(reply.value),
            "version": reply.value.get("version") if isinstance(reply.value, dict) else None,
            "exit": reply.value.get("exit") if isinstance(reply.value, dict) else None,
            "target": step.get("args", {}).get("path", step.get("args", {}).get("key")),
            "measure": step.get("measure", True) and step.get("actor") not in {"witness", "stranger"},
            "read_bytes": (len(base64.b64decode(reply.value["bytes"])) if isinstance(reply.value, dict)
                           and "bytes" in reply.value and step["operation"] in {"read", "sandbox_ready"}
                           else None),
        }
        if step["operation"] == "exec":
            outcomes = pytest_outcomes(reply.value)
            if outcomes is not None:
                event["test_outcomes_hash"] = digest(outcomes)
        if record:
            events.append(event)
        return event

    async def publish_finding(actor, task, step, arrival, when):
        args, rule = step["args"], step["expect"]
        key = args["key"]
        lookup = {**step, "operation": "mem_get", "args": {"key": key}}
        attempts = []
        retry_at = when
        # Bound contention retries so an unavailable key cannot stall the fleet.
        rng = random.Random(f"{seed}:{task}:{step['id']}")
        for _ in range(FINDING_CAS_ATTEMPTS):
            read = await measure(actor, task, lookup, arrival, retry_at, record=False)
            attempt = {"read": read}
            attempts.append(attempt)
            if read["status"] == "missing":
                version = 1
            elif read["status"] == "ok" and type(read["version"]) is int and read["version"] >= 1:
                version = read["version"] + 1
            else:
                break
            published_hash = digest({"version": version, "value": args["value"]})
            rule.update(version=version, sha256=published_hash)
            findings[key, version, published_hash] = clock()
            put = {**step, "args": {**args, "expect_version": version - 1}}
            write = await measure(actor, task, put, arrival, read["completed_ns"], record=False)
            attempt["put"] = write
            if write["status"] != "conflict":
                break
            retry_at = write["completed_ns"] + rng.randint(FINDING_RETRY_NS // 2, FINDING_RETRY_NS * 3 // 2)

        first = attempts[0]["read"]
        last = attempts[-1].get("put", attempts[-1]["read"])
        event = {**last, "operation": "mem_put", "scheduled_ns": when, "sent_ns": first["sent_ns"],
                 "status": last["status"] if "put" in attempts[-1] else "error",
                 "executor_lag_ns": max(operation["executor_lag_ns"] for row in attempts
                                        for operation in row.values()),
                 "adapter_queue_ns": sum(operation["adapter_queue_ns"] for row in attempts
                                         for operation in row.values()),
                 "publication_attempts": attempts}
        events.append(event)
        return event

    async def run_task(index, arrival, template, identity=None, *, finding_key=""):
        task = str(index)
        if identity is None:
            identity = await available.get()
            pooled = True
            admitted = clock()
        else:
            pooled = False
            admitted = arrival
        admissions[task] = admitted
        variables = {"task": task, "agent": identity.agent, "seed": str(seed), "finding_key": finding_key}
        steps = []
        for step in instantiate(template, variables):
            if step.get("fanout"):
                steps.extend({**step, "id": f'{step["id"]}-{rank}', "peer_rank": rank,
                              "parallel": step["id"]} for rank in range(fanout))
            else:
                steps.append(step)
        if fleet == 1:
            # The only working identity must itself exercise a cross-team denial.
            # Reverse the team-scope publication and read without a second slot.
            team_puts = {step["id"]: step for step in steps
                         if step["operation"] == "mem_put" and step.get("args", {}).get("scope") == "team"
                         and step.get("actor", "self") == "self"}
            for step in steps:
                if (step.get("actor") == "stranger" and step["operation"] == "mem_get"
                        and step["expect"].get("gate") == "private edits"
                        and step.get("after") in team_puts):
                    team_puts[step["after"]]["actor"] = "stranger"
                    step.update(actor="self", measure=False)
        position = positions[identity.agent]
        witness = peers[position % len(peers)]
        actors = {"self": identity, "peer": witness, "witness": witness,
                  "stranger": strangers[identity.employee]}
        rules = oracle[task] = {step["id"]: step["expect"] for step in steps}
        if len(rules) != len(steps):
            raise ValueError("Duplicate step identifier in replay plan")
        observed = {}
        previous_ns = admitted

        async def run_step(step):
            dependency = step.get("after")
            if dependency:
                ready = observed[dependency]["completed_ns"] + round(NS * step.get("after_seconds", 0))
            else:
                ready = previous_ns
            when = max(ready, admitted + round(NS * step.get("offset_s", 0)))
            when += round(NS * step.get("think_ms", 0) / 1000)
            actor = actors[step.get("actor", "self")]
            if "peer_rank" in step:
                actor = peers[(position + step["peer_rank"]) % len(peers)]
            rule = step["expect"]
            if rule.get("shared_finding") and finding_retry_exhausted(observed[rule["ack"]]):
                # A rejected publish has no acknowledgement to measure.
                observed[step["id"]] = observed[rule["ack"]]
                return previous_ns
            if rule.get("publishes_finding"):
                event = await publish_finding(actor, task, step, arrival, when)
            else:
                if rule.get("shared_finding"):
                    publication = rules[rule["ack"]]
                    rule.update(sha256=publication.get("sha256"), min_version=publication.get("version", 1))
                event = await measure(actor, task, step, arrival, when)
                if rule.get("visibility"):
                    polls = event["visibility_polls"] = []
                    deadline = observed[rule["ack"]]["completed_ns"] + rule["bound_ns"]
                    attempt = event
                    while finding_read(rule, attempt, findings) == "pending":
                        next_poll = max(clock(), attempt["sent_ns"] + VISIBILITY_POLL_NS)
                        if next_poll > deadline:
                            break
                        attempt = await measure(actor, task, step, arrival, next_poll, record=False)
                        polls.append(attempt)
            observed[step["id"]] = event
            attempts = event.get("visibility_polls")
            return (attempts[-1] if attempts else event)["completed_ns"]

        try:
            index = 0
            while index < len(steps):
                step = steps[index]
                group = step.get("parallel")
                following = index + 1
                if group is not None:
                    while following < len(steps) and steps[following].get("parallel") == group:
                        following += 1
                    previous_ns = max(await asyncio.gather(*(run_step(item) for item in steps[index:following])))
                else:
                    previous_ns = await run_step(step)
                index = following
            tasks.append({"id": task, "scheduled_ns": arrival, "admitted_ns": admitted, "completed_ns": clock()})
        finally:
            if pooled:
                available.put_nowait(identity)

    async def sample():
        when = start
        while calibration or when < end:
            await until(when)
            sent = clock()
            try:
                values = await submit(adapter.stats)
            except Exception as error:
                values = {"error": str(error)}
            samples.append({"scheduled_ns": when, "sent_ns": sent, "completed_ns": clock(),
                            "values": values})
            when += NS

    preloaded = probes if scenario == "startup" else [*probes, *agents]
    results = await asyncio.gather(*(submit(adapter.sandbox_create, agent, plan["views"]) for agent in preloaded))
    if any(reply.status != "ok" for reply in results):
        raise RuntimeError("Sandbox creation failed during setup")
    if scenario != "startup":
        for agent in agents:
            available.put_nowait(agent)

    begin = clock() + 100_000_000
    start = begin + round(warmup * NS)
    end = start + round(duration * NS)

    async def cpu_window():
        nonlocal start_cpu, end_cpu
        await until(start)
        start_cpu = time.process_time()
        await until(end)
        end_cpu = time.process_time()

    planned = plan.get("templates") or [{"steps": plan["steps"]}]
    selection_rng = random.Random(seed ^ 0x72AE)
    shared_rng = random.Random(seed ^ 0x624C)
    shared_reads = list(plan.get("shared_reads", []))
    shared_rng.shuffle(shared_reads)
    weights = [rank ** -hotspot for rank in range(1, len(shared_reads) + 1)]

    def select_template(template):
        chosen = template["steps"]
        finding_key = ""
        if shared_reads:
            shared = shared_rng.choices(shared_reads, weights=weights, k=1)[0]
            finding_key = shared.get("finding_key", "")
            chosen = [*shared["steps"], *chosen]
        if scenario == "startup":
            ready = {"id": "ready", "operation": "sandbox_ready"}
            if startup_probe := plan.get("startup_probe"):
                ready.update(probe=startup_probe["args"], expect=startup_probe["expect"])
            chosen = [ready, *chosen]
        return {"template": chosen, "finding_key": finding_key}

    if scenario == "startup":
        arrivals = [round(10 * NS * index / fleet) for index in range(fleet)]
    else:
        arrivals = [] if calibration else list(schedule(seed, rate, warmup + duration))

    running = set()
    sampler = asyncio.create_task(sample())
    cpu = asyncio.create_task(cpu_window()) if not calibration else None
    try:
        if calibration:
            await until(start)
            await run_task(-1, clock(), **select_template(planned[0]))
            start = clock()
            start_cpu = time.process_time()
            for index, template in enumerate(planned):
                when = clock()
                arrival_jitter.append(0)
                await run_task(index, when, **select_template(template))
            end = clock()
            end_cpu = time.process_time()
        for index, offset in enumerate(arrivals):
            when = begin + offset
            await until(when)
            if when >= start:
                arrival_jitter.append(clock() - when)
            identity = agents[index] if scenario == "startup" else None
            task = asyncio.create_task(run_task(index, when, identity=identity,
                                                **select_template(selection_rng.choice(planned))))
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
        if cpu is not None:
            await cpu
    finally:
        if cpu is not None:
            cpu.cancel()
        sampler.cancel()
        with suppress(asyncio.CancelledError):
            await sampler

    known = {task["id"] for task in tasks}
    for index, offset in enumerate(arrivals):
        if str(index) not in known:
            tasks.append({"id": str(index), "scheduled_ns": begin + offset,
                          "admitted_ns": admissions.get(str(index)), "completed_ns": end + 1})

    manifest = {
        "schema": 5, "scenario": scenario, "start_ns": start, "end_ns": end,
        "started_at_utc": started_at,
        "arrival_schedule_lag_ns": arrival_jitter,
        "warmup_seconds": warmup, "seed": seed, "fleet": fleet, "plan_sha256": digest(plan),
        "hotspot_skew": hotspot,
        "fanout": fanout,
        "calibration_tasks": len(planned) if calibration else 0,
        "calibration_template_ids": [template.get("task", str(index)) for index, template in enumerate(planned)]
        if calibration else [],
        "workload": plan.get("workload", "generated-fixture"),
        "dataset": plan.get("dataset"),
        "offered_tasks_per_second": rate if scenario != "startup" else None,
        "budget_dollars_per_hour": budget,
        "load_generator_cpu_seconds": end_cpu - start_cpu,
        "probe_sandboxes": len(probes),
        "employees": employees,
        "agents_per_employee": agents_per_employee,
        "active_teams": min(employees, team_count),
    }
    return {"manifest": manifest, "events": events, "tasks": tasks, "oracle": oracle, "stats": samples}


def recompute(bundle):
    manifest = bundle["manifest"]
    events = list(verify_events(bundle["events"], bundle["oracle"],
                               measure_visibility=manifest.get("schema", 0) >= 3,
                               score_retry_exhaustion=manifest.get("schema", 0) >= 5))
    by_task = {}
    for event in events:
        by_task.setdefault(event["task"], {})[event["step"]] = event["verdict"]
    tasks = []
    for task in bundle["tasks"]:
        expected = bundle["oracle"].get(task["id"], {})
        observed = by_task.get(task["id"], {})
        exhausted = "sustained" in observed.values()
        validated = (bool(expected) and expected.keys() == observed.keys()
                     and "correct" not in observed.values() and not exhausted)
        tasks.append({**task, "validated": validated, "publication_retry_exhausted": exhausted})
    return score(manifest, events, tasks)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path, help="Trusted replay plan JSON")
    parser.add_argument("output", type=Path)
    parser.add_argument("--tool-image", required=True)
    parser.add_argument("--postgres-image", required=True)
    parser.add_argument("--fleet", type=int, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--scenario", choices=SCENARIOS, required=True)
    parser.add_argument("--warmup", type=float)
    parser.add_argument("--duration", type=float, default=1200)
    parser.add_argument("--rate", type=float, required=True, help="Offered task arrivals per second in steady replay")
    parser.add_argument("--budget-dollars-per-hour", type=float)
    parser.add_argument("--hotspot", type=float)
    parser.add_argument("--fanout", type=int)
    parser.add_argument("--calibrate", action="store_true")
    args = parser.parse_args()
    plan = json.loads(args.plan.read_bytes())
    from fleet_conventional import ConventionalAdapter

    adapter = ConventionalAdapter(args.tool_image, args.postgres_image)
    repos = [RepositoryInput(item["key"], args.plan.parent / item["bundle"], item["revision"])
             for item in plan["repositories"]]
    warmup = args.warmup if args.warmup is not None else (0 if args.calibrate or args.scenario == "startup" else 300)
    try:
        adapter.org_setup(repos, plan["memory_seed"], {})
        configuration = adapter.configuration()
        environment = plan.get("environment", plan.get("dataset", {}))
        expected_tool_image = environment.get("tool_image_id")
        expected_digests = set(environment.get("tool_image_digests") or [])
        if expected_digests and not expected_digests.intersection(configuration["tool_image_digests"]):
            raise ValueError("Registry digest does not match the workload validation image")
        if expected_tool_image and configuration["tool_image_id"] != expected_tool_image:
            raise ValueError("Replay tool image does not match the workload validation image")
        bundle = asyncio.run(replay(adapter, plan, fleet=args.fleet, seed=args.seed,
                                    scenario=args.scenario, warmup=warmup, duration=args.duration,
                                    rate=args.rate, budget=args.budget_dollars_per_hour,
                                    hotspot=args.hotspot, fanout=args.fanout, calibration=args.calibrate))
    finally:
        adapter.close()
    bundle["manifest"]["platform"] = configuration
    bundle["result"] = recompute(bundle)
    with args.output.open("xb") as output:
        output.write(canonical(bundle) + b"\n")
    print(json.dumps(bundle["result"]["gates"], sort_keys=True))
    if not bundle["result"]["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
