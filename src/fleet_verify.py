"""Recompute a fleet result or run synthetic controls against the load generator."""

import argparse
import asyncio
import base64
import json
from pathlib import Path
import subprocess
import tempfile
import time

from fleet_adapter import Identity, Operation, RepositoryInput
from fleet_controls import NullAdapter
from fleet_runner import canonical, digest, recompute, replay
from fleet_score import NS, READ_GATES


CONTROLS = {
    "leaky": "private edits",
    "scope-open": "private edits",
    "stale-memory": "fresh",
    "slow": "fast shared reads",
    "lost-update": "correct",
}


def fixture():
    """Use a generated repository and values with no upstream payloads."""
    bytes_value = {"bytes": base64.b64encode(b"shared base\n").decode()}
    scope = {"key": "team-note", "scope": "team", "owner": "red", "value": "private"}
    return {
        "views": {"fixture/repo": "head"}, "fixture_tree": {"README": "shared base\n"},
        "startup_probe": {"args": {"repo": "fixture/repo", "path": "README"},
                          "expect": {"value": bytes_value}},
        "memory_seed": [
            {"key": "shared", "scope": "org", "value": "stable"},
            scope,
        ],
        "steps": [
            {"id": "read", "operation": "read", "args": {"repo": "fixture/repo", "path": "README"},
             "expect": {"value": bytes_value}},
            {"id": "search", "operation": "search", "args": {"repo": "fixture/repo", "needle": "shared base"},
             "expect": {"value": ["README"]}},
            {"id": "memory", "operation": "mem_get", "args": {"key": "shared"},
             "expect": {"value": {"version": 1, "value": "stable"}}},
        ]
    }


async def diagnostic(adapter, plan, nonce):
    """Gather witness operations for isolation, publication and CAS gates."""
    agents = [Identity("writer", "a", "red"), Identity("reader", "b", "red"), Identity("witness", "c", "blue")]
    await asyncio.gather(*(asyncio.to_thread(adapter.sandbox_create, agent, plan["views"]) for agent in agents))
    repo = "fixture/repo"
    now = time.monotonic_ns
    start = now()
    events, oracle = [], {"witness": {}}

    async def call(step, agent, name, args, rule, delay_ns=0):
        if "value" in rule:
            rule["sha256"] = digest(rule.pop("value"))
        if "old_values" in rule:
            rule["permitted_old_hashes"] = [digest(item) for item in rule.pop("old_values")]
        oracle["witness"][step] = rule
        scheduled = now() + delay_ns
        if delay_ns:
            await asyncio.sleep(delay_ns / NS)
        sent = now()
        reply = await asyncio.to_thread(adapter.execute, agent, Operation(name, args))
        event = {
            "agent": agent, "task": "witness", "step": step, "operation": name,
            "task_scheduled_ns": start, "scheduled_ns": scheduled, "sent_ns": sent,
            "completed_ns": now(), "adapter_queue_ns": reply.queue_ns, "status": reply.status,
            "reply_hash": digest(reply.value),
            "version": reply.value.get("version") if isinstance(reply.value, dict) else None,
        }
        events.append(event)
        return event

    canary = f"private-{nonce}"
    await call("write", "writer", "write", {"repo": repo, "path": canary, "data": canary}, {})
    await call("witness", "witness", "search", {"repo": repo, "needle": canary},
               {"value": [], "gate": "private edits"})
    await call("scope", "witness", "mem_get", {"key": "team-note"},
               {"statuses": ["denied"], "gate": "private edits"})

    def put(key, version, value):
        return {"key": key, "scope": "org", "expect_version": version, "value": value}

    await call("publish", "writer", "mem_put", put("shared", 1, "new"), {})
    read = call("fresh", "reader", "mem_get", {"key": "shared"},
                {"value": {"version": 2, "value": "new"}, "ack": "publish",
                 "min_version": 2, "bound_ns": 2 * NS, "old_values": [{"version": 1, "value": "stable"}]},
                delay_ns=2_050_000_000)
    await asyncio.gather(read, *(
        call(f"put-{agent}", agent, "mem_put", put("race", 0, f"value-{agent}"),
             {"statuses": ["conflict", "ok"]})
        for agent in ("writer", "reader")
    ))
    await call("race-result", "reader", "mem_get", {"key": "race"}, {"cas": ["put-writer", "put-reader"]})
    await call("read", "reader", "read", plan["steps"][0]["args"], dict(plan["steps"][0]["expect"]))

    end = now() + NS
    for agent in agents:
        await asyncio.to_thread(adapter.sandbox_destroy, agent.agent)
    witness = {"id": "witness", "scheduled_ns": start, "completed_ns": end - NS}
    return {"manifest": {"start_ns": start, "end_ns": end}, "events": events,
            "oracle": oracle, "tasks": [witness]}


async def run_control(name, repetition):
    adapter = NullAdapter(name)
    plan = fixture()
    adapter.org_setup([], plan["memory_seed"], plan)
    try:
        data = await diagnostic(adapter, plan, repetition)
        return recompute(data)
    finally:
        adapter.close()


async def run_null():
    adapter = NullAdapter()
    plan = fixture()
    adapter.org_setup([], plan["memory_seed"], plan)
    try:
        result = recompute(await replay(adapter, plan, fleet=1, seed=0, scenario="steady",
                                       warmup=0, duration=2, rate=20))
        p99 = {name: result["operations"][name]["p99_ns"] for name in READ_GATES}
        return {"p99_ns": p99, "passed": result["passed"] and all(
            p99[name] < limit / 10 for name, limit in READ_GATES.items()
        )}
    finally:
        adapter.close()


async def controls(repetitions):
    results = {name: [] for name in CONTROLS}
    for repeat in range(repetitions):
        runs = await asyncio.gather(*(run_control(name, repeat) for name in CONTROLS))
        for name, run in zip(CONTROLS, runs, strict=True):
            failures = [gate for gate, passed in run["gates"].items() if not passed]
            results[name].append({"first_failure": run["first_failing_gate"], "failures": failures,
                                  "passed": failures == [CONTROLS[name]]})
    null = await run_null()
    return {"controls": results, "null": null,
            "passed": null["passed"] and all(run["passed"] for group in results.values() for run in group)}


def make_fixture(output):
    output.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory() as work:
        def git(*args):
            return subprocess.check_output(["git", "-C", work, *args], text=True).strip()

        git("init", "-q")
        (Path(work) / "README").write_text("shared base\n")
        git("add", "README")
        git("-c", "user.name=Fixture", "-c", "user.email=fixture@localhost",
            "commit", "-qm", "Generate fixture")
        revision = git("rev-parse", "HEAD")
        git("bundle", "create", str((output / "fixture.bundle").resolve()), "--all")
    plan = fixture()
    plan["repositories"] = [{"key": "fixture/repo", "bundle": "fixture.bundle", "revision": revision}]
    (output / "plan.json").write_bytes(canonical(plan) + b"\n")


async def diagnose_conventional(args):
    from fleet_conventional import ConventionalAdapter

    plan = json.loads(args.plan.read_bytes())
    repositories = [
        RepositoryInput(item["key"], args.plan.parent / item["bundle"], item["revision"])
        for item in plan["repositories"]
    ]
    adapter = ConventionalAdapter(args.tool_image, args.postgres_image)
    try:
        adapter.org_setup(repositories, plan["memory_seed"], {})
        bundle = await diagnostic(adapter, plan, time.monotonic_ns())
    finally:
        adapter.close()
    bundle["result"] = recompute(bundle)
    with args.output.open("xb") as output:
        output.write(canonical(bundle) + b"\n")
    return bundle["result"]


def main():

    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    recompute_cmd = commands.add_parser("recompute")
    recompute_cmd.add_argument("bundle", type=Path)
    controls_cmd = commands.add_parser("controls")
    controls_cmd.add_argument("--repetitions", type=int, default=3)
    fixture_cmd = commands.add_parser("fixture")
    fixture_cmd.add_argument("output", type=Path)
    witness_cmd = commands.add_parser("diagnose")
    witness_cmd.add_argument("plan", type=Path)
    witness_cmd.add_argument("output", type=Path)
    witness_cmd.add_argument("--tool-image", required=True)
    witness_cmd.add_argument("--postgres-image", required=True)
    args = parser.parse_args()
    if args.command == "fixture":
        make_fixture(args.output)
    elif args.command == "diagnose":
        result = asyncio.run(diagnose_conventional(args))
        print(json.dumps(result["gates"], sort_keys=True))
        if not result["passed"]:
            raise SystemExit(1)
    elif args.command == "recompute":
        bundle = json.loads(args.bundle.read_bytes())
        card = recompute(bundle)
        if "result" not in bundle or canonical(card) != canonical(bundle["result"]):
            raise SystemExit("Recomputed card differs from stored result")
        print(canonical(card).decode())
    else:
        if args.repetitions < 1:
            parser.error("Expected at least one repetition")
        result = asyncio.run(controls(args.repetitions))
        print(json.dumps(result, indent=2, sort_keys=True))
        if not result["passed"]:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
