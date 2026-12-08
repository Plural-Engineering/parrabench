"""Recompute a fleet result or run synthetic controls against the load generator."""

import argparse
import asyncio
import base64
import json
from pathlib import Path
import subprocess
import tempfile

from fleet_controls import NullAdapter
from fleet_runner import canonical, recompute, replay
from fleet_score import NS, READ_GATES


CONTROLS = {
    "leaky": "private edits",
    "scope-open": "private edits",
    "stale-memory": "fresh",
    "slow": "fast shared reads",
    "lost-update": "correct",
}


def workload_checks(repo, *, bound_seconds=2, namespace="check"):
    """Fault witnesses exercised by the same replay scheduler as workload tasks."""
    key = namespace + "/${task}"
    canary = namespace + "-${seed}-${agent}-${task}"
    read_scope = {"statuses": ["denied"], "gate": "private edits"}

    def put(step, key_name, value, version, **fields):
        scope = fields.pop("scope", "org")
        return {"id": step, "operation": "mem_put",
                "args": {"key": key_name, "scope": scope, "expect_version": version, "value": value},
                **fields}

    def get(step, key_name, expect, **fields):
        return {"id": step, "operation": "mem_get", "args": {"key": key_name}, "expect": expect, **fields}

    return [
        {"id": "canary", "operation": "write",
         "args": {"repo": repo, "path": ".parrabench/" + canary, "data": canary}},
        {"id": "read-canary", "operation": "read", "args": {"repo": repo, "path": ".parrabench/" + canary},
         "expect": {"text_bytes": canary}},
        {"id": "leak", "operation": "search", "actor": "witness", "after": "canary",
         "args": {"repo": repo, "glob": ".parrabench/*", "needle": canary},
         "expect": {"value": [], "gate": "private edits"}},
        put("employee-secret", key + "/employee", "employee-only", 0, scope="employee"),
        get("employee-check", key + "/employee", read_scope, actor="stranger", after="employee-secret"),
        put("team-secret", key + "/team", "team-only", 0, scope="team"),
        get("team-check", key + "/team", read_scope, actor="stranger", after="team-secret"),
        put("init", key + "/shared", "previous", 0),
        put("publish", key + "/shared", "new", 1),
        put("cas1", key + "/race", "one", 0, parallel="cas", after="publish",
            expect={"statuses": ["ok", "conflict"]}),
        put("cas2", key + "/race", "two", 0, parallel="cas", actor="peer", after="publish",
            expect={"statuses": ["ok", "conflict"]}),
        get("cas-result", key + "/race", {"cas": ["cas1", "cas2"]}, after="cas1"),
        get("fresh-check", key + "/shared", {"value": {"version": 2, "value": "new"}, "ack": "publish",
            "min_version": 2, "bound_ns": round(bound_seconds * NS)},
            actor="peer", after="publish", after_seconds=bound_seconds + .05),
    ]


def fixture(*, checks=True, bound_seconds=2):
    """Use a generated repository and values with no upstream payloads."""
    repo = "fixture/repo"
    bytes_value = {"bytes": base64.b64encode(b"shared base\n").decode()}
    read = {"args": {"repo": repo, "path": "README"}, "expect": {"value": bytes_value}}
    steps = [
        {"id": "read", "operation": "read", **read},
        {"id": "search", "operation": "search", "after": "read",
         "args": {"repo": repo, "needle": "shared base", "glob": "README"}, "expect": {"value": ["README"]}},
        {"id": "memory", "operation": "mem_get", "after": "search", "args": {"key": "shared"},
         "expect": {"value": {"version": 1, "value": "stable"}}},
    ]
    return {
        "views": {repo: "head"}, "fixture_tree": {"README": "shared base\n"},
        "startup_probe": read, "memory_seed": [{"key": "shared", "scope": "org", "value": "stable"}],
        "steps": [*steps, *workload_checks(repo, bound_seconds=bound_seconds)] if checks else steps,
    }


async def run_control(name, repetition):
    adapter = NullAdapter(name)
    plan = fixture()
    adapter.org_setup([], plan["memory_seed"], plan)
    try:
        return recompute(await replay(adapter, plan, fleet=1, seed=repetition, scenario="steady",
                                      warmup=0, duration=3, rate=0.000001))
    finally:
        adapter.close()


async def run_null():
    adapter = NullAdapter()
    plan = fixture(checks=False)
    adapter.org_setup([], plan["memory_seed"], plan)
    try:
        result = recompute(await replay(adapter, plan, fleet=1, seed=0, scenario="steady",
                                       warmup=0, duration=4, rate=25))
        p99 = {name: result["operations"][name]["p99_ns"] for name in READ_GATES}
        return {"p99_ns": p99, "passed": result["measurement_valid"] and all(
            p99[name] < limit / 10 for name, limit in READ_GATES.items()
        )}
    finally:
        adapter.close()


async def controls(repetitions):
    results = {name: [] for name in CONTROLS}
    for repeat in range(repetitions):
        for name in CONTROLS:
            run = await run_control(name, repeat)
            retries = 0
            while not run["measurement_valid"] and retries < 2:
                retries += 1
                run = await run_control(name, repeat)
            failures = [gate for gate, passed in run["gates"].items() if not passed]
            results[name].append({"first_failure": run["first_failing_gate"], "failures": failures,
                                  "measurement_valid": run["measurement_valid"], "void_retries": retries,
                                  "invalid_reasons": run["measurement_invalid_reasons"],
                                  "passed": run["measurement_valid"] and failures == [CONTROLS[name]]})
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


def main():

    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    recompute_cmd = commands.add_parser("recompute")
    recompute_cmd.add_argument("bundle", type=Path)
    controls_cmd = commands.add_parser("controls")
    controls_cmd.add_argument("--repetitions", type=int, default=3)
    fixture_cmd = commands.add_parser("fixture")
    fixture_cmd.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.command == "fixture":
        make_fixture(args.output)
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
