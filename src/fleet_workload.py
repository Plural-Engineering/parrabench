"""Validate licence-eligible SWE-smith candidates and compile local replay plans."""

import argparse
import base64
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import subprocess

from fleet_adapter import Identity, Operation, RepositoryInput
from fleet_conventional import ConventionalAdapter
from fleet_dataset import Cache, SMITH, SMITH_REPOS, sha256, smith_candidates
from fleet_runner import canonical, digest, pytest_outcomes
from fleet_score import NS


PYTEST_WITNESS = """
import json
import os
import sys
import pytest

sys.path.insert(0, os.path.join(os.getcwd(), "src"))
sys.path.insert(0, os.getcwd())
os.environ["PYTHONPATH"] = os.pathsep.join(
    filter(None, [os.path.join(os.getcwd(), "src"), os.getcwd(), os.environ.get("PYTHONPATH")])
)

class Witness:
    def __init__(self):
        self.results = {}

    def pytest_runtest_logreport(self, report):
        if report.when == "call":
            self.results[report.nodeid] = report.outcome
        elif report.outcome != "passed":
            self.results[report.nodeid] = report.outcome

args = json.load(sys.stdin)
witness = Witness()
code = pytest.main(["-q", "-p", "no:cacheprovider", "--", *args], plugins=[witness])
print("\\nPARRABENCH_TEST_OUTCOMES " + json.dumps(witness.results, sort_keys=True))
sys.exit(code)
"""


def git(directory, *arguments, input=None):
    return subprocess.run(
        ["git", "-C", str(directory), *arguments], input=input, check=True, timeout=180,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    ).stdout


def checkout(repo, root):
    work = root / "source" / repo.name.replace("/", "__")
    revision = repo.revisions[0]
    work.mkdir(parents=True, exist_ok=True)
    git(work, "init", "--quiet")
    git(work, "fetch", "--depth", "1", f"https://github.com/{repo.name}.git", revision)
    git(work, "checkout", "--detach", "FETCH_HEAD")
    if git(work, "rev-parse", "HEAD").decode().strip() != revision:
        raise ValueError(f"Mismatched revision for {repo.name}")
    # Shallow commits can carry unresolved parent prerequisites in a bundle.
    # Fetch the pinned commit's history before constructing a portable bundle.
    git(work, "fetch", "--unshallow", f"https://github.com/{repo.name}.git", revision)
    bundle = root / f'{repo.name.replace("/", "__")}.bundle'
    git(work, "update-ref", "refs/heads/fleet-base", revision)
    git(work, "bundle", "create", str(bundle.resolve()), "refs/heads/fleet-base")
    return work, RepositoryInput(repo.name, bundle, revision)


def invoke(adapter, name, **args):
    reply = adapter.execute("validator", Operation(name, args))
    if reply.status != "ok":
        raise RuntimeError(f"{name}: {reply.status}: {reply.value}")
    return reply.value


def tests_step(repository, labels):
    return {"repo": repository, "argv": ["python3", "-c", PYTEST_WITNESS],
            "stdin": json.dumps(labels), "timeout": 180}


def validate(adapter, repo, row):
    f2p, p2p = set(row["FAIL_TO_PASS"]), set(row["PASS_TO_PASS"])
    if not f2p or f2p & p2p:
        return {"verdict": "invalid_labels"}
    labels = sorted(f2p | p2p)
    before_expected = {name: "failed" if name in f2p else "passed" for name in labels}
    after_expected = dict.fromkeys(labels, "passed")
    patch = {"repo": repo.key, "patch": row["patch"]}
    tests = tests_step(repo.key, labels)
    try:
        invoke(adapter, "apply_patch", **patch)
    except RuntimeError as error:
        return {"verdict": "patch_did_not_apply", "detail_hash": sha256(str(error).encode())}
    try:
        before = pytest_outcomes(invoke(adapter, "exec", **tests))
    except RuntimeError as error:
        return {"verdict": "buggy_test_execution_error", "detail_hash": sha256(str(error).encode())}
    if before != before_expected:
        return {"verdict": "unexpected_buggy_test_outcomes"}
    try:
        invoke(adapter, "apply_patch", **patch, reverse=True)
    except RuntimeError as error:
        return {"verdict": "patch_did_not_reverse", "detail_hash": sha256(str(error).encode())}
    try:
        after = pytest_outcomes(invoke(adapter, "exec", **tests))
    except RuntimeError as error:
        return {"verdict": "repaired_test_execution_error", "detail_hash": sha256(str(error).encode())}
    if after != after_expected:
        return {"verdict": "unexpected_repaired_test_outcomes"}
    return {"verdict": "validated", "test_labels_hash": sha256(canonical(labels))}


def compile_episode(work, repo, row, seed_key, nonce):
    revision = repo.revision
    changed = git(work, "apply", "--numstat", "-z", "-", input=row["patch"].encode()).split(b"\0")
    paths = []
    for entry in changed:
        parts = entry.split(b"\t", maxsplit=2)
        if len(parts) == 3 and parts[2]:
            path = parts[2].decode()
            blob = subprocess.run(["git", "-C", str(work), "show", f"{revision}:{path}"],
                                  capture_output=True, timeout=30)
            if blob.returncode == 0 and 0 < len(blob.stdout) <= 65_536:
                paths.append((path, blob.stdout))
    if not paths:
        return None
    path, content = min(paths)
    arguments = {"repo": repo.key, "path": path}
    read = {"args": arguments, "expect": {"value": {"bytes": base64.b64encode(content).decode()}}}
    filename = path.rsplit("/", 1)[-1]
    notice = f"Validated repair for {row['instance_id']}"
    canary = "private-${seed}-${agent}-${task}"
    finding_key = "finding/" + nonce + "/${task}"
    personal_key = "personal/" + nonce + "/${task}"
    patch = {"repo": repo.key, "patch": row["patch"]}
    labels = sorted(set(row["FAIL_TO_PASS"]) | set(row["PASS_TO_PASS"]))
    visibility = {"value": {"version": 1, "value": notice}, "ack": "publish",
                  "min_version": 1, "bound_ns": 2 * NS}
    return {
        "hotspot": f"{repo.key}:{path}",
        "probe": read,
        "steps": [
            {"id": "read", "operation": "read", **read},
            {"id": "search", "operation": "search",
             "args": {"repo": repo.key, "glob": path, "needle": ""},
             "expect": {"value": [path]}},
            {"id": "context", "operation": "mem_get", "args": {"key": seed_key},
             "expect": {"value": {"version": 1, "value": f"Prior task mappings for {filename}"}}},
            {"id": "bug", "operation": "apply_patch", "args": patch},
            {"id": "fix", "operation": "apply_patch", "args": {**patch, "reverse": True},
             "offset_s": .25, "after": "bug"},
            {"id": "test", "operation": "exec", "args": tests_step(repo.key, labels),
             "expect": {"exit": 0, "test_outcomes_hash": digest(dict.fromkeys(labels, "passed"))}},
            {"id": "canary", "operation": "write",
             "args": {"repo": repo.key, "path": ".parrabench/${task}-" + nonce,
                      "data": canary}},
            {"id": "witness", "operation": "search", "actor": "witness", "after": "canary",
             "args": {"repo": repo.key, "glob": ".parrabench/*", "needle": canary},
             "expect": {"value": [], "gate": "private edits"}},
            {"id": "publish", "operation": "mem_put",
             "args": {"key": finding_key, "scope": "org", "expect_version": 0, "value": notice}},
            {"id": "consume", "operation": "mem_get", "actor": "peer", "after": "publish",
             "args": {"key": finding_key},
             "expect": visibility},
            {"id": "consume-bound", "operation": "mem_get", "actor": "peer", "after": "publish",
             "after_seconds": 2.05, "args": {"key": finding_key}, "expect": visibility},
            {"id": "personal", "operation": "mem_put",
             "args": {"key": personal_key, "scope": "employee", "expect_version": 0, "value": "private"}},
            {"id": "denied", "operation": "mem_get", "actor": "stranger", "after": "personal",
             "args": {"key": personal_key}, "expect": {"statuses": ["denied"], "gate": "private edits"}},
        ],
        "seed_memory": {"key": seed_key, "scope": "org", "value": f"Prior task mappings for {filename}"},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--tool-image", required=True, help="Local image with Git, Python, pytest and task dependencies")
    parser.add_argument("--postgres-image", required=True)
    parser.add_argument("--repo", action="append", choices=[repo.name for repo in SMITH_REPOS])
    parser.add_argument("--limit-per-repo", type=int)
    args = parser.parse_args()
    if args.limit_per_repo is not None and args.limit_per_repo < 1:
        parser.error("--limit-per-repo must be positive")

    cache = Cache(args.cache)
    decisions = [repo.evidence(cache) for repo in SMITH_REPOS]
    selected = {repo.name: repo for repo in SMITH_REPOS if not args.repo or repo.name in args.repo}
    image_id = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}}", args.tool_image], text=True
    ).strip()
    args.output.mkdir(parents=True, exist_ok=False)
    grouped = defaultdict(list)
    columns = ("patch", "FAIL_TO_PASS", "PASS_TO_PASS")
    for row, decision in smith_candidates(cache, decisions, columns):
        key = decision["name"]
        if decision["allowed"] and key in selected:
            grouped[key].append(row)

    plan = {"workload": "swe-smith-validated-sample" if args.limit_per_repo else "swe-smith-verified",
            "dataset": {"source": SMITH.name, "revision": SMITH.revision, "tool_image_id": image_id},
            "views": {}, "repositories": [], "memory_seed": [], "templates": []}
    results = []
    for key, candidates in sorted(grouped.items()):
        candidates.sort(key=lambda item: item["instance_id"])
        work, repo = checkout(selected[key], args.output)
        adapter = ConventionalAdapter(args.tool_image, args.postgres_image)
        try:
            adapter.org_setup([repo], [], {})
            for row in candidates[:args.limit_per_repo]:
                adapter.sandbox_create(Identity("validator", "validation", "validation"), {key: repo.revision})
                try:
                    report = validate(adapter, repo, row)
                finally:
                    adapter.sandbox_destroy("validator")
                item_id = row["instance_id"]
                nonce = hashlib.sha256(item_id.encode()).hexdigest()[:16]
                results.append({"task": item_id, "repo": key, "revision": repo.revision,
                                "patch_hash": sha256(row["patch"].encode()), **report})
                if report["verdict"] != "validated":
                    continue
                trace = compile_episode(work, repo, row, f"seed/{nonce}", nonce)
                if trace:
                    plan["memory_seed"].append(trace["seed_memory"])
                    plan["templates"].append({
                        "hotspot": trace["hotspot"], "steps": trace["steps"],
                        "task": item_id, "trace_provenance": "generated",
                        "patch_provenance": {"kind": "borrowed", "licence": "MIT", "source": SMITH.name,
                                             "revision": SMITH.revision, "record": item_id},
                    })
                    plan.setdefault("startup_probe", trace["probe"])
        finally:
            adapter.close()
        plan["views"][key] = repo.revision
        plan["repositories"].append({"key": key, "revision": repo.revision, "bundle": repo.bundle.name})
        if not any(result["repo"] == key and result["verdict"] == "validated" for result in results):
            print(f"{key}: no candidate validated", flush=True)
    report = {"repositories": decisions, "tasks": results, "dataset": plan["dataset"]}
    (args.output / "validation.json").write_bytes(canonical(report) + b"\n")
    if not plan["templates"]:
        raise SystemExit("No validated task could be compiled")
    included = {template["hotspot"].split(":", 1)[0] for template in plan["templates"]}
    plan["dataset"]["included_repositories"] = sorted(included)
    if set(selected) != included or set(selected) != {repo.name for repo in SMITH_REPOS}:
        plan["workload"] = "swe-smith-validated-sample"
    plan["dataset"]["workload_sha256"] = sha256(canonical(plan))
    (args.output / "plan.json").write_bytes(canonical(plan) + b"\n")
    print(f'{len(plan["templates"])} tasks compiled from {len(results)} validated candidates')


if __name__ == "__main__":
    main()
