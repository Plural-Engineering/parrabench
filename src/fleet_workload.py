"""Validate licence-eligible SWE-smith candidates and compile local replay plans."""

import argparse
import base64
from collections import defaultdict
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from fleet_adapter import Identity, Operation, RepositoryInput
from fleet_conventional import ConventionalAdapter
from fleet_dataset import Cache, SMITH, SMITH_REPOS, git, sha256, smith_candidates
from fleet_runner import canonical, digest, pytest_outcomes
from fleet_score import NS
from fleet_verify import workload_checks


PYTEST_WITNESS = """
import json
import os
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


def checkout(repo, root, cache):
    revision = repo.revisions[0]
    slug = repo.name.replace("/", "__")
    work = cache.directory / "sources" / f"{slug}-{revision}"
    work.mkdir(parents=True, exist_ok=True)
    if not (work / "HEAD").is_file():
        git(work, "init", "--bare", "--quiet")
    ref = "refs/heads/fleet-base"
    if subprocess.run(["git", "-C", str(work), "cat-file", "-e", f"{revision}^{{commit}}"],
                      capture_output=True, timeout=30).returncode:
        git(work, "fetch", "--quiet", "--no-tags", f"https://github.com/{repo.name}.git", f"{revision}:{ref}")
    git(work, "update-ref", ref, revision)
    bundle = root / f"{slug}.bundle"
    git(work, "bundle", "create", str(bundle.resolve()), ref)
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
    for phase, operation, arguments, expected in (
        ("apply_patch", "apply_patch", patch, None),
        ("buggy_tests", "exec", tests, before_expected),
        ("reverse_patch", "apply_patch", {**patch, "reverse": True}, None),
        ("repaired_tests", "exec", tests, after_expected),
    ):
        try:
            result = invoke(adapter, operation, **arguments)
        except RuntimeError as error:
            return {"verdict": f"{phase}_error", "detail_hash": sha256(str(error).encode())}
        if expected is not None:
            if pytest_outcomes(result) != expected or result["exit"] != int(phase == "buggy_tests"):
                return {"verdict": f"{phase}_outcome_mismatch"}
    return {"verdict": "validated", "test_labels_hash": sha256(canonical(labels))}


def repeated_validation(adapter, repo, row):
    attempts = 0
    for repetitions in (1, 1, 1, 2):
        create_validator(adapter, repo)
        try:
            for _ in range(repetitions):
                attempts += 1
                report = validate(adapter, repo, row)
                if report["verdict"] != "validated":
                    return {**report, "attempts": attempts}
        finally:
            adapter.sandbox_destroy("validator")
    return {**report, "attempts": attempts}


def create_validator(adapter, repo):
    reply = adapter.sandbox_create(Identity("validator", "validation", "validation"), {repo.key: repo.revision})
    if reply.status != "ok":
        raise RuntimeError(f"Validator sandbox creation failed: {reply.value}")


def cross_task_validation(adapter, repo, previous, current):
    create_validator(adapter, repo)
    try:
        predecessor = validate(adapter, repo, previous)
        if predecessor["verdict"] != "validated":
            return "predecessor_" + predecessor["verdict"]
        invoke(adapter, "write", repo=repo.key, path=".parrabench/cross-task-canary", data="previous task")
        return validate(adapter, repo, current)["verdict"]
    finally:
        adapter.sandbox_destroy("validator")


def compile_episode(work, repo, row, nonce):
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
    with tempfile.TemporaryDirectory() as directory:
        environment = {**os.environ, "GIT_INDEX_FILE": str(Path(directory) / "index")}
        git(work, "read-tree", revision, env=environment)
        git(work, "apply", "--cached", "-", input=row["patch"].encode(), env=environment)
        for path, content in sorted(paths):
            try:
                patched = git(work, "show", f":{path}", env=environment)
            except subprocess.CalledProcessError:
                continue
            if patched != content:
                break
        else:
            return None
    seed_key = "seed/" + digest([repo.key, path])
    arguments = {"repo": repo.key, "path": path}
    read = {"args": arguments, "expect": {"value": {"bytes": base64.b64encode(content).decode()}}}
    filename = path.rsplit("/", 1)[-1]
    notice = f"Validated repair for {row['instance_id']}"
    finding_key = "${finding_key}"
    patch = {"repo": repo.key, "patch": row["patch"]}
    failures = sorted(set(row["FAIL_TO_PASS"]))
    labels = sorted(set(failures) | set(row["PASS_TO_PASS"]))
    visibility = {"shared_finding": True, "ack": "finding-publish", "bound_ns": 2 * NS}
    return {
        "hotspot": f"{repo.key}:{path}",
        "probe": read,
        "steps": [
            {"id": "read", "operation": "read", **read},
            {"id": "search", "operation": "search",
             "args": {"repo": repo.key, "glob": path, "needle": ""},
             "expect": {"value": [path]}},
            {"id": "bug", "operation": "apply_patch", "args": patch},
            {"id": "read-bug", "operation": "read", "args": arguments,
             "expect": {"value": {"bytes": base64.b64encode(patched).decode()}}},
            {"id": "test-bug", "operation": "exec", "args": tests_step(repo.key, labels),
             "expect": {"exit": 1, "test_outcomes_hash": digest({
                 label: "failed" if label in failures else "passed" for label in labels
             })}},
            {"id": "fix", "operation": "apply_patch", "args": {**patch, "reverse": True}},
            {"id": "test", "operation": "exec", "args": tests_step(repo.key, labels),
             "expect": {"exit": 0, "test_outcomes_hash": digest(dict.fromkeys(labels, "passed"))}},
            {"id": "finding-publish", "operation": "mem_put",
             "args": {"key": finding_key, "scope": "org", "value": "Task ${task}: " + notice},
             "expect": {"publishes_finding": True}},
            {"id": "consume", "operation": "mem_get", "actor": "peer", "after": "finding-publish", "fanout": True,
             "args": {"key": finding_key},
             "expect": {**visibility, "visibility": True}},

            *workload_checks(repo.key, namespace=nonce),
            {"id": "finding-bound", "operation": "mem_get", "actor": "peer", "after": "finding-publish",
             "after_seconds": 2.05, "fanout": True, "args": {"key": finding_key},
             "expect": visibility},
        ],
        "shared_read": {"finding_key": "finding/" + digest([repo.key, path]), "steps": [
            {"id": "shared-file", "operation": "read", **read},
            {"id": "shared-memory", "operation": "mem_get", "args": {"key": seed_key},
             "expect": {"value": {"version": 1, "value": f"Prior task mappings for {filename}"}}},
        ]},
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
    args.output.mkdir(parents=True, exist_ok=False)
    grouped = defaultdict(list)
    columns = ("patch", "FAIL_TO_PASS", "PASS_TO_PASS")
    for row, decision in smith_candidates(cache, decisions, columns):
        key = decision["name"]
        if decision["allowed"] and key in selected:
            grouped[key].append(row)

    plan = {"workload": "swe-smith-validated-sample" if args.limit_per_repo else "swe-smith-verified",
            "dataset": {"source": SMITH.name, "revision": SMITH.revision},
            "views": {}, "repositories": [], "memory_seed": [], "templates": []}
    results = []
    candidate_set = []
    shared_reads = {}
    for key, candidates in sorted(grouped.items()):
        candidates.sort(key=lambda item: item["instance_id"])
        work, repo = checkout(selected[key], args.output, cache)
        adapter = ConventionalAdapter(args.tool_image, args.postgres_image)
        try:
            adapter.org_setup([repo], [], {})
            configuration = adapter.configuration()
            plan.setdefault("environment", {field: configuration[field] for field in
                            ("tool_image_id", "tool_image_digests")})
            predecessor = None
            cross_task_checked = False
            for row in candidates[:args.limit_per_repo]:
                item_id = row["instance_id"]
                nonce = hashlib.sha256(item_id.encode()).hexdigest()[:16]
                candidate = {"task": item_id, "repo": key, "revision": repo.revision,
                             "patch_hash": sha256(row["patch"].encode()),
                             "labels_hash": digest([sorted(row["FAIL_TO_PASS"]), sorted(row["PASS_TO_PASS"])])}
                candidate_set.append(candidate)
                report = {**candidate, **repeated_validation(adapter, repo, row)}
                results.append(report)
                if report["verdict"] != "validated":
                    continue
                trace = compile_episode(work, repo, row, nonce)
                if not trace:
                    report["verdict"] = "no_verifiable_changed_file"
                    continue
                if predecessor is not None and not cross_task_checked:
                    reuse = cross_task_validation(adapter, repo, predecessor, row)
                    report["cross_task"] = {"predecessor": predecessor["instance_id"], "verdict": reuse}
                    if reuse != "validated":
                        report["verdict"] = "cross_task_" + reuse
                        continue
                    cross_task_checked = True
                predecessor = row
                if trace["hotspot"] not in shared_reads:
                    shared_reads[trace["hotspot"]] = trace["shared_read"]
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
    plan["dataset"]["candidate_set_sha256"] = digest({
        "source": SMITH.name, "revision": SMITH.revision, "candidates": candidate_set
    })
    dropped = [row for row in results if row["verdict"] != "validated"]
    plan["dataset"]["candidate_count"] = len(candidate_set)
    plan["dataset"]["dropped_count"] = len(dropped)
    included = {template["hotspot"].split(":", 1)[0] for template in plan["templates"]}
    plan["dataset"]["included_repositories"] = sorted(included)
    if set(selected) != included or set(selected) != {repo.name for repo in SMITH_REPOS}:
        plan["workload"] = "swe-smith-validated-sample"
    plan["shared_reads"] = [shared_reads[key] for key in sorted(shared_reads)]
    plan["dataset"]["workload_sha256"] = sha256(canonical({
        key: value for key, value in plan.items() if key != "environment"
    }))
    report = {"repositories": decisions, "tasks": results, "dataset": plan["dataset"]}
    (args.output / "validation.json").write_bytes(canonical(report) + b"\n")
    if not plan["templates"]:
        raise SystemExit("No validated task could be compiled")
    (args.output / "plan.json").write_bytes(canonical(plan) + b"\n")
    print(f'{len(plan["templates"])} tasks compiled from {len(results)} validated candidates')


if __name__ == "__main__":
    main()
