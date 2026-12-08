"""Audit pinned fleet inputs and enumerate candidates with their licence decisions."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import csv
from dataclasses import dataclass
import hashlib
import json
import os
import io
import re
from pathlib import Path
import subprocess
import tempfile


ALLOWLIST = frozenset({"MIT", "BSD-2-Clause", "BSD-3-Clause", "Apache-2.0", "ISC"})
APPROVED_WORDING = {
    "MIT": "Permission is hereby granted, free of charge, to any person obtaining a copy",
    "BSD-2-Clause": "Redistribution and use in source and binary forms",
    "BSD-3-Clause": "Redistribution and use in source and binary forms",
    "Apache-2.0": "Version 2.0, January 2004",
    "ISC": "Permission to use, copy, modify, and/or distribute this software",
}


@dataclass(frozen=True)
class Source:
    name: str
    revision: str
    licence: str | None

    def url(self, file):
        return f"https://huggingface.co/datasets/{self.name}/resolve/{self.revision}/{file}"


SMITH = Source("SWE-bench/SWE-smith-py", "77cab9055d42ab4a5c25c89a8f937096db13558e", "mit")
MILESTONE = Source("DeepCommit-ai/SWE-Milestone-data", "3500478e740d42583277c2658aa7729eb36e10f4", "mit")
HANDOFF = Source("kc-academy/handoff-debt", "79244eedc9d58349da0fcf1a2e05916e0ac5af00", "other")
REBENCH = Source("nebius/SWE-rebench-openhands-trajectories", "35455389ab51bf5e2306bfd436ef72d0f98bf882", "cc-by-4.0")
VIBEMEM = Source("Tongyi-ConvAI/VibeMemBench", "11164976b4f920cdb0d0cd570ca572e49acea1e8", "apache-2.0")
CONTEXT = Source("Contextbench/ContextBench", "c2855792b006af41c67202d33883fb9d46362853", None)


@dataclass(frozen=True)
class Repository:
    name: str
    revisions: tuple[str, ...]
    file: str
    licence: str
    wording: str = ""
    fallback_revision: str | None = None
    licence_blob: str | None = None

    def evidence(self, cache):
        evidence = []
        for revision in self.revisions:
            url = f"https://raw.githubusercontent.com/{self.name}/{revision}/{self.file}"
            file = cache.get(url, absent_ok=True)
            evidence_revision = revision
            if file is None and self.fallback_revision:
                evidence_revision = self.fallback_revision
                url = f"https://raw.githubusercontent.com/{self.name}/{evidence_revision}/{self.file}"
                file = cache.get(url, absent_ok=True)
            wording = self.wording or APPROVED_WORDING.get(self.licence, "")
            data = file.read_bytes() if file else None
            blob = git_blob(data) if data is not None else None
            found = bool(data and wording and compact(wording) in compact(data.decode()))
            if self.licence_blob and blob != self.licence_blob:
                found = False
            evidence.append({
                "revision": evidence_revision, "workload_revision": revision, "file": self.file, "url": url,
                "git_blob": blob, "fallback_revision": self.fallback_revision,
                "wording": wording if found else "No matching licence wording at this path.",
                "sha256": sha256(file.read_bytes()) if file else None,
                "confirmed": bool(found),
            })
        return {
            "name": self.name, "licence": self.licence,
            "allowed": licence_allowed(self.licence) and all(item["confirmed"] for item in evidence),
            "evidence": evidence,
        }


SMITH_REPOS = (
    Repository("pallets/click", ("fde47b4b4f978f179b9dff34583cb2b99021f482",), "LICENSE.txt", "BSD-3-Clause"),
    Repository("pallets/jinja", ("ada0a9a6fc265128b46949b5144d2eaa55e6df2c",), "LICENSE.txt", "BSD-3-Clause"),
    Repository("pydantic/pydantic", ("acb0f10fda1c78441e052c57b4288bc91431f852",), "LICENSE", "MIT"),
    Repository("encode/starlette", ("db5063c26030e019f7ee62aef9a1b564eca9f1d6",), "LICENSE.md", "BSD-3-Clause"),
    Repository("tobymao/sqlglot", ("036601ba9cbe4d175d6a9d38bc27587eab858968",), "LICENSE", "MIT",
               fallback_revision="3b0ea4d919c912adc6df0151136bd60c82a689f2",
               licence_blob="1218e4a600a698d61b1bdc4f697a357f0c7535e3"),
)

MILESTONE_REPOS = {
    "BurntSushi_ripgrep_14.1.1_15.0.0": ("BurntSushi/ripgrep", "COPYING", "MIT",
                                        "This project is dual-licensed under the Unlicense and MIT licenses."),
    "apache_dubbo_dubbo-3.3.3_dubbo-3.3.6": ("apache/dubbo", "LICENSE", "Apache-2.0", ""),
    "element-hq_element-web_v1.11.95_v1.11.97": ("element-hq/element-web", "LICENSE-AGPL-3.0", "AGPL-3.0-only",
                                                "GNU AFFERO GENERAL PUBLIC LICENSE"),
    "navidrome_navidrome_v0.57.0_v0.58.0": ("navidrome/navidrome", "LICENSE", "GPL-3.0-only", "GNU GENERAL PUBLIC LICENSE"),
    "nushell_nushell_0.106.0_0.108.0": ("nushell/nushell", "LICENSE", "MIT", ""),
    "scikit-learn_scikit-learn_1.5.2_1.6.0": ("scikit-learn/scikit-learn", "COPYING", "BSD-3-Clause", ""),
    "zeromicro_go-zero_v1.6.0_v1.9.3": ("zeromicro/go-zero", "LICENSE", "MIT", ""),
}

# Handoff Debt THIRD_PARTY_NOTICES.md, "Repository material".
HANDOFF_LICENCES = {
    "astropy__astropy": ("BSD-3-Clause", "BSD 3-clause"),
    "django__django": ("BSD-3-Clause", "BSD 3-clause"),
    "matplotlib__matplotlib": ("Matplotlib", "Matplotlib license"),
    "mwaskom__seaborn": ("BSD-3-Clause", "BSD 3-clause"),
    "psf__requests": ("Apache-2.0", "Apache 2.0"),
    "pydata__xarray": ("Apache-2.0", "Apache 2.0"),
    "pylint-dev__pylint": ("GPL-2.0-or-later", "GPL 2.0 or later"),
    "pytest-dev__pytest": ("MIT", "MIT"),
    "scikit-learn__scikit-learn": ("BSD-3-Clause", "BSD 3-clause"),
    "sphinx-doc__sphinx": ("BSD-2-Clause", "BSD 2-clause"),
    "sympy__sympy": ("BSD-3-Clause", "BSD 3-clause"),
}
HANDOFF_STRUCTURE = {
    "runs": ("run_id", "instance_id", "subset", "role", "predecessor", "successor", "initial_run_id",
             "checkpoint_id", "checkpoint_kind", "handoff_view", "attempt", "validation_passed",
             "agent_events", "prompt_tokens", "completion_tokens", "agent_seconds",
             "validation_seconds", "total_seconds"),
    "handoffs": ("run_id", "instance_id", "checkpoint_id", "handoff_view"),
    "checkpoints": ("initial_run_id", "instance_id", "predecessor", "checkpoint_id", "checkpoint_kind", "step"),
}


def licence_allowed(licence):
    return licence in ALLOWLIST


def git_blob(data):
    return hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def compact(text):
    return " ".join(text.split())


class Cache:
    def __init__(self, directory):
        self.directory = directory
        directory.mkdir(parents=True, exist_ok=True)

    def get(self, url, *, absent_ok=False):
        target = self.directory / sha256(url.encode())
        if target.exists():
            return target
        with tempfile.NamedTemporaryFile(dir=self.directory) as download:
            result = subprocess.run(
                ["curl", "--silent", "--show-error", "--location", "--retry", "2",
                 "--max-time", "180", "--output", download.name, "--write-out", "%{http_code}", url],
                capture_output=True, text=True, check=True,
            )
            if result.stdout == "404" and absent_ok:
                return None
            if result.stdout != "200":
                raise ValueError(f"HTTP {result.stdout} from {url}")
            try:
                os.link(download.name, target)
            except FileExistsError:
                pass
        return target

def git(work, *args, input=None, env=None):
    return subprocess.check_output(["git", "-C", str(work), *args], input=input, env=env, timeout=180)


def milestone_checkout(cache):
    path = cache.directory / "milestone" / "SWE-Milestone-data"
    if not (path / ".git").is_dir():
        path.mkdir(parents=True, exist_ok=True)
        git(path, "init", "--quiet")
        git(path, "fetch", "--quiet", "--depth", "1",
            f"https://huggingface.co/datasets/{MILESTONE.name}", MILESTONE.revision)
    git(path, "cat-file", "-e", f"{MILESTONE.revision}^{{commit}}")
    return path


def milestone_inputs(dataset, directory):
    revision = MILESTONE.revision
    paths = git(dataset, "ls-tree", "-r", "--name-only", revision, directory).decode().splitlines()
    wanted = [path for path in paths if path.endswith(("/metadata.json", "/milestones.csv", "/Dockerfile"))]
    refs, snapshots = set(), set()
    inputs = []
    root_meta = f"{directory}/metadata.json"
    root_csv = f"{directory}/milestones.csv"
    base_file = f"{directory}/dockerfiles/base/Dockerfile"
    for path in wanted:
        data = git(dataset, "show", f"{revision}:{path}")
        text = data.decode()
        candidates = []
        if path == root_meta:
            meta = json.loads(text)
            for node in [meta, *meta.get("milestones", [])]:
                candidates.append(node.get("base_commit", ""))
                for boundary in ("start", "end"):
                    original = node.get(f"commit_sha_{boundary}_original")
                    if original:
                        snapshots.add(original)
                    pin = node.get(f"commit_sha_{boundary}")
                    if pin and node.get(f"tag_name_{boundary}", "").startswith("milestone-"):
                        snapshots.add(pin)
                    else:
                        candidates.append(pin)
                commits = node.get("commits", "")
                candidates.extend(commits if isinstance(commits, list) else re.findall(r"[0-9a-f]{7,40}", commits))
        elif path == root_csv:
            for row in csv.DictReader(io.StringIO(text)):
                candidates.extend(re.findall(r"[0-9a-f]{7,40}", row["commits"]))
        elif "/dockerfiles/" in path:
            candidates = re.findall(r"(?:git checkout(?: --[a-z-]+)* (?:-- )?|target commit )([0-9a-f]{7,40})\b", text)
        if path in {root_meta, root_csv, base_file} or candidates:
            inputs.append({"file": path, "sha256": sha256(data)})
        valid = {pin for pin in candidates if isinstance(pin, str) and re.fullmatch(r"[0-9a-f]{7,40}", pin)}
        if path == base_file and not valid:
            raise ValueError(f"No upstream checkout pin found in {path}")
        refs.update(valid)
    if not refs or not {root_meta, root_csv, base_file}.issubset({item["file"] for item in inputs}):
        raise ValueError(f"Incomplete milestone inputs for {directory}")
    return sorted(refs), inputs, sorted(snapshots - refs)


def git_objects(repo, expressions):
    output = subprocess.check_output(
        ["git", "-C", str(repo), "cat-file", "--batch-check=%(objectname) %(objecttype)"],
        input=("\n".join(expressions) + "\n").encode(),
        env={**os.environ, "GIT_NO_LAZY_FETCH": "1"}, timeout=80,
    ).decode().splitlines()
    return [line.split() for line in output]


def milestone_evidence(cache, dataset, directory, details):
    name, file, licence, wording = details
    wording = wording or APPROVED_WORDING[licence]
    pins, inputs, snapshots = milestone_inputs(dataset, directory)
    bare = cache.directory / "milestone" / (name.rsplit("/", 1)[1] + ".git")
    if not bare.is_dir():
        git(bare.parent, "clone", "--quiet", "--bare", "--filter=blob:none", f"https://github.com/{name}.git", str(bare.resolve()))
    expressions = [f"{pin}^{{commit}}" for pin in pins]
    objects = git_objects(bare, expressions)
    for pin, obj in zip(pins, objects, strict=True):
        if obj[-1] != "commit" and len(pin) == 40:
            subprocess.run(["git", "-C", str(bare), "fetch", "--quiet", "--no-tags", "origin", pin],
                           capture_output=True, timeout=180)
    objects = git_objects(bare, expressions)
    unknown = [pin for pin, obj in zip(pins, objects, strict=True) if obj[-1] != "commit"]
    revisions = sorted({obj[0] for obj in objects if obj[-1] == "commit"})
    evidence = {}
    for rev in revisions:
        blob = git(bare, "ls-tree", rev, "--", file).decode().split()
        if len(blob) < 3 or blob[1] != "blob":
            unknown.append(rev)
            continue
        oid = blob[2]
        if oid not in evidence:
            data = git(bare, "cat-file", "blob", oid)
            confirmed = compact(wording) in compact(data.decode())
            evidence[oid] = {
                "revision": rev, "file": file, "url": f"https://raw.githubusercontent.com/{name}/{rev}/{file}",
                "wording": wording if confirmed else "Expected licence wording absent.",
                "git_blob": oid, "sha256": sha256(data), "confirmed": confirmed, "revisions": [],
            }
        evidence[oid]["revisions"].append(rev)
    return {
        "name": name, "directory": directory, "licence": licence, "inputs": inputs, "unresolved": sorted(unknown),
        "allowed": licence_allowed(licence) and not unknown and bool(evidence)
                   and all(item["confirmed"] for item in evidence.values()),
        "evidence": list(evidence.values()), "revisions": len(revisions), "dataset_snapshots": snapshots,
    }


def card_evidence(source, cache):
    url = source.url("README.md")
    file = cache.get(url)
    card = file.read_text()
    lines = card.split("---", 2)[1].splitlines() if card.startswith("---") else []
    licence_lines = [line for line in lines if line.startswith("license:")]
    expected = [f"license: {source.licence}"] if source.licence else []
    if licence_lines != expected:
        raise ValueError(f"Unexpected licence declaration at {url}: {licence_lines}")
    return {"revision": source.revision, "url": url, "file": "README.md",
            "wording": " ".join(licence_lines) or "No licence field in dataset card front matter.",
            "sha256": sha256(file.read_bytes())}


def documented_wording(cache, source, filename, wording):
    url = source.url(filename)
    data = cache.get(url).read_bytes()
    if compact(wording) not in compact(data.decode()):
        raise ValueError(f"Expected licence wording missing from {url}")
    return {"revision": source.revision, "url": url, "file": filename,
            "wording": wording, "sha256": sha256(data)}


def smith_shards(cache):
    urls = [SMITH.url(f"data/train-{index:05d}-of-00011.parquet") for index in range(11)]
    with ThreadPoolExecutor(max_workers=8) as executor:
        return list(executor.map(cache.get, urls))


def smith_candidates(cache, decisions, columns=()):
    from pyarrow.parquet import ParquetFile

    by_slug = {}
    for repo, decision in zip(SMITH_REPOS, decisions, strict=True):
        slug = repo.name.replace("/", "__")
        by_slug[f"swesmith/{slug}.{repo.revisions[0][:8]}"] = decision
    for shard in smith_shards(cache):
        for batch in ParquetFile(shard).iter_batches(columns=["repo", "instance_id", *columns]):
            for row in batch.to_pylist():
                decision = by_slug.get(row["repo"])
                if decision is not None:
                    yield row, decision


def handoff_records(cache):
    from pyarrow.parquet import ParquetFile

    def read_shard(entry):
        file = cache.get(HANDOFF.url(entry["file"]))
        if sha256(file.read_bytes()) != entry["sha256"]:
            raise ValueError(f"Handoff Debt checksum mismatch for {entry['file']}")
        kind = entry["file"].split("/")[1]
        id_fields = ["initial_run_id", "checkpoint_id"] if kind == "checkpoints" else ["run_id"]
        rows = ParquetFile(file).read().to_pylist()
        output = []
        for row in rows:
            instance = row["instance_id"]
            repository = instance.rsplit("-", 1)[0]
            upstream, _ = HANDOFF_LICENCES.get(repository, (None, None))
            structure = {field: row[field] for field in HANDOFF_STRUCTURE[kind]}
            output.append({
                "table": kind, "id": [row[field] for field in id_fields],
                "instance_id": instance, "sha256": sha256(canonical_json(row)),
                "upstream_licence": upstream,
                "payload": "out-mixed-content" if licence_allowed(upstream) else "out-upstream-licence",
                "structure_licence": "MIT",
                "structure_sha256": sha256(canonical_json(structure)),
            })
        return output

    manifest = cache.get(HANDOFF.url("checksums.jsonl")).read_text()
    relevant = ("data/runs/", "data/handoffs/", "data/checkpoints/")
    entries = [entry for line in manifest.splitlines() if (entry := json.loads(line))["file"].startswith(relevant)]
    with ThreadPoolExecutor(max_workers=8) as executor:
        return [row for rows in executor.map(read_shard, entries) for row in rows]


def licence_audit(cache):
    sources = [
        (SMITH, "In", "MVP rows from approved pinned upstream repositories."),
        (MILESTONE, "Partly in", "Only directories and images for allowlisted repositories with verified licence files at the dataset revisions."),
        (HANDOFF, "Partly in", "Original MIT structure for local derivation. Raw mixed-source payloads are withheld."),
        (REBENCH, "Partly in", "CC BY 4.0 on the card. Upstream repository filtering is pending. Retain attribution and indicate changes."),
        (VIBEMEM, "Partly in", "Apache-2.0 on the card. Upstream repository filtering is pending. Retain applicable notices."),
        (CONTEXT, "Out", "No stated licence at the pinned revision."),
    ]
    dataset = milestone_checkout(cache)
    with ThreadPoolExecutor(max_workers=8) as executor:
        cards = list(executor.map(lambda entry: card_evidence(entry[0], cache), sources))
        smith = list(executor.map(lambda repo: repo.evidence(cache), SMITH_REPOS))
        milestone = list(executor.map(
            lambda pair: milestone_evidence(cache, dataset, *pair), MILESTONE_REPOS.items()
        ))
    handoff_docs = [
        documented_wording(cache, HANDOFF, "LICENSE", "It is not licensed in its entirety under MIT."),
        documented_wording(cache, HANDOFF, "LICENSE", "Generated text is not guaranteed to be original or free of third-party rights."),
        documented_wording(cache, HANDOFF, "THIRD_PARTY_NOTICES.md",
                            "These documents include notices for bundled components, whether or not that component appears in a particular record."),
    ]
    for repo, (_, wording) in HANDOFF_LICENCES.items():
        handoff_docs.append(documented_wording(cache, HANDOFF, "THIRD_PARTY_NOTICES.md",
                                               f"{repo.replace('__', '/')} | {wording}"))
    rows = handoff_records(cache)
    smith_counts = Counter((decision["name"], decision["allowed"]) for _, decision in smith_candidates(cache, smith))
    handoff_counts = Counter((row["table"], row["payload"], row["upstream_licence"] or "unresolved") for row in rows)
    return {
        "sources": [{"name": source.name, "verdict": verdict, "scope": scope, "card": card}
                    for (source, verdict, scope), card in zip(sources, cards, strict=True)],
        "smith": [{"candidate_tasks": smith_counts[(repo["name"], repo["allowed"])], **repo} for repo in smith],
        "milestone": milestone,
        "handoff_docs": handoff_docs,
        "handoff_counts": [{"table": table, "payload": payload, "upstream_licence": licence, "count": count}
                           for (table, payload, licence), count in sorted(handoff_counts.items())],
        "handoff_structure_columns": HANDOFF_STRUCTURE,
        "handoff_inventory_hash": sha256(cache.get(HANDOFF.url("source_licenses.json")).read_bytes()),
        "handoff_record_hash": sha256(canonical_json(rows)),
    }, rows


def markdown(report):
    def citation(item):
        return f'[{item["file"]}@{item["revision"]}]({item["url"]})'

    lines = [
        "# Parrabench fleet source provenance", "",
        "Generated by `src/fleet_dataset.py` from immutable upstream revisions. The report covers source",
        "eligibility. Task execution and replay fidelity are measured separately.", "",
        f"Audit SHA-256 `{sha256(canonical_json(report))}`.", "",
        "| Source | Verdict | Use and evidence |", "|---|---|---|",
    ]
    for source in report["sources"]:
        card = source["card"]
        lines.append(f'| {source["name"]} | {source["verdict"]} | {source["scope"]} {citation(card)} reads “{card["wording"]}” |')
    for key, label in (("smith", "SWE-smith MVP"), ("milestone", "SWE-Milestone upstream")):
        repos = report[key]
        lines.extend(["", f"## {label}", "", f'{sum(repo["allowed"] for repo in repos)} included. '
                      f'{sum(not repo["allowed"] for repo in repos)} excluded.', ""])
        for repo in repos:
            verdict = "In" if repo["allowed"] else "Out"
            count = f' · {repo["candidate_tasks"]:,} candidate tasks' if key == "smith" else ""
            lines.append(f'- **{repo["name"]}** · {verdict} · {repo["licence"]}{count}.')
            if key == "milestone":
                lines.append(f'  - {repo["revisions"]} upstream revisions from dataset directory `{repo["directory"]}`.')
                for name in ("/metadata.json", "/milestones.csv", "/dockerfiles/base/Dockerfile"):
                    file = repo["directory"] + name
                    lines.append(f'    - [{file}@{MILESTONE.revision}]({MILESTONE.url(file)})')
                if repo["unresolved"]:
                    lines.append(f'    - Unresolved commits or licence files for {len(repo["unresolved"])} pins.')
            for item in repo["evidence"]:
                lines.append(f'  - “{item["wording"]}” {citation(item)}')
                if item.get("fallback_revision"):
                    lines.append(f'    - Licence blob `{item["git_blob"]}`. Verified fallback commit `{item["fallback_revision"]}` for the licence file.')
    lines.extend(["", "SWE-Milestone exclusions cover the entire directory and its Docker images.",
                  "The images contain upstream checkouts. Dataset-generated milestone snapshots are separately",
                  "recorded and require their own evidence before any image is reused. Full per-revision",
                  "licence blob evidence is in `provenance.json`.",
                  "", "## Handoff Debt record decisions", ""])
    for item in report["handoff_docs"]:
        lines.append(f'- “{item["wording"]}” {citation(item)}')
    lines.extend([
        "", f'[`source_licenses.json`]({HANDOFF.url("source_licenses.json")}) SHA-256 `{report["handoff_inventory_hash"]}`.',
        "The publisher describes this index as a workspace inventory. The build uses the notices table",
        "for upstream allowlist decisions. For allowlisted repositories, the release still cannot guarantee",
        "that rendered prompts, generated material and copied snippets are separately cleared. Those payloads",
        "remain excluded. Original MIT structure is selected by explicit column allowlists and hashed",
        "for all rows. The record decisions carry IDs, hashes and licence metadata only.", "",
        "| Table | Payload | Upstream licence | Records |", "|---|---|---|---:|",
    ])
    for row in report["handoff_counts"]:
        lines.append(f'| {row["table"]} | {row["payload"]} | {row["upstream_licence"]} | {row["count"]:,} |')
    lines.extend(["", f'Record-decision SHA-256 `{report["handoff_record_hash"]}`.', ""])
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, required=True, help="Local cache for upstream inputs")
    parser.add_argument("--output", type=Path, required=True, help="Local output directory")
    args = parser.parse_args()
    report, records = licence_audit(Cache(args.cache))
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / "FLEET_PROVENANCE.md").write_text(markdown(report))
    (args.output / "provenance.json").write_bytes(canonical_json(report) + b"\n")
    with (args.output / "handoff-record-decisions.jsonl").open("wb") as output:
        for row in records:
            output.write(canonical_json(row) + b"\n")


if __name__ == "__main__":
    main()
