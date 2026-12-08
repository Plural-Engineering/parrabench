"""Audit pinned fleet inputs and enumerate candidates with their licence decisions."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from pyarrow.parquet import ParquetFile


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
    fallback_tag: str | None = None

    def evidence(self, cache):
        evidence = []
        for revision in self.revisions:
            url = f"https://raw.githubusercontent.com/{self.name}/{revision}/{self.file}"
            file = cache.get(url, absent_ok=True)
            if file is None and self.fallback_tag:
                file = cache.git_file(self.name, self.fallback_tag, revision, self.file, url)
                url = f"https://github.com/{self.name}/blob/{revision}/{self.file}"
            wording = self.wording or APPROVED_WORDING.get(self.licence, "")
            found = file is not None and wording and compact(wording) in compact(file.read_text())
            evidence.append({
                "revision": revision, "file": self.file, "url": url,
                "wording": wording if found else "No matching licence wording at this path.",
                "sha256": sha256(file.read_bytes()) if file else None,
                "confirmed": bool(found),
            })
        return {
            "name": self.name, "licence": self.licence,
            "allowed": self.licence in ALLOWLIST and all(item["confirmed"] for item in evidence),
            "evidence": evidence,
        }


SMITH_REPOS = (
    Repository("pallets/click", ("fde47b4b4f978f179b9dff34583cb2b99021f482",), "LICENSE.txt", "BSD-3-Clause"),
    Repository("pallets/jinja", ("ada0a9a6fc265128b46949b5144d2eaa55e6df2c",), "LICENSE.txt", "BSD-3-Clause"),
    Repository("pydantic/pydantic", ("acb0f10fda1c78441e052c57b4288bc91431f852",), "LICENSE", "MIT"),
    Repository("encode/starlette", ("db5063c26030e019f7ee62aef9a1b564eca9f1d6",), "LICENSE.md", "BSD-3-Clause"),
    Repository("tobymao/sqlglot", ("036601ba9cbe4d175d6a9d38bc27587eab858968",), "LICENSE", "MIT"),
)

MILESTONE_REPOS = (
    Repository("BurntSushi/ripgrep", ("4649aa9700619f94cf9c66876e9549d83420e16c", "3a612f88b805e14aef45bfa43e25a54abc6297fc"), "COPYING", "MIT", "This project is dual-licensed under the Unlicense and MIT licenses."),
    Repository("apache/dubbo", ("c3b51be2080d8693bce1ac8a244ee8f9c5feaae9", "f1585880bee4ca7776f44380c47c994217721ffe"), "LICENSE", "Apache-2.0"),
    Repository("element-hq/element-web", ("324dd5a858a80af89a84a74b2fe4ed1d4dd5c132", "1fdd313ae9157d9f8272648eda435cb4196f82bb"), "LICENSE-AGPL-3.0", "AGPL-3.0-only", "GNU AFFERO GENERAL PUBLIC LICENSE", "v1.11.95"),
    Repository("navidrome/navidrome", ("4909232e8fc58411c0ce306eb78bb25b61bf1d29", "9dbe0c183efce2eb040bade7c02a1bb7117972e2"), "LICENSE", "GPL-3.0-only", "GNU GENERAL PUBLIC LICENSE"),
    Repository("nushell/nushell", ("1b01625e1e9af2a1e3e51b3c26565644975c8228", "da141be11b3acaa55b39321e5f9651d02aa2ed6f"), "LICENSE", "MIT"),
    Repository("scikit-learn/scikit-learn", ("156ef141f3b270edb06c8ae9af37c55253c0aabe", "1fecc100315d2849df114b101d4ea6d5c0977eb5"), "COPYING", "BSD-3-Clause"),
    Repository("zeromicro/go-zero", ("07e3e14c0e2e9c5c5decff8a235404e1cb9b4cef", "75941aedd47a439c91572b4bf3dfec6b4beca028"), "LICENSE", "MIT"),
)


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

    def git_file(self, repo, tag, revision, file, url):
        """Fall back when GitHub serves a tag through Git but raw returns 404."""
        target = self.directory / sha256((url + "#git").encode())
        if not target.exists():
            with tempfile.TemporaryDirectory(dir=self.directory) as work:
                subprocess.run(
                    ["git", "-c", "advice.detachedHead=false", "clone", "--quiet",
                     "--no-checkout", "--depth", "1", "--branch", tag,
                     f"https://github.com/{repo}.git", work], check=True,
                )
                got = subprocess.check_output(["git", "-C", work, "rev-parse", "HEAD"], text=True).strip()
                if got != revision:
                    raise ValueError(f"{repo}:{tag} moved from {revision} to {got}")
                data = subprocess.check_output(["git", "-C", work, "show", f"{revision}:{file}"])
                target.write_bytes(data)
        return target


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
    notices = defaultdict(list)
    inventory = cache.get(HANDOFF.url("source_licenses.json")).read_bytes()
    for notice in json.loads(inventory):
        instance, _, _ = notice["source_file"].partition("/")
        notices[instance].append({"file": notice["file"], "sha256": notice["sha256"]})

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
            # The index lists nearby licence documents. It does not grant rights
            # in a rendered prompt or checkpoint with more than one contributor.
            output.append({
                "table": kind, "id": [row[field] for field in id_fields],
                "instance_id": instance, "sha256": sha256(canonical_json(row)),
                "notices": sorted(notices[instance], key=lambda entry: entry["file"]),
                "payload": "out-gpl" if repository == "pylint-dev__pylint" else "out-unresolved",
                "original_structure": "out-gpl" if repository == "pylint-dev__pylint" else "in-mit",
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
        (MILESTONE, "Partly in", "Allowlisted upstream repositories only. Checked range endpoints. Intermediate revisions require the same check before use."),
        (HANDOFF, "Partly in", "Original MIT structure for local derivation. Raw mixed-source payloads are withheld."),
        (REBENCH, "In", "Retain CC BY 4.0 attribution and indicate changes. Check underlying copied code separately."),
        (VIBEMEM, "In", "Retain Apache-2.0 notices. Check underlying copied code separately."),
        (CONTEXT, "Out", "No stated licence at the pinned revision."),
    ]
    with ThreadPoolExecutor() as executor:
        cards = list(executor.map(lambda entry: card_evidence(entry[0], cache), sources))
        smith = list(executor.map(lambda repo: repo.evidence(cache), SMITH_REPOS))
        milestone = list(executor.map(lambda repo: repo.evidence(cache), MILESTONE_REPOS))
    handoff_docs = [
        documented_wording(cache, HANDOFF, "LICENSE", "It is not licensed in its entirety under MIT."),
        documented_wording(cache, HANDOFF, "THIRD_PARTY_NOTICES.md", "pylint-dev/pylint | GPL 2.0 or later"),
        documented_wording(cache, HANDOFF, "THIRD_PARTY_NOTICES.md",
                            "These documents include notices for bundled components, whether or not that component appears in a particular record."),
    ]
    rows = handoff_records(cache)
    smith_counts = Counter((decision["name"], decision["allowed"]) for _, decision in smith_candidates(cache, smith))
    handoff_counts = Counter((row["table"], row["payload"], row["original_structure"]) for row in rows)
    return {
        "sources": [{"name": source.name, "verdict": verdict, "scope": scope, "card": card}
                    for (source, verdict, scope), card in zip(sources, cards, strict=True)],
        "smith": [{"candidate_tasks": smith_counts[(repo["name"], repo["allowed"])], **repo} for repo in smith],
        "milestone": milestone,
        "handoff_docs": handoff_docs,
        "handoff_counts": [{"table": table, "payload": payload, "structure": structure, "count": count}
                           for (table, payload, structure), count in sorted(handoff_counts.items())],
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
            for item in repo["evidence"]:
                lines.append(f'  - “{item["wording"]}” {citation(item)}')
    lines.extend(["", "## Handoff Debt record decisions", ""])
    for item in report["handoff_docs"]:
        lines.append(f'- “{item["wording"]}” {citation(item)}')
    lines.extend([
        "", f'[`source_licenses.json`]({HANDOFF.url("source_licenses.json")}) SHA-256 `{report["handoff_inventory_hash"]}`.',
        "The script joins its workspace notice paths on the recorded instance ID and hashes each full record",
        "locally. Notice links identify possible upstream terms. They grant no clearance for copied content.",
        "The record decisions carry IDs, hashes and licence metadata only.", "",
        "| Table | Payload | Original structure | Records |", "|---|---|---|---:|",
    ])
    for row in report["handoff_counts"]:
        lines.append(f'| {row["table"]} | {row["payload"]} | {row["structure"]} | {row["count"]:,} |')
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
