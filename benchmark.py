#!/usr/bin/env python3
"""Record or replay stock coding CLIs against one Git integration branch."""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
import zlib

from tasks import BASE, REPAIR_TESTS, SOURCE, WAVES, checkout, prepare
from telemetry import Telemetry, host_profile

HERE = Path(__file__).resolve().parent
VERSIONS = {"claude": "2.1.332", "codex": "0.153.4"}
MODELS = {"claude": "haiku", "codex": "gpt-5.6-luna"}
ORIGINS = {"claude": "api.anthropic.com", "codex": "chatgpt.com"}
HARD_COUNTS = ("missing", "extra", "rejected", "delivery_errors")
BENCHMARK_VERSION = 2
WORKER_TIMEOUT = 420
BASH_TIMEOUT_MS = 120_000
WORKER_ENV = ("PATH", "HOME", "USER", "LOGNAME", "SHELL", "TMPDIR", "LANG", "LC_ALL", "TERM", "XDG_RUNTIME_DIR")
TEST_SUMMARY = re.compile(r"\b(\d+) (passed|failed|skipped|deselected|xfailed|xpassed|errors?)\b")
CODEX_SECRET_KEYS = {"access_token", "refresh_token", "id_token", "OPENAI_API_KEY"}


def git(cwd, *arguments, check=True):
    return subprocess.run(
        ["git", *arguments], cwd=cwd, check=check, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )


def write_json(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


def read_events(path):
    result = []
    for line in path.read_text(errors="replace").splitlines():
        try:
            result.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return result


def codex_secrets(value):
    if not isinstance(value, dict):
        return
    for key, field in value.items():
        if key in CODEX_SECRET_KEYS and isinstance(field, str) and field:
            yield field.encode()
        elif isinstance(field, dict):
            yield from codex_secrets(field)


def scan_recording(bundle, summary, secrets):
    def check(data):
        if any(secret in data for secret in secrets):
            raise ValueError("Recording contains credential bytes")

    check(json.dumps(summary, ensure_ascii=False).encode())
    archive_path = bundle / "base.tar"
    if archive_path.is_symlink() or not archive_path.is_file():
        raise ValueError("Unexpected file type in recording bundle")
    with tarfile.open(archive_path) as archive:
        for member in archive:
            check(member.name.encode())
            check(member.linkname.encode())
            if member.isfile():
                with archive.extractfile(member) as source:
                    check(source.read())
    for path in bundle.rglob("*"):
        check(str(path.relative_to(bundle)).encode())
        if path.is_dir() and not path.is_symlink():
            continue
        if path.is_symlink() or not path.is_file():
            raise ValueError("Unexpected file type in recording bundle")
        if path == bundle / "base.tar":
            continue
        data = path.read_bytes()
        check(data)
        if path.name.endswith((".request.body", ".response.body")) and data:
            prefix, kind, _ = path.name.rsplit(".", 2)
            metadata = json.loads(path.with_name(prefix + ".metadata.json").read_text())
            field = "request_encoding" if kind == "request" else "content_encoding"
            encoding = metadata.get(field) or "identity"
            if encoding == "gzip":
                check(gzip.decompress(data))
            elif encoding == "deflate":
                try:
                    decoded = zlib.decompress(data)
                except zlib.error:
                    decoded = zlib.decompress(data, -zlib.MAX_WBITS)
                check(decoded)
            elif encoding in ("br", "zstd"):
                codec = "brotliDecompressSync" if encoding == "br" else "zstdDecompressSync"
                decoded = subprocess.run(
                    ["node", "-e", f"process.stdout.write(require('node:zlib').{codec}"
                     "(require('node:fs').readFileSync(0)))"],
                    input=data, capture_output=True, check=True,
                ).stdout
                check(decoded)
            elif encoding != "identity":
                raise ValueError("Unsupported content encoding in recording bundle")


def stop(process):
    if process.poll() is None:
        os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()


def environment(cwd):
    env = os.environ.copy()
    env.update(
        PYTHONHASHSEED="0", PYTHONPATH=str(cwd / "src"),
        PYTHONDONTWRITEBYTECODE="1", PYTEST_DISABLE_PLUGIN_AUTOLOAD="1",
        GIT_AUTHOR_DATE="2020-01-01T00:00:00Z",
        GIT_COMMITTER_DATE="2020-01-01T00:00:00Z",
        GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
    )
    return env


def launch_cli(cli, mode, binary, url, prompt, cwd, output, errors, claude_max_turns,
               isolated_recording, benchmark_version=1):
    env = {
        key: value for key, value in environment(cwd).items()
        if key in WORKER_ENV or key.startswith(("GIT_CONFIG_", "PYTHON", "PYTEST"))
    }
    if cli == "claude":
        env.update(
            ANTHROPIC_BASE_URL=url,
            CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC="1",
            CLAUDE_CODE_DISABLE_OFFICIAL_MARKETPLACE_AUTOINSTALL="1",
        )
        if isolated_recording:
            env["CLAUDE_CODE_OAUTH_TOKEN"] = "sk-ant-oat01-benchmark-placeholder-no-secret"
        else:
            env["ANTHROPIC_AUTH_TOKEN"] = "local-replay-no-secret"
        command = [
            binary, "--safe-mode", "--setting-sources", "", "-p",
            "--no-session-persistence", "--model", MODELS[cli], "--max-turns", str(claude_max_turns),
            "--permission-prompts", "none", "--permission-mode", "acceptEdits",
            "--tools", "Read,Edit,Write,Glob,Grep,Bash",
            "--allowedTools", "Read,Edit,Write,Glob,Grep,Bash(PYTHONPATH=src python3 -m pytest *)",
            "--output-format", "json", prompt,
        ]
    else:
        custom = {
            "model_provider": '"benchmark"',
            "model_providers.benchmark.name": '"OpenAI"',
            "model_providers.benchmark.base_url": json.dumps(url + "/backend-api/codex"),
            "model_providers.benchmark.requires_openai_auth": "false",
            "model_providers.benchmark.wire_api": '"responses"',
            "model_providers.benchmark.request_max_retries": "0",
            "model_providers.benchmark.stream_max_retries": "0",
            "project_doc_max_bytes": "0",
            "web_search": '"disabled"',
        }
        if isolated_recording:
            custom["model_providers.benchmark.env_key"] = '"BENCHMARK_DUMMY_TOKEN"'
            env["BENCHMARK_DUMMY_TOKEN"] = "benchmark-placeholder-no-secret"
        if not Path("/.dockerenv").exists():
            raise ValueError("Use the containerized benchmark for Codex")
        command = [binary, "-a", "never", "exec", "--ephemeral", "--ignore-user-config",
                   "--ignore-rules", "-s", "danger-full-access", "-m", MODELS[cli], "--json"]
        for feature in ("apps", "plugins", "memories", "remote_plugin"):
            command.extend(["--disable", feature])
        for name, value in custom.items():
            command.extend(["-c", f"{name}={value}"])
        command.append(prompt)
    lifecycle = None
    if cli == "claude" and benchmark_version >= 2:
        lifecycle = output.with_suffix(".lifecycle.jsonl").resolve()
        lifecycle.touch(mode=0o600, exist_ok=False)
        env.update(
            BENCHMARK_WORKER_LIFECYCLE=str(lifecycle),
            BASH_DEFAULT_TIMEOUT_MS=str(BASH_TIMEOUT_MS),
            BASH_MAX_TIMEOUT_MS=str(BASH_TIMEOUT_MS),
            CLAUDE_CODE_DISABLE_BACKGROUND_TASKS="1",
        )
    with output.open("xb") as stdout, errors.open("xb") as stderr:
        deadline = time.monotonic() + WORKER_TIMEOUT
        if lifecycle:
            env["BENCHMARK_WORKER_DEADLINE"] = str(deadline)
        process = subprocess.Popen(
            command, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
            stdout=stdout, stderr=stderr, start_new_session=True,
        )
        try:
            status = process.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            stop(process)
            status = 124
        if lifecycle:
            with lifecycle.open("a") as log:
                log.write(json.dumps({"event": "cli_exit", "monotonic": time.monotonic(),
                                      "status": status}) + "\n")
        return status


class Benchmark:
    def __init__(self, args):
        self.args = args
        self.record = args.command == "record"
        if self.record and (not Path("/.dockerenv").exists() or not os.environ.get("BENCHMARK_RECORD_IMAGE")):
            raise ValueError("Use record.sh to record inside the replay image")
        self.bundle = args.bundle.resolve()
        self.output = self.bundle if self.record else args.output.resolve()
        self.manifest = self.bundle / "manifest.json"
        self.expected = None if self.record else json.loads(self.manifest.read_text())
        self.benchmark_version = BENCHMARK_VERSION if self.record else self.expected.get("benchmark_version", 1)
        if self.benchmark_version not in (1, BENCHMARK_VERSION):
            raise ValueError("Unsupported benchmark version")
        workload_path = self.bundle / "workload.json"
        if self.record and not workload_path.exists():
            write_json(workload_path, WAVES)
        workload_data = workload_path.read_bytes() if workload_path.exists() else None
        self.workload = json.loads(workload_data) if workload_data else WAVES
        self.workload_sha256 = sha256(workload_data).hexdigest() if workload_data else None
        expected_sha = self.expected.get("workload_sha256") if self.expected else None
        if expected_sha and self.workload_sha256 != expected_sha:
            raise ValueError("Workload does not match its recorded digest")
        self.cli = args.cli if self.record else self.expected["cli"]
        self.network_mode = "internal-recorder" if self.record else "offline-loopback"
        self.sandbox_mode = "danger-full-access" if self.cli == "codex" else "acceptEdits"
        self.isolated_recording = self.record or self.expected.get("network_mode") == "internal-recorder"
        self.claude_max_turns = 24 if self.record else self.expected.get("claude_max_turns", 24)
        self.binary = shutil.which(args.binary or self.cli)
        self.root = args.work.resolve() if self.record else Path(self.expected["work_path"])
        self.main = self.root / "integration"
        self.logs = self.output / "logs"
        self.timings = defaultdict(float)
        self.attempts = {}
        self.waves = []
        self.landings = []
        self.evaluations = {}
        self.usage = []
        self.conflicts = []
        self.divergences = []
        self.request_diagnostics = {}
        self.token_usage = defaultdict(int)
        self.prompt_digests = {}
        self.tests = None
        self.started = time.monotonic()

    def event(self, message, **fields):
        print(json.dumps({"event": message, **fields}), flush=True)

    def initialize(self):
        if not self.binary:
            raise ValueError(f"{self.cli} executable missing")
        if self.record:
            if (os.getenv("BENCHMARK_RECORD_RELAY") != "swarm-recorder:8765"
                    or not os.getenv("BENCHMARK_RELAY_KEY")
                    or (Path.home() / ".codex" / "auth.json").exists()):
                raise ValueError("Record using the isolated worker from record.sh")
            routes = Path("/proc/net/route").read_text().splitlines()[1:]
            if any(line.split()[1] == "00000000" for line in routes):
                raise ValueError("Recording worker must have no default network route")
            with socket.create_connection(("swarm-recorder", 8765), timeout=5):
                pass
        elif Path("/.dockerenv").exists() and {name for _, name in socket.if_nameindex()} != {"lo"}:
            raise ValueError("Replay requires a loopback-only network")
        if self.cli == "codex":
            image = "BENCHMARK_RECORD_IMAGE" if self.record else "BENCHMARK_REPLAY_IMAGE"
            if not Path("/.dockerenv").exists() or not os.environ.get(image):
                raise ValueError("Run Codex only in the isolated benchmark container")
            self.event("isolation", sandbox="off by design", network=self.network_mode)
        version = subprocess.check_output([self.binary, "--version"], text=True).split()
        if VERSIONS[self.cli] not in version:
            raise ValueError(f"Use {self.cli} {VERSIONS[self.cli]}")
        if self.record:
            if self.manifest.exists() or self.logs.exists():
                raise ValueError("Prepare a fresh bundle for each recording")
            (self.bundle / "streams").mkdir()
        else:
            self.output.mkdir(mode=0o700, exist_ok=True)
            if any(self.output.iterdir()):
                raise ValueError("Replay output directory must be empty")
        self.logs.mkdir()
        self.telemetry.attach(self.output)
        self.root.mkdir(mode=0o700, parents=True)
        self.main.mkdir()
        start = time.monotonic()
        with self.telemetry.phase("checkout"):
            checkout(self.bundle / "base.tar", self.main)
            git(self.main, "init", "-q", "-b", "integration")
            git(self.main, "config", "user.name", "Benchmark")
            git(self.main, "config", "user.email", "benchmark@example.invalid")
            git(self.main, "config", "commit.gpgsign", "false")
            git(self.main, "config", "core.autocrlf", "false")
            git(self.main, "config", "core.filemode", "false")
            git(self.main, "config", "core.hooksPath", "/dev/null")
            git(self.main, "add", "-f", ".")
            git(self.main, "commit", "-qm", f"Benchmark checkout of {BASE}")
        self.timings["checkout"] += time.monotonic() - start

    @contextmanager
    def gateway(self, label):
        trace = self.bundle / "streams" / label
        filename = "record_proxy.py" if self.record else "replay_proxy.py"
        log_path = self.logs / f"{label}.gateway.jsonl"
        command = [sys.executable, "-B", str(HERE / filename), "--port", "0", "--record-dir", str(trace)]
        if self.record:
            command.extend(["--origin", "https://" + ORIGINS[self.cli],
                            "--relay", os.environ["BENCHMARK_RECORD_RELAY"]])
        with log_path.open("xb") as log:
            process = subprocess.Popen(command, stdout=log, stderr=log, start_new_session=True)
            try:
                for _ in range(600):
                    ready = next((entry for entry in read_events(log_path) if entry.get("event") == "ready"), None)
                    if ready:
                        yield f"http://127.0.0.1:{ready['port']}"
                        break
                    if process.poll() is not None:
                        raise RuntimeError(f"{label} gateway failed to start")
                    time.sleep(0.05)
                else:
                    raise RuntimeError(f"{label} gateway startup timed out")
            finally:
                stop(process)

    def agent(self, task, cwd, prompt, stage):
        label = f"{task}-{stage}"
        start = time.monotonic()
        status = 1
        prompt_path = self.bundle / "streams" / f"{label}.prompt"
        if self.record:
            prompt_path.write_text(prompt)
        elif prompt_path.exists():
            prompt = prompt_path.read_text()
        digest = sha256(prompt.encode()).hexdigest()
        self.prompt_digests[label] = digest
        try:
            if self.expected and self.expected.get("prompt_digests", {}).get(label, digest) != digest:
                raise ValueError(f"{label} prompt does not match the recording")
            with self.telemetry.phase("worker"):
                with self.gateway(label) as url:
                    status = launch_cli(
                        self.cli, self.args.command, self.binary, url, prompt, cwd,
                        self.logs / f"{label}.cli", self.logs / f"{label}.stderr", self.claude_max_turns,
                        self.isolated_recording, self.benchmark_version,
                    )
        except (RuntimeError, OSError, ValueError) as error:
            self.event("agent_error", label=label, error=str(error))
            if not self.record:
                self.divergences.append({"agent": label, "execution_error": str(error)})
        finally:
            elapsed = time.monotonic() - start
            gateway_log = self.logs / f"{label}.gateway.jsonl"
            events = read_events(gateway_log) if gateway_log.exists() else []
            self.attempts[label] = status
            if self.record:
                usage = [entry["usage_limits"] for entry in events if entry.get("usage_limits")]
                self.usage.extend(usage)
                self.account_for_tokens(self.logs / f"{label}.cli")
            else:
                summary = next((entry for entry in events if entry.get("event") == "summary"), {})
                self.request_diagnostics[label] = summary
                if not summary or any(summary.get(key, 0) for key in HARD_COUNTS):
                    self.divergences.append({"gateway": label, "summary": summary})
                if self.expected["attempts"].get(label) != status:
                    self.divergences.append({"agent": label, "exit": status})
            self.event("agent", label=label, exit=status, seconds=round(elapsed, 3))
        return status, elapsed, time.monotonic()

    def account_for_tokens(self, path):
        if not path.exists():
            return
        if self.cli == "claude":
            try:
                usage = [json.loads(path.read_text()).get("usage", {})]
            except json.JSONDecodeError:
                return
            keys = ("input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens", "output_tokens")
        else:
            usage = [entry.get("usage", {}) for entry in read_events(path) if entry.get("type") == "turn.completed"]
            keys = ("input_tokens", "cached_input_tokens", "output_tokens")
        for turn in usage:
            for key in keys:
                if type(turn.get(key)) is int:
                    self.token_usage[key] += turn[key]

    def evaluate(self, candidate, task_ids, label):
        # Export the index as a tree. The hidden tests are in an evaluator
        # directory outside all four worker checkouts.
        tree = git(candidate, "write-tree").stdout.strip()
        with tempfile.TemporaryDirectory(prefix="evaluation-", dir=self.root) as temporary:
            cwd = Path(temporary)
            archive = cwd / "candidate.tar"
            with archive.open("wb") as output:
                subprocess.run(["git", "archive", tree], cwd=candidate, stdout=output, check=True)
            checkout(archive, cwd)
            archive.unlink()
            checks = list(sorted((cwd / "tests").glob("test*")))
            for path in sorted((self.bundle / "upstream-tests").glob("test_pr_*.py")):
                if path.name.split("_")[2] in task_ids:
                    shutil.copyfile(path, cwd / "tests" / path.name)
                    checks.append(cwd / "tests" / path.name)
            env = environment(cwd)
            build = [sys.executable, "-m", "compileall", "-q", "src"]
            tests = [sys.executable, "-m", "pytest", "-q", "-o", "cache_dir=.pytest_cache", *map(str, checks)]
            outcomes = {}
            for phase, command in (("build", build), ("tests", tests)):
                started = time.monotonic()
                path = self.logs / f"{label}.{phase}.log"
                with self.telemetry.phase(phase), path.open("xb") as log:
                    try:
                        status = subprocess.run(command, cwd=cwd, env=env, stdout=log,
                                                stderr=subprocess.STDOUT, timeout=180).returncode
                    except subprocess.TimeoutExpired:
                        status = 124
                self.timings[phase] += time.monotonic() - started
                outcomes[phase] = status
                if phase == "tests":
                    outcomes["counts"] = {name: int(count) for count, name in TEST_SUMMARY.findall(path.read_text())}
                if status:
                    break
        result = {"tree": tree, **outcomes}
        self.evaluations[label] = result
        self.event("evaluation", label=label, **result)
        return result

    def commit_worker(self, cwd, task):
        with self.telemetry.phase("merge"):
            return self._commit_worker(cwd, task)

    def _commit_worker(self, cwd, task):
        git(cwd, "add", "-A")
        check = git(cwd, "diff", "--cached", "--check", check=False)
        if "leftover conflict marker" in check.stdout:
            return False
        if git(cwd, "diff", "--cached", "--quiet", check=False).returncode == 0:
            return False
        git(cwd, "commit", "-qm", f"Implement Click PR {task}")
        return True

    def land(self, task, cwd, status):
        if status or not self.commit_worker(cwd, task):
            return {"task": task, "status": "worker_failed"}
        passed = [entry["task"] for entry in self.landings if entry["status"] == "landed"]
        for round_number in range(3):
            started = time.monotonic()
            with self.telemetry.phase("merge"):
                merge = git(self.main, "merge", "--no-ff", "--no-commit", "-q", f"worker-{task}", check=False)
            self.timings["merge"] += time.monotonic() - started
            conflicted = bool(merge.returncode)
            if conflicted:
                files = git(self.main, "diff", "--name-only", "--diff-filter=U").stdout.splitlines()
                if not files:
                    raise RuntimeError(f"Git could not merge {task}")
                self.conflicts.append({"task": task, "files": files})
                self.event("conflict", task=task, files=files)
                with self.telemetry.phase("merge"):
                    git(self.main, "merge", "--abort")
                with self.telemetry.phase("merge"):
                    git(cwd, "merge", "--no-ff", "--no-commit", "integration", check=False)
                prompt = (
                    "Resolve only the Git conflict markers in " + ", ".join(files)
                    + ". Preserve both sides' behavior and all distinct changelog entries. "
                    "Leave the remaining files as Git merged them."
                )
            else:
                result = self.evaluate(self.main, [*passed, task], f"{task}-{round_number}")
                if result["build"] == 0 and result["tests"] == 0:
                    with self.telemetry.phase("merge"):
                        git(self.main, "commit", "-qm", f"Land Click PR {task}")
                    return {"task": task, "status": "landed", **result}
                with self.telemetry.phase("merge"):
                    git(self.main, "merge", "--abort")
                failures = self.failure_hint(f"{task}-{round_number}")
                prompt = (
                    "Integration tests rejected your change. Recheck the requested behavior and edge cases. "
                    + failures
                )
            if round_number == 2:
                return {"task": task, "status": "integration_failed"}
            status, elapsed, _ = self.agent(task, cwd, self.prompt(task, prompt), f"repair{round_number}")
            self.timings["worker"] += elapsed
            if status or not self.commit_worker(cwd, task):
                return {"task": task, "status": "repair_failed"}
        raise AssertionError("Unreachable")

    def failure_hint(self, label):
        log = self.logs / f"{label}.tests.log"
        if not log.exists():
            return "The build failed."
        messages = []
        for line in log.read_text().splitlines():
            if line.startswith("FAILED ") and " - " in line:
                reason = line.split(" - ", 1)[1]
                if reason not in messages:
                    messages.append(reason)
        return "Failure messages: " + " | ".join(messages[:6])

    def prompt(self, task, repair=""):
        issue = next(wave[task] for wave in self.workload if task in wave)
        if repair.startswith("Resolve only"):
            return repair + " Use relative paths. Do not commit, switch branches, or run tests. The queue verifies your merge."
        testing = "If testing, use PYTHONPATH=src python3 -m pytest followed by the relevant test path."
        if repair and self.benchmark_version >= 2 and task in REPAIR_TESTS:
            testing = (
                f"If testing, run only PYTHONPATH=src python3 -m pytest {REPAIR_TESTS[task]}. "
                "The integration evaluator runs the full suite."
            )
        return (
            f"Implement this change in your current Pallets Click worktree. {issue} {repair} "
            "Add a short bullet immediately above the blank line before the first versioned heading in CHANGES.md "
            "unless an existing bullet describes this task. Keep all other changes intact. Work only in this checkout. "
            "Use relative paths. Avoid adding tests. Fix existing expectations only if this change requires it. Do not use the network, commit, or change Git branches. "
            + testing
        )

    def run_wave(self, tasks, wave_index):
        start = time.monotonic()
        workers = {task: self.root / f"worker-{task}" for task in tasks}
        with self.telemetry.phase("checkout"):
            for task, cwd in workers.items():
                git(self.main, "worktree", "add", "-q", "-b", f"worker-{task}", str(cwd), "HEAD")
        self.timings["checkout"] += time.monotonic() - start
        with ThreadPoolExecutor(max_workers=len(tasks)) as pool:
            futures = {task: pool.submit(self.agent, task, cwd, self.prompt(task), "initial")
                       for task, cwd in workers.items()}
            reverse = {future: task for task, future in futures.items()}
            order = as_completed(reverse) if self.record else (futures[task] for task in self.expected["waves"][wave_index])
            landed_order = []
            for future in order:
                task = reverse[future]
                status, elapsed, completed = future.result()
                self.timings["worker"] += elapsed
                self.timings["merge_queue_wait"] += time.monotonic() - completed
                landed_order.append(task)
                result = self.land(task, workers[task], status)
                self.landings.append(result)
                self.event("landing", **result)
        self.waves.append(landed_order)

    def compare_recording(self):
        for field, expected in (("sandbox_mode", self.sandbox_mode),
                                ("network_mode", "internal-recorder")):
            recorded = self.expected.get(field)
            if recorded is not None and recorded != expected:
                self.divergences.append({"shape_difference": field, "expected": expected, "recorded": recorded})
        for index, (expected, actual) in enumerate(zip(self.expected["landings"], self.landings)):
            if expected != actual:
                self.divergences.append({"landing": index, "expected": expected, "actual": actual})
        if len(self.landings) != len(self.expected["landings"]):
            self.divergences.append({"landing_count": len(self.landings)})
        if self.conflicts != self.expected["conflicts"]:
            self.divergences.append({"field": "conflicts", "expected": self.expected["conflicts"], "actual": self.conflicts})
        if self.expected["tests"] != self.tests:
            self.divergences.append({"field": "tests", "expected": self.expected["tests"], "actual": self.tests})
        if "evaluations" in self.expected:
            for label in sorted(self.evaluations.keys() | self.expected["evaluations"].keys()):
                expected = self.expected["evaluations"].get(label)
                actual = self.evaluations.get(label)
                if expected != actual:
                    self.divergences.append({"evaluation": label, "expected": expected, "actual": actual})
        changed_attempts = sorted(self.attempts.keys() ^ self.expected["attempts"].keys())
        if changed_attempts:
            self.divergences.append({"agent_attempts": changed_attempts})

    def finalize(self):
        if self.expected:
            self.compare_recording()
        summary = {
            "benchmark_version": self.benchmark_version,
            "source": SOURCE, "base": BASE, "cli": self.cli, "version": VERSIONS[self.cli],
            "model": MODELS[self.cli], "architecture": platform.machine(), "platform": platform.system(),
            "sandbox_mode": self.sandbox_mode, "network_mode": self.network_mode,
            "claude_max_turns": self.claude_max_turns, "prompt_digests": self.prompt_digests,
            "work_path": str(self.root), "workload_sha256": self.workload_sha256,
            "record_image": os.environ.get("BENCHMARK_RECORD_IMAGE") if self.record else self.expected.get("record_image"),
            "replay_image": os.environ.get("BENCHMARK_REPLAY_IMAGE"),
            "waves": self.waves, "landings": self.landings,
            "conflicts": self.conflicts, "attempts": self.attempts, "tests": self.tests,
            "evaluations": self.evaluations,
            "usage_first_response": self.usage[0] if self.usage else {},
            "usage_last_response": self.usage[-1] if self.usage else {},
            "reported_worker_tokens": dict(self.token_usage),
            "seconds": {**{phase: round(self.timings[phase], 3) for phase in
                          ("checkout", "build", "tests", "merge", "merge_queue_wait", "worker")},
                        "elapsed": round(time.monotonic() - self.started, 3)},
            "divergence_count": len(self.divergences), "divergences": self.divergences,
            "model_call_diagnostics": self.request_diagnostics,
            "host": host_profile(), "resources": self.telemetry.finish(self.output),
        }
        write_json(self.output / "result.json", summary)
        self.event("result", landed=sum(item["status"] == "landed" for item in self.landings),
                   tasks=sum(map(len, self.workload)), conflicts=len(self.conflicts),
                   divergence_count=len(self.divergences), seconds=summary["seconds"])

    def run(self):
        self.telemetry = Telemetry()
        self.telemetry.start()
        self.initialize()
        try:
            for wave_index, tasks in enumerate(self.workload):
                self.run_wave(tasks, wave_index)
            self.tests = self.evaluate(self.main, [item["task"] for item in self.landings if item["status"] == "landed"], "final")
        finally:
            self.finalize()
        return int(bool(self.divergences) or (self.record and self.tests.get("tests") != 0))


def main():
    inherited_token = os.environ.pop("CLAUDE_CODE_OAUTH_TOKEN", None)
    if inherited_token and sys.argv[1:2] != ["prepare"]:
        raise ValueError("OAuth credentials must be supplied only to the recorder relay")
    os.umask(0o077)
    os.environ.update(GIT_AUTHOR_DATE="2020-01-01T00:00:00Z", GIT_COMMITTER_DATE="2020-01-01T00:00:00Z",
                      GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="command", required=True)
    prep = modes.add_parser("prepare")
    prep.add_argument("source", type=Path)
    prep.add_argument("bundle", type=Path)
    for mode in ("record", "replay"):
        run = modes.add_parser(mode)
        run.add_argument("bundle", type=Path)
        run.add_argument("--binary")
        if mode == "record":
            run.add_argument("--cli", choices=VERSIONS, required=True)
            run.add_argument("--work", type=Path, required=True)
        else:
            run.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "prepare":
        prepare(args.source, args.bundle)
        return 0
    return Benchmark(args).run()


if __name__ == "__main__":
    raise SystemExit(main())
