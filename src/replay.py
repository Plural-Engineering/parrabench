"""Run concurrent isolated copies of one frozen swarm."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import platform
import re
import stat
from statistics import median
import subprocess
from threading import Barrier
import sys
import time
from uuid import uuid4

from capacity import bracket
from compare import failure, scores, timeout_events, timed_out

MEMORY_LIMIT = 4 * 2**30

def docker(*args, check=True, capture=False):
    return subprocess.run(["docker", *args], check=check, text=True, capture_output=capture)


def read_result(path):
    if not stat.S_ISREG(os.lstat(path).st_mode):
        raise ValueError(f"{path}: expected a regular result file")
    return json.loads(path.read_text())


def digest_recording(bundle):
    digest = sha256()
    files = [bundle / name for name in ("base.tar", "manifest.json", "workload.json")]
    for folder in ("streams", "upstream-tests"):
        files.extend(sorted(path for path in (bundle / folder).rglob("*") if path.is_file()))
    for path in files:
        if path.exists():
            digest.update(str(path.relative_to(bundle)).encode() + b"\0")
            digest.update(sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def run_copy(container, ready):
    ready.wait()
    started = time.monotonic()
    stream_seconds = {}
    command = ["docker", "start", "-a", container]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True, errors="replace") as process:
        for line in process.stdout:
            print(line, end="", flush=True)
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(event, dict) and event.get("event") == "agent":
                stream_seconds[event["label"]] = event["seconds"]
        status = process.wait()
    return status, started, time.monotonic(), stream_seconds


def export_copy(container, output, timing):
    status, started, finished, stream_seconds = timing
    state = json.loads(docker("inspect", "--format", "{{json .State}}", container,
                              capture=True).stdout)
    for name in ("result.json", "logs", "resource-samples.jsonl"):
        path = output / name
        copied = docker("cp", f"{container}:/results/{name}", str(path), check=False, capture=True)
        if copied.returncode and not path.exists() and not path.is_symlink():
            continue
        mode = os.lstat(path).st_mode
        if name == "logs" and stat.S_ISDIR(mode):
            for entry in path.iterdir():
                if not stat.S_ISREG(os.lstat(entry).st_mode):
                    raise ValueError(f"{entry}: expected a regular log file")
        elif name == "logs" or not stat.S_ISREG(mode):
            raise ValueError(f"{path}: unexpected artifact type")
    path = output / "result.json"
    result = read_result(path) if path.is_file() else {}
    return {"status": state.get("ExitCode") or status, "oom_killed": state.get("OOMKilled"),
            "started": state.get("StartedAt", "") > "0001",
            "wall_seconds": result.get("seconds", {}).get("elapsed", finished - started),
            "stream_seconds": stream_seconds, "result": result}


def oom_scopes(containers, since):
    """Attribute kernel OOM reports to the victim's container."""
    try:
        log = subprocess.run(
            ["journalctl", "-k", "--since", f"@{since}", "-o", "cat", "--no-pager"],
            capture_output=True, text=True, timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired):
        return {}
    if log.returncode:
        return {}
    scopes = {}
    for line in log.stdout.splitlines():
        if "oom-kill:constraint=" not in line:
            continue
        victim = re.search(r"\btask_memcg=([^,]+)", line)
        limit = re.search(r"\boom_memcg=([^,]+)", line)
        if not victim:
            continue
        for container in containers:
            if container in victim[1]:
                scope = "host"
                if limit and container in limit[1]:
                    scope = "container"
                elif "global_oom," not in line and not (limit and victim[1].startswith(limit[1] + "/")):
                    continue
                scopes.setdefault(container, set()).add(scope)
    return scopes


def concurrent_memory(outputs, copies):
    # Align each 1 Hz series by its epoch and hold its last observation until
    # the next one. Peaks between samples can still be missed.
    events = []
    for index, (directory, copy) in enumerate(zip(outputs, copies)):
        resources = copy["result"].get("resources", {})
        path = directory / "resource-samples.jsonl"
        if not path.is_file() or "started_epoch" not in resources:
            return None
        for line in path.read_text().splitlines():
            sample = json.loads(line)
            value = sample["resident_bytes"]
            if value is None:
                return None
            events.append((resources["started_epoch"] + sample["elapsed"], index,
                           value))
            if sample["kind"] == "end":
                events.append((resources["started_epoch"] + sample["elapsed"] + 1e-6, index, 0))
    active = {}
    peak = 0
    for _, index, value in sorted(events):
        active[index] = value
        peak = max(peak, sum(active.values()))
    return peak



def sweep(bundle, output, seconds=None):
    output.mkdir(mode=0o700)
    deadline = time.monotonic() + seconds if seconds is not None else None
    failure_status = 0
    aborted_status = None
    rows = []

    def trial(copies):
        nonlocal failure_status, aborted_status
        directory = output / f"n-{copies}"
        command = [sys.executable, "-B", __file__, "--copies", str(copies),
                   str(bundle), str(directory)]
        if deadline is None:
            status = subprocess.run(command).returncode
        else:
            remaining = deadline - time.monotonic()
            label = f"swarm.benchmark.batch={uuid4().hex}"
            try:
                if remaining <= 0:
                    return None
                status = subprocess.run(command, timeout=remaining,
                                        env={**os.environ, "SWARM_BATCH_LABEL": label}).returncode
            except subprocess.TimeoutExpired:
                containers = docker("ps", "-aq", "--filter", f"label={label}", capture=True).stdout.split()
                if containers:
                    docker("rm", "-f", *containers, capture=True)
                # A killed single-copy controller may have left an unscored raw result.
                (directory / "result.json").unlink(missing_ok=True)
                return None
        path = directory / "result.json"
        if not path.is_file():
            aborted_status = status or 1
            return None
        rows.append(read_result(path))
        _, _, cause = list(scores(rows))[-1]
        if cause:
            failure_status = status
            return False
        if status:
            aborted_status = status
            return None
        return True

    boundary = bracket(trial)
    if aborted_status is not None:
        return aborted_status
    failing = boundary["smallest_failing"]
    if failing is not None and failing == boundary["largest_passing"] + 1:
        return failure_status
    if rows:
        (output / "sweep.json").write_text(json.dumps({
            "stop_reason": "budget", "recording_sha256": rows[0]["recording_sha256"],
            "replay_image": rows[0]["replay_image"],
        }) + "\n")
    return 0 if rows else 1


def classify_recording(manifest):
    if (manifest.get("platform") == "Linux" and manifest.get("record_image")
            and manifest.get("network_mode") == "internal-recorder"
            and manifest.get("credential_scan") == "exact-bytes-v1"):
        return "in-image"
    return "cross-OS baseline"


def timeout_diverged(copy, manifest):
    return copy["status"] == 124 or timeout_events(copy["result"]) != timeout_events(manifest)


def recorded_timeout_stream(manifest):
    streams = [label for phase, label in timeout_events(manifest) if phase == "agent"]
    return streams[0] if len(streams) == 1 else None


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    load = parser.add_mutually_exclusive_group()
    load.add_argument("--copies", type=int, default=1)
    load.add_argument("--sweep", action="store_true")
    parser.add_argument("--sweep-seconds", type=float, help="time budget for the full sweep")
    parser.add_argument("bundle", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.copies < 1:
        parser.error("--copies must be positive")
    if args.sweep_seconds is not None and (
            not args.sweep or not math.isfinite(args.sweep_seconds) or args.sweep_seconds <= 0):
        parser.error("--sweep-seconds requires --sweep and a positive finite duration")
    bundle, output = args.bundle.resolve(), args.output.resolve()
    if args.sweep:
        return sweep(bundle, output, args.sweep_seconds)
    recording = digest_recording(bundle)
    manifest = read_result(bundle / "manifest.json")
    recording_origin = classify_recording(manifest)
    image = os.getenv("BENCHMARK_IMAGE", "swarm-benchmark:recording-count")
    if docker("image", "inspect", image, check=False, capture=True).returncode:
        root = Path(__file__).resolve().parents[1]
        docker("build", "-f", str(root / "docker/Dockerfile"), "-t", image, str(root))
    image_id, image_platform = docker("image", "inspect", "--format",
                                     "{{.Id}} {{.Os}}/{{.Architecture}}", image,
                                     capture=True).stdout.split()
    # A registry index digest identifies the same multi-arch build on every host.
    comparison_image = image.rsplit("@", 1)[1] if "@sha256:" in image else image_id
    arch, os_name, driver = docker("info", "--format",
                                  "{{.Architecture}}|{{.OperatingSystem}}|{{.Driver}}",
                                  capture=True).stdout.strip().split("|")
    profile = {
        "BENCHMARK_ENGINE_ARCH": arch,
        "BENCHMARK_RUNTIME": f"Docker / {os_name}" + (" / Mac VM" if platform.system() == "Darwin" else ""),
        "BENCHMARK_STORAGE": os.getenv("BENCHMARK_STORAGE", f"Docker {driver}"),
    }
    if platform.system() == "Darwin" and arch in ("arm64", "aarch64"):
        machine = subprocess.run(["sysctl", "-n", "hw.model"], text=True, capture_output=True)
        if machine.returncode == 0:
            profile["BENCHMARK_MACHINE"] = machine.stdout.strip()
    for name in ("BENCHMARK_MACHINE", "BENCHMARK_EMULATED"):
        if name in os.environ:
            profile[name] = os.environ[name]
    env = [item for key, value in profile.items() for item in ("--env", f"{key}={value}")]
    output.mkdir(mode=0o700)
    outputs, containers = [], []
    since = int(time.time())
    batch_label = os.getenv("SWARM_BATCH_LABEL")
    labels = ["--label", batch_label] if batch_label else []
    try:
        for index in range(args.copies):
            directory = output if args.copies == 1 else output / f"copy-{index + 1:03}"
            directory.mkdir(mode=0o700, exist_ok=True)
            outputs.append(directory)
            container = docker(
                "create", *labels, "--network", "none", "--platform", image_platform,
                "--cgroupns", "private", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                "--pids-limit", "256", "--memory", str(MEMORY_LIMIT), *env,
                "--env", f"BENCHMARK_REPLAY_IMAGE={image_id}",
                "--mount", f"type=bind,source={bundle},target=/recording,readonly",
                image_id, "replay", "/recording", "--output", "/results", capture=True
            ).stdout.strip()
            containers.append(container)
        ready = Barrier(args.copies + 1)
        with ThreadPoolExecutor(max_workers=args.copies) as pool:
            futures = [pool.submit(run_copy, container, ready) for container in containers]
            started = time.monotonic()
            ready.wait()
            timings = [future.result() for future in futures]
        copies = [export_copy(container, directory, timing)
                  for container, directory, timing in zip(containers, outputs, timings)]
    finally:
        if containers:
            docker("rm", "-f", *containers, check=False, capture=True)
    results = [copy["result"] for copy in copies]
    host = next((result["host"] for result in results if result.get("host")), None)
    if host is None:
        probe = docker("run", "--rm", "--network", "none", "--platform", image_platform,
                       "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                       "--pids-limit", "32", "--memory", "128m", *env,
                       "--entrypoint", "python3", image_id, "-B", "-c",
                       "import json; from telemetry import host_profile; print(json.dumps(host_profile()))",
                       check=False, capture=True)
        if probe.returncode == 0:
            host = json.loads(probe.stdout)
    oom = {container for container, copy in zip(containers, copies) if
           copy["oom_killed"] or (copy["result"].get("resources", {}).get("oom_kills") or 0) > 0}
    suspected = oom | {container for container, copy in zip(containers, copies)
                       if copy["status"] or -9 in copy["result"].get("attempts", {}).values()}
    scopes = oom_scopes(suspected, since) if suspected else {}
    oom.update(scopes)
    # The per-copy charged-memory ceiling cannot be reached if it exceeds
    # RAM visible to the entire Docker guest.
    if host and host.get("memory_bytes") and host["memory_bytes"] < MEMORY_LIMIT:
        for container in oom:
            scopes.setdefault(container, {"host"})
    cpu = [result.get("resources", {}).get("whole_run", {}).get("cpu_seconds") for result in results]
    wall = [copy["wall_seconds"] for copy in copies]
    epochs = [result.get("resources", {}).get("started_epoch") for result in results]
    trees_reproduced = all(result and not any(
        "landing" in issue and any(issue["expected"].get(key) != issue["actual"].get(key)
                                    for key in ("tree", "task"))
        or "landing_count" in issue
        for issue in result["divergences"]) for result in results)
    timeout_mismatches = sum(timeout_diverged(copy, manifest) for copy in copies)
    fidelities = [copy["status"] == 0 and copy["result"].get("divergence_count") == 0
                  for copy in copies]
    summary = {
        "recording_sha256": recording, "recording_origin": recording_origin,
        "recorded_timeout_stream": recorded_timeout_stream(manifest),
        "replay_image": comparison_image,
        "platform_image_id": image_id, "host": host,
        "copies": args.copies, "wall_seconds_p50": median(wall), "wall_seconds_max": max(wall),
        "copy_timings": [{"wall_seconds": copy["wall_seconds"], "stream_seconds": copy["stream_seconds"]}
                         for copy in copies],
        "batch_wall_seconds": round(max(timing[2] for timing in timings) - started, 3),
        "start_skew_seconds": round(max(epochs) - min(epochs), 6) if all(epochs) else None,
        "cpu_seconds": sum(cpu) if all(value is not None for value in cpu) else None,
        "peak_sampled_resident_bytes": concurrent_memory(outputs, copies),
        "all_landing_trees_reproduced": trees_reproduced,
        "all_replays_matched": all(fidelities) and not oom and not timeout_mismatches,
        "started_copies": sum(copy["started"] for copy in copies),
        "completed_copies": sum(bool(result.get("tests")) for result in results),
        "timed_out_copies": sum(copy["status"] == 124 or timed_out(copy["result"])
                                for copy in copies),
        "timeout_mismatch_copies": timeout_mismatches,
        "oom_killed": bool(oom),
        "host_oom_copies": sum("host" in sources for sources in scopes.values()),
        "container_oom_copies": sum("container" in sources for sources in scopes.values()),
        "unknown_oom_copies": len(oom - scopes.keys()),
    }
    filename = "result.json"
    if args.copies == 1 and results[0]:
        summary = {**results[0], **summary}
    (output / filename).write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps({key: value for key, value in summary.items() if key in (
        "copies", "wall_seconds_p50", "wall_seconds_max", "cpu_seconds",
        "peak_sampled_resident_bytes", "all_replays_matched", "oom_killed", "started_copies",
        "completed_copies", "timed_out_copies", "timeout_mismatch_copies",
        "host_oom_copies", "container_oom_copies",
        "unknown_oom_copies")}), flush=True)
    return int(failure(summary) is not None)


if __name__ == "__main__":
    raise SystemExit(main())
