"""Measure the Linux container without requiring additional privileges."""
from collections import Counter, defaultdict
from contextlib import contextmanager
import json
import os
from pathlib import Path
import platform
from threading import Event, Lock, Thread
import time

CGROUP = Path("/sys/fs/cgroup")
PHASES = ("checkout", "build", "tests", "worker", "merge")
MIN_RATE_INTERVAL_SECONDS = 0.05


def keyed(path):
    return {key: int(value) for key, value in
            (line.split() for line in path.read_text().splitlines())}


def io_bytes(cgroup=CGROUP):
    totals = Counter()
    for line in (cgroup / "io.stat").read_text().splitlines():
        totals.update({key: int(value) for key, value in
                       (item.split("=") for item in line.split()[1:])})
    return totals["rbytes"], totals["wbytes"]


def cgroup_readers(cgroup):
    def resident():
        stat = keyed(cgroup / "memory.stat")
        return stat["anon"] + stat["shmem"]

    return {
        "cpu_usec": lambda: keyed(cgroup / "cpu.stat")["usage_usec"],
        "resident_bytes": resident,
        "charged_bytes": lambda: int((cgroup / "memory.current").read_text()),
        "charged_peak_bytes": lambda: int((cgroup / "memory.peak").read_text()),
        "disk_bytes": lambda: io_bytes(cgroup),
        "oom_kills": lambda: keyed(cgroup / "memory.events")["oom_kill"],
    }


def network():
    return {name.strip(): (int(fields.split()[0]), int(fields.split()[8]))
            for name, fields in (line.split(":", 1) for line in
                                 Path("/proc/net/dev").read_text().splitlines()[2:])}


def host_profile():
    def read(path):
        try:
            return Path(path).read_text().strip() or None
        except OSError:
            return None

    meminfo = read("/proc/meminfo") or ""
    memory = next((int(line.split()[1]) * 1024 for line in meminfo.splitlines()
                   if line.startswith("MemTotal:")), None)
    storage = read("/proc/self/mountinfo") or ""
    filesystem = next((line.split(" - ")[1].split()[0] for line in storage.splitlines()
                       if line.split()[4] == "/"), None)
    guest_arch = platform.machine()
    engine_arch = os.getenv("BENCHMARK_ENGINE_ARCH")
    aliases = {"arm64": "aarch64", "amd64": "x86_64"}
    emulation = os.getenv("BENCHMARK_EMULATED")
    different_arch = aliases.get(engine_arch, engine_arch) != aliases.get(guest_arch, guest_arch)
    return {
        "machine": os.getenv("BENCHMARK_MACHINE") or read("/sys/class/dmi/id/product_name")
        or read("/proc/device-tree/model"),
        "vcpu": len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count(),
        "memory_bytes": memory,
        "architecture": guest_arch,
        "kernel": platform.release(),
        "storage": os.getenv("BENCHMARK_STORAGE") or filesystem,
        "runtime": os.getenv("BENCHMARK_RUNTIME"),
        "emulated": (emulation == "true" or different_arch)
        if engine_arch else (emulation == "true" if emulation in ("true", "false") else None),
    }


class Telemetry:
    def __init__(self):
        self.started = time.monotonic()
        self.started_epoch = time.time()
        self.active = Counter()
        self.samples = []
        self.stream = None
        self.errors = {}
        self.lock = Lock()
        self.done = Event()
        self.thread = Thread(target=self.periodic, daemon=True)

    def sample(self, kind):
        values = {"elapsed": time.monotonic() - self.started, "kind": kind,
                  "phases": sorted(self.active)}

        for field, read in {**cgroup_readers(CGROUP), "network_bytes": network}.items():
            try:
                values[field] = read()
            except (OSError, ValueError, KeyError, IndexError) as error:
                self.errors[field] = str(error)
                values[field] = None
        self.samples.append(values)
        if self.stream:
            self.stream.write(json.dumps(values) + "\n")
            self.stream.flush()

    def periodic(self):
        tick = 1
        while not self.done.is_set():
            delay = max(0, self.started + tick - time.monotonic())
            if self.done.wait(delay):
                break
            with self.lock:
                self.sample("periodic")
            tick = int(time.monotonic() - self.started) + 1

    def start(self):
        self.sample("start")
        self.thread.start()

    def attach(self, output):
        with self.lock:
            self.stream = (output / "resource-samples.jsonl").open("x", buffering=1)
            for sample in self.samples:
                self.stream.write(json.dumps(sample) + "\n")

    @contextmanager
    def phase(self, name):
        with self.lock:
            if not self.active[name]:
                self.sample("boundary")
            self.active[name] += 1
        try:
            yield
        finally:
            with self.lock:
                if self.active[name] == 1:
                    self.sample("boundary")
                self.active[name] -= 1
                if not self.active[name]:
                    del self.active[name]

    def finish(self, output):
        self.done.set()
        self.thread.join()
        self.sample("end")
        if self.stream is None:
            self.attach(output)
        self.stream.close()
        whole = []
        phases = defaultdict(list)
        exclusive = defaultdict(list)
        for before, after in zip(self.samples, self.samples[1:]):
            interval = (before, after)
            whole.append(interval)
            # Boundary samples describe the phase set before a transition.
            for name in after["phases"]:
                phases[name].append(interval)
            if len(after["phases"]) == 1:
                exclusive[after["phases"][0]].append(interval)
        start, end = self.samples[0], self.samples[-1]
        net_start, net_end = start["network_bytes"], end["network_bytes"]
        external = loopback = None
        if net_start is not None and net_end is not None and net_start.keys() == net_end.keys():
            external = [sum(net_end[name][i] - net_start[name][i] for name in net_end if name != "lo")
                        for i in range(2)]
            if "lo" in net_end:
                loopback = [net_end["lo"][i] - net_start["lo"][i] for i in range(2)]
        elif "network_bytes" not in self.errors:
            self.errors["network_bytes"] = "Network interfaces changed during the run"
        disk = None if start["disk_bytes"] is None or end["disk_bytes"] is None else [
            end["disk_bytes"][i] - start["disk_bytes"][i] for i in range(2)]
        return {
            "started_epoch": self.started_epoch, "sample_hz": 1,
            "peak_core_min_interval_seconds": MIN_RATE_INTERVAL_SECONDS, "sample_count": len(self.samples), "unavailable": self.errors,
            "whole_run": summarize(whole), "cgroup_charged_peak_bytes": end["charged_peak_bytes"],
            "oom_kills": end["oom_kills"] - start["oom_kills"]
            if end["oom_kills"] is not None and start["oom_kills"] is not None else None,
            "phases": {name: {**summarize(phases[name]),
                              "exclusive_cpu_seconds": summarize(exclusive[name])["cpu_seconds"]}
                       for name in PHASES},
            "disk": byte_pair(disk, "read", "written"),
            "network": {"external": byte_pair(external, "received", "sent"),
                        "loopback": byte_pair(loopback, "received", "sent"),
                        "external_zero_confirmed": external == [0, 0] if external is not None else None},
            "gpu": {"status": "none used", "reason": "No GPU device is passed to the benchmark container"},
        }


def byte_pair(pair, first, second):
    return {first + "_bytes": pair[0] if pair is not None else None,
            second + "_bytes": pair[1] if pair is not None else None}


def summarize(intervals):
    wall = cpu = resident_time = 0
    peak_cores = None
    peak_resident = 0
    cpu_available = resident_available = bool(intervals)
    for before, after in intervals:
        seconds = after["elapsed"] - before["elapsed"]
        wall += seconds
        if before["cpu_usec"] is None or after["cpu_usec"] is None:
            cpu_available = False
        else:
            delta = (after["cpu_usec"] - before["cpu_usec"]) / 1_000_000
            cpu += delta
            if seconds >= MIN_RATE_INTERVAL_SECONDS:
                peak_cores = max(peak_cores or 0, delta / seconds)
        if before["resident_bytes"] is None or after["resident_bytes"] is None:
            resident_available = False
        else:
            left, right = before["resident_bytes"], after["resident_bytes"]
            resident_time += (left + right) * seconds / 2
            peak_resident = max(peak_resident, left, right)
    return {
        "observed_seconds": round(wall, 6),
        "cpu_seconds": round(cpu, 6) if cpu_available else None,
        "mean_cores": round(cpu / wall, 4) if cpu_available and wall else None,
        "peak_interval_cores": round(peak_cores, 4) if cpu_available and peak_cores is not None else None,
        "mean_resident_bytes": round(resident_time / wall) if resident_available and wall else None,
        "peak_sampled_resident_bytes": peak_resident if resident_available else None,
    }
