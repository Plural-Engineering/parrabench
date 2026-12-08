"""Collect cgroup v2 counters for Docker container IDs on a read-only host mount."""

import json
import os
from pathlib import Path
import re
import sys

from telemetry import cgroup_readers


CGROUP_ROOT = Path("/host-cgroup")
CONTAINER_ID = re.compile(r"[0-9a-f]{64}")


def sample(groups, containers):
    requested = set(containers.values())
    for removed in groups.keys() - requested:
        del groups[removed]
    missing = {identifier for identifier in requested - groups.keys()
               if isinstance(identifier, str) and CONTAINER_ID.fullmatch(identifier)}
    if missing:
        for parent, directories, _ in os.walk(CGROUP_ROOT):
            for directory in directories:
                identifier = directory.removeprefix("docker-").removesuffix(".scope")
                if identifier in missing:
                    groups[identifier] = Path(parent) / directory
            if missing <= groups.keys():
                break
    readings = {}
    for name, identifier in containers.items():
        if identifier not in groups:
            readings[name] = {"error": "Container cgroup unavailable"}
            continue
        fields = {}
        for field, reader in cgroup_readers(groups[identifier]).items():
            try:
                fields[field] = reader()
            except (OSError, ValueError, KeyError):
                fields[field] = None
        readings[name] = fields
    return {"method": "host cgroup-v2 counters", "containers": readings}


if __name__ == "__main__":
    groups = {}
    for request in sys.stdin:
        print(json.dumps(sample(groups, json.loads(request))), flush=True)
