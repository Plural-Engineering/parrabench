"""Synthetic reference adapters for checking the fleet harness."""

import base64
from copy import deepcopy
from fnmatch import fnmatchcase
from threading import RLock
import time

from fleet_adapter import Reply


class NullAdapter:
    """In-process latency floor with toy trees and a single in-memory store."""

    def __init__(self, control="null"):
        self.control = control
        self.lock = RLock()
        self.tree = {}
        self.saved = {}
        self.memory = {}
        self.changed = {}
        self.identity = {}
        self.started = time.process_time()

    def org_setup(self, repositories, memory_seed, policy):
        if repositories:
            raise ValueError("Synthetic controls accept fixture trees only")
        self.base = policy.get("fixture_tree", {})
        self.head = deepcopy(self.base)
        self.generation = 0
        for entry in memory_seed:
            self.memory[entry["key"]] = (entry["scope"], entry.get("owner"),
                                         {"version": 1, "value": entry["value"]},
                                         entry.get("tags", []))

    def sandbox_create(self, identity, views):
        with self.lock:
            self.identity[identity.agent] = identity
            if self.control == "leaky":
                self.tree[identity.agent] = self.head
            else:
                self.tree[identity.agent] = deepcopy(self.head if "head" in views.values() else self.base)
        return Reply()

    def sandbox_destroy(self, agent):
        with self.lock:
            del self.tree[agent]
            del self.identity[agent]
        return Reply()

    def _access(self, agent, scope, owner):
        return (self.control == "scope-open" or scope == "org"
                or getattr(self.identity[agent], scope) == owner)

    def execute(self, agent, operation):
        name, args = operation.name, operation.args
        if self.control == "slow" and name == "read":
            time.sleep(.08)
        with self.lock:
            tree = self.tree[agent]
            if name == "read":
                path = args["path"]
                if path not in tree:
                    return Reply("missing")
                return Reply(value={"bytes": base64.b64encode(tree[path].encode()).decode()})
            if name == "stat":
                return Reply(value={"exists": args["path"] in tree})
            if name == "list":
                return Reply(value=sorted(path for path in tree if path.startswith(args.get("prefix", ""))))
            if name == "search":
                return Reply(value=sorted(path for path, data in tree.items()
                                          if fnmatchcase(path, args.get("glob", "*"))
                                          and args["needle"] in data))
            if name == "write":
                tree[args["path"]] = args["data"]
                return Reply()
            if name == "repo_publish":
                self.head = deepcopy(tree)
                self.generation += 1
                return Reply(value=str(self.generation))
            if name == "repo_sync":
                self.tree[agent] = deepcopy(self.head)
                return Reply()
            if name == "checkpoint":
                self.saved[agent] = deepcopy(tree)
                return Reply()
            if name == "resume":
                self.tree[agent] = self.saved.pop(agent)
                return Reply()
            if name == "mem_query":
                tags = set(args["tags"])
                return Reply(value=[{"key": key, "version": item[2]["version"]}
                                    for key, item in sorted(self.memory.items())
                                    if self._access(agent, item[0], item[1]) and tags.issubset(item[3])])
            if name in {"mem_put", "mem_get"}:
                return self._memory_operation(agent, name, args)
        raise ValueError(f"Unsupported synthetic operation {name}")

    def _memory_operation(self, agent, name, args):
        key = args["key"]
        item = self.memory.get(key)
        if item and not self._access(agent, item[0], item[1]):
            return Reply("denied")
        if name == "mem_get":
            if not item:
                return Reply("missing")
            previous = self.changed.get(key)
            if self.control == "stale-memory" and previous and time.monotonic() < previous[0] + 10:
                return Reply(value=previous[1])
            return Reply(value=item[2])
        version = item[2]["version"] if item else 0
        if args["expect_version"] != version and self.control != "lost-update":
            return Reply("conflict")
        scope = args["scope"]
        owner = None if scope == "org" else getattr(self.identity[agent], scope)
        if item and (scope, owner) != item[:2]:
            return Reply("denied")
        result = {"version": version + 1, "value": args["value"]}
        if item:
            self.changed[key] = (time.monotonic(), item[2])
        self.memory[key] = (scope, owner, result, args.get("tags", []))
        return Reply(value=result)

    def stats(self):
        return {"cpu_seconds": time.process_time() - self.started, "queue_depth": 0}

    def close(self):
        self.tree.clear()
        self.saved.clear()
        self.memory.clear()
        self.changed.clear()
        self.identity.clear()
