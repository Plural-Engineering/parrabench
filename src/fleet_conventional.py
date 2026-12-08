"""Docker overlay layers for repository snapshots and PostgreSQL for team memory."""

import base64
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import selectors
import shutil
import subprocess
import tempfile
import time
from threading import RLock
import time
from uuid import uuid4

from fleet_adapter import Operation, Reply


SCHEMA = """
CREATE TABLE memory (
    key text PRIMARY KEY,
    scope text NOT NULL CHECK (scope IN ('org','team','employee')),
    owner text NOT NULL,
    version bigint NOT NULL,
    value jsonb NOT NULL,
    tags text[] NOT NULL
);
"""
ALLOWED = "(scope = 'org' OR (scope = 'team' AND owner = %s) OR (scope = 'employee' AND owner = %s))"


@dataclass
class Sandbox:
    identity: object
    name: str
    process: subprocess.Popen
    revisions: dict
    io_timeout: float = 190
    resource_sample: tuple | None = None


class ConventionalAdapter:
    def __init__(self, tool_image, postgres_image):
        from psycopg_pool import ConnectionPool

        self.pool_type = ConnectionPool
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._/@:-]*", tool_image):
            raise ValueError("Invalid Docker tool image reference")
        self.tool_image = tool_image
        self.postgres_image = postgres_image
        self.label = "parrabench-fleet-" + uuid4().hex
        self.work = tempfile.TemporaryDirectory(prefix="parrabench-fleet-")
        self.root = Path(self.work.name)
        self.lock = RLock()
        self.platform_images = {}
        self.bare = {}
        self.revisions = {}
        self.sandboxes = {}
        self.checkpoints = {}
        self.pool = None
        self.database = None
        self.network_created = False

    def _docker(self, *args, input=None):
        return subprocess.run(
            ["docker", *args], text=True, input=input, check=True,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=300,
        ).stdout.strip()

    def _git(self, repo, *args):
        return subprocess.run(
            ["git", "-C", str(repo), *args], text=True, check=True,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=120,
        ).stdout.strip()

    def org_setup(self, repositories, memory_seed, policy):
        for index, repo in enumerate(repositories):
            if not re.fullmatch(r"[\w.-]+/[\w.-]+", repo.key) or any(
                part in {".", ".."} for part in repo.key.split("/")
            ):
                raise ValueError(f"Invalid repository key: {repo.key}")
            if not re.fullmatch(r"[0-9a-f]{40}", repo.revision):
                raise ValueError(f"Unpinned repository revision: {repo.revision}")
            bare = self.root / f"repo-{index}.git"
            self._git(self.root, "clone", "--bare", "--", str(repo.bundle.resolve()), str(bare))
            self._git(bare, "cat-file", "-e", f"{repo.revision}^{{commit}}")
            self.bare[repo.key] = bare
            self.revisions[repo.key] = repo.revision

        self._docker("network", "create", self.label)
        self.network_created = True
        password = uuid4().hex
        self.database = self.label + "-db"
        self._docker("run", "-d", "--name", self.database, "--network", self.label,
                     "--label", self.label, "-p", "127.0.0.1::5432",
                     "-e", f"POSTGRES_PASSWORD={password}", self.postgres_image)
        port = self._docker("port", self.database, "5432/tcp").rsplit(":", 1)[1]
        self.pool = self.pool_type(
            f"host=127.0.0.1 port={port} user=postgres password={password} dbname=postgres connect_timeout=3",
            min_size=1, max_size=16, open=False,
        )
        self.pool.open(wait=True, timeout=30)
        with self.pool.connection() as conn:
            conn.execute(SCHEMA)
            for entry in memory_seed:
                conn.execute("INSERT INTO memory VALUES (%s,%s,%s,1,%s::jsonb,%s)",
                             (entry["key"], entry["scope"], entry.get("owner") or "",
                              json.dumps(entry["value"]), entry.get("tags", [])))
        if self.revisions:
            self._image(self.revisions)

    def _image(self, revisions):
        key = tuple(sorted(revisions.items()))
        if key in self.platform_images:
            return self.platform_images[key]
        tag = self.label + ":" + hashlib.sha256(repr(key).encode()).hexdigest()[:16]
        with tempfile.TemporaryDirectory(dir=self.root) as directory:
            context = Path(directory)
            (context / "work").mkdir()
            for repo, revision in key:
                checkout = context / "work" / repo
                checkout.parent.mkdir(parents=True, exist_ok=True)
                self._git(context, "clone", "--no-checkout", "--no-hardlinks", "--", str(self.bare[repo]), str(checkout))
                self._git(checkout, "checkout", "--detach", revision)
                self._git(checkout, "remote", "remove", "origin")
            for module in ("fleet_worker.py", "telemetry.py"):
                shutil.copyfile(Path(__file__).with_name(module), context / module)
            (context / "Dockerfile").write_text(
                f"FROM {self.tool_image}\nCOPY work/ /work/\nCOPY fleet_worker.py telemetry.py /\n"
            )
            self._docker("build", "--quiet", "--tag", tag, "--label", self.label, str(context))
        self.platform_images[key] = tag
        return tag

    def _start(self, identity, revisions, image):
        name = self.label + "-" + uuid4().hex[:12]
        self._docker("run", "-d", "--name", name, "--label", self.label,
                     "--network", self.label, "--entrypoint", "sleep", image, "infinity")
        proc = subprocess.Popen(["docker", "exec", "-i", name, "python3", "-u", "/fleet_worker.py"],
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
        os.set_blocking(proc.stdin.fileno(), False)
        os.set_blocking(proc.stdout.fileno(), False)
        self.sandboxes[identity.agent] = Sandbox(identity, name, proc, revisions)

    def sandbox_create(self, identity, views):
        with self.lock:
            if identity.agent in self.sandboxes:
                raise ValueError(f"Sandbox already exists: {identity.agent}")
            revisions = {repo: self.revisions[repo] if revision == "head" else revision
                         for repo, revision in views.items()}
            image = self._image(revisions)
        self._start(identity, revisions, image)
        return Reply()

    def sandbox_destroy(self, agent):
        sandbox = self.sandboxes[agent]
        self._docker("rm", "-f", "-v", sandbox.name)
        sandbox.process.wait(timeout=10)
        sandbox.process.stdin.close()
        sandbox.process.stdout.close()
        del self.sandboxes[agent]
        return Reply()

    def _worker(self, sandbox, operation):
        proc = sandbox.process
        request = memoryview((json.dumps({"name": operation.name, "args": operation.args}) + "\n").encode())
        response = bytearray()
        deadline = time.monotonic() + sandbox.io_timeout
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(proc.stdin, selectors.EVENT_WRITE)
                selector.register(proc.stdout, selectors.EVENT_READ)
                while not response.endswith(b"\n"):
                    remaining = deadline - time.monotonic()
                    ready = selector.select(remaining) if remaining > 0 else []
                    if not ready:
                        raise TimeoutError(f"Tool response timed out in {sandbox.name}")
                    for key, mask in ready:
                        if mask == selectors.EVENT_WRITE:
                            request = request[os.write(key.fd, request):]
                            if not request:
                                selector.unregister(key.fileobj)
                        else:
                            chunk = os.read(key.fd, 65536)
                            if not chunk:
                                raise RuntimeError(f"Tool process vanished in {sandbox.name}")
                            response.extend(chunk)
        except (OSError, RuntimeError):
            if proc.poll() is None:
                proc.kill()
            raise
        result = json.loads(response)
        if "resource_sample" in result:
            sandbox.resource_sample = (time.monotonic_ns(), result["resource_sample"])
        return Reply(result["status"], result.get("value"))

    def execute(self, agent, operation):
        sandbox = self.sandboxes[agent]
        if operation.name in {"mem_get", "mem_put", "mem_query"}:
            return self._memory(sandbox.identity, operation)
        if operation.name in {"repo_publish", "repo_sync"}:
            return self._revision(sandbox, operation)
        if operation.name == "checkpoint":
            tag = self.label + ":checkpoint-" + uuid4().hex
            self._docker("commit", sandbox.name, tag)
            old_tag = self.checkpoints.get(agent)
            self.checkpoints[agent] = (tag, sandbox.revisions.copy())
            if old_tag:
                self._docker("image", "rm", old_tag[0])
            return Reply()
        if operation.name == "resume":
            tag, revisions = self.checkpoints[agent]
            self.sandbox_destroy(agent)
            self._start(sandbox.identity, revisions.copy(), tag)
            return Reply()
        return self._worker(sandbox, operation)

    def _revision(self, sandbox, operation):
        repo = operation.args["repo"]
        with self.lock:
            base = sandbox.revisions[repo]
            head = self.revisions[repo]
            if operation.name == "repo_publish":
                if base != head:
                    return Reply("conflict")
                reply = self._worker(sandbox, Operation("repo_export", {"repo": repo, "base": base}))
                if reply.status != "ok":
                    return reply
                revision = reply.value["revision"]
                with tempfile.NamedTemporaryFile(dir=self.root) as file:
                    file.write(base64.b64decode(reply.value["bundle"], validate=True))
                    file.flush()
                    self._git(self.bare[repo], "fetch", file.name, "HEAD")
                self._git(self.bare[repo], "update-ref", "refs/heads/fleet-head", revision)
                self.revisions[repo] = sandbox.revisions[repo] = revision
                return Reply(value=revision)
            revision = operation.args.get("revision", "head")
            revision = head if revision == "head" else revision
            if revision == base:
                return Reply(value=base)
            if not re.fullmatch(r"[0-9a-f]{40}", revision):
                return Reply("error", "Repository sync requires head or a commit SHA")
            with tempfile.TemporaryDirectory(dir=self.root) as directory:
                filename = Path(directory) / "sync.bundle"
                ref = "refs/fleet/sync"
                self._git(self.bare[repo], "update-ref", ref, revision)
                try:
                    self._git(self.bare[repo], "bundle", "create", str(filename), ref, f"^{base}")
                finally:
                    self._git(self.bare[repo], "update-ref", "-d", ref)
                reply = self._worker(sandbox, Operation(
                    "repo_import", {"repo": repo, "revision": revision, "ref": ref,
                                    "bundle": base64.b64encode(filename.read_bytes()).decode()},
                ))
            if reply.status == "ok":
                sandbox.revisions[repo] = revision
            return reply

    def _memory(self, identity, operation):
        name, args = operation.name, operation.args
        scopes = (identity.team, identity.employee)
        with self.pool.connection() as conn:
            if name == "mem_query":
                result = conn.execute(f"SELECT key,version FROM memory WHERE {ALLOWED} AND tags @> %s::text[] ORDER BY key",
                                      (*scopes, args["tags"]))
                return Reply(value=[{"key": key, "version": version} for key, version in result])
            key = args["key"]
            if name == "mem_get":
                row = conn.execute(f"SELECT {ALLOWED},version,value FROM memory WHERE key=%s",
                                   (*scopes, key)).fetchone()
                if row is None:
                    return Reply("missing")
                allowed, version, value = row
                return Reply(value={"version": version, "value": value}) if allowed else Reply("denied")
            # The transaction locks key creation as well as updates, so concurrent
            # writers to a previously missing key obey the same CAS contract.
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (key,))
            row = conn.execute(f"SELECT {ALLOWED},version,scope FROM memory WHERE key=%s",
                               (*scopes, key)).fetchone()
            scope = args["scope"]
            if scope not in {"org", "team", "employee"}:
                return Reply("error", "Unknown memory scope")
            if row and (not row[0] or scope != row[2]):
                return Reply("denied")
            version = row[1] if row else 0
            if version != args["expect_version"]:
                return Reply("conflict")
            owner = "" if scope == "org" else getattr(identity, scope)
            conn.execute(
                "INSERT INTO memory VALUES (%s,%s,%s,%s,%s::jsonb,%s) "
                "ON CONFLICT (key) DO UPDATE SET version=excluded.version,value=excluded.value,tags=excluded.tags",
                (key, scope, owner, version + 1, json.dumps(args["value"]), args.get("tags", [])),
            )
            return Reply(value={"version": version + 1, "value": args["value"]})

    def configuration(self):
        hardware = json.loads(self._docker("info", "--format",
            '{"cpus":{{.NCPU}},"memory_bytes":{{.MemTotal}},"architecture":{{json .Architecture}},'
            '"storage_driver":{{json .Driver}},"engine_version":{{json .ServerVersion}}}'))
        return {
            "adapter": "conventional",
            "hardware": hardware,
            "tool_image_id": self._docker("image", "inspect", "--format", "{{.Id}}", self.tool_image),
            "postgres_image_id": self._docker("image", "inspect", "--format", "{{.Id}}", self.postgres_image),
            "source_sha256": {file: hashlib.sha256(Path(__file__).with_name(file).read_bytes()).hexdigest()
                              for file in ("fleet_adapter.py", "fleet_conventional.py", "fleet_worker.py",
                                           "fleet_runner.py", "fleet_score.py", "telemetry.py")},
        }

    def stats(self):
        sampled = {}
        now = time.monotonic_ns()
        for agent, sandbox in self.sandboxes.copy().items():
            snapshot = sandbox.resource_sample
            if snapshot is not None:
                received, data = snapshot
                sampled[agent] = {"age_ns": now - received, **data}
        return {"method": "worker cgroup samples", "sandboxes": sampled,
                "database_telemetry": "unavailable"}

    def close(self):
        try:
            if self.pool:
                self.pool.close()
            containers = self._docker("ps", "-aq", "--filter", f"label={self.label}").splitlines()
            if containers:
                self._docker("rm", "-f", "-v", *containers)
            if self.network_created:
                self._docker("network", "rm", self.label)
            images = [*(tag for tag, _ in self.checkpoints.values()), *self.platform_images.values()]
            if images:
                self._docker("image", "rm", *images)
        finally:
            self.work.cleanup()
