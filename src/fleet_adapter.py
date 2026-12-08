"""Platform contract for operation-driven fleet replay."""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol


@dataclass(frozen=True)
class RepositoryInput:
    key: str
    bundle: Path
    revision: str


@dataclass(frozen=True)
class Identity:
    agent: str
    employee: str
    team: str


@dataclass(frozen=True)
class Reply:
    status: str = "ok"
    value: Any = None
    # Durations use the adapter clock. They can be compared without synchronizing
    # wall clocks between the load generator and the platform.
    queue_ns: int = 0


@dataclass(frozen=True)
class Operation:
    name: str
    args: dict = field(default_factory=dict)


class FleetAdapter(Protocol):
    """One organization per adapter instance.

    The caller owns the oracle and sends only operation arguments. The adapter
    must handle concurrent calls on separate agents and concurrent CAS on the
    same key. Calls on an individual agent are serialized by the runner.
    """

    def org_setup(self, repositories: list[RepositoryInput], memory_seed: list[dict], policy: dict) -> None:
        """Load bundle revisions and seed scoped, versioned memory."""

    def sandbox_create(self, identity: Identity, views: dict[str, str]) -> Reply:
        """Create a sandbox. Views select a commit or the current head."""

    def sandbox_destroy(self, agent: str) -> Reply:
        """Remove the sandbox and its private workspace."""

    def execute(self, agent: str, operation: Operation) -> Reply:
        """Execute a tool, memory, repository or checkpoint operation.

        Tool operations are read, stat, list, search, write, apply_patch and exec.
        Memory operations are mem_put, mem_get and mem_query. A missing key
        returns missing, unauthorized access returns denied, and a mismatching
        compare-and-set returns conflict. A new key starts at version 1.
        Memory values and versions are returned together.

        Repository operations are repo_publish and repo_sync. A pinned view
        remains fixed until it explicitly syncs. Checkpoint and resume preserve
        the agent's identity, private workspace and pinned views.
        """

    def stats(self) -> dict:
        """Return resource and queue samples for the platform."""

    def close(self) -> None:
        """Release all resources owned by this organization."""
