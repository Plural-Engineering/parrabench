"""Record tool events and cap Bash time using the benchmark worker deadline."""
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
import time

EVENTS = {
    "PreToolUse": "tool_start",
    "PostToolUse": "tool_complete",
    "PostToolUseFailure": "tool_failed",
    "PermissionDenied": "tool_denied",
}
TOOLS = {"Bash", "Edit", "Glob", "Grep", "Read", "Write"}


def main():
    log_path = os.environ.get("BENCHMARK_WORKER_LIFECYCLE")
    if not log_path:
        return 0

    payload = json.load(sys.stdin)
    event = payload.get("hook_event_name")
    tool = payload.get("tool_name")
    call = payload.get("tool_use_id")
    now = time.monotonic()
    if event not in EVENTS or tool not in TOOLS or not isinstance(call, str):
        return 0

    with Path(log_path).open("a") as log:
        log.write(json.dumps({
            "event": EVENTS[event],
            "tool": tool,
            "call": sha256(call.encode()).hexdigest()[:16],
            "monotonic": now,
        }) + "\n")

    if event == "PreToolUse" and tool == "Bash":
        deadline = float(os.environ["BENCHMARK_WORKER_DEADLINE"])
        # Reserve time for the CLI to deliver the tool result and finish the turn.
        budget = int((deadline - now) * 1000) - 5000
        decision = {"hookEventName": event}
        if budget <= 0:
            decision.update(permissionDecision="deny",
                            permissionDecisionReason="Worker deadline is imminent.")
        else:
            tool_input = payload["tool_input"]
            default = int(os.environ["BASH_DEFAULT_TIMEOUT_MS"])
            maximum = int(os.environ["BASH_MAX_TIMEOUT_MS"])
            timeout = max(1, min(tool_input.get("timeout", default), maximum, budget))
            # The existing Claude permission checks still apply to the updated input.
            decision["updatedInput"] = {**tool_input, "timeout": timeout}
        print(json.dumps({"hookSpecificOutput": decision}))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, KeyError, ValueError, TypeError):
        # Hook input includes commands and tool results. Never echo it on failure.
        print("Benchmark tool lifecycle hook failed.", file=sys.stderr)
        sys.exit(2)
