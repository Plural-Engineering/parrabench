"""Persistent tool process inside a conventional sandbox."""

import base64
import fnmatch
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from telemetry import Telemetry


ROOT = Path("/work")


def inside(root, name):
    path = (root / name).resolve()
    if not path.is_relative_to(root):
        raise PermissionError(name)
    return path


def git(repo, *args, input=None):
    return subprocess.run(
        ["git", "-C", str(repo), *args], input=input, check=True,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=120,
    ).stdout


def tool(name, args):
    if name in {"repo_export", "repo_import"}:
        return bundle(name, args)
    repo = inside(ROOT, args["repo"])
    path = inside(repo, args.get("path", "."))
    if name == "read":
        data = path.read_bytes()
        return {"bytes": base64.b64encode(data).decode("ascii")}
    if name == "stat":
        return {"exists": path.exists()}
    if name == "list":
        return sorted(str(item.relative_to(repo)) for item in path.iterdir())
    if name == "search":
        files = git(repo, "ls-files", "-co", "--exclude-standard", "-z").split(b"\0")
        found = set()
        needle = args["needle"].encode()
        for item in filter(None, files):
            filename = item.decode("utf-8")
            candidate = inside(repo, filename)
            if fnmatch.fnmatchcase(filename, args.get("glob", "*")) and candidate.is_file():
                if needle in candidate.read_bytes():
                    found.add(filename)
        return sorted(found)
    if name == "write":
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(base64.b64decode(args["bytes"], validate=True) if "bytes" in args else args["data"].encode())
        return None
    if name == "apply_patch":
        options = ["--reverse"] if args.get("reverse") else []
        git(repo, "apply", *options, "-", input=args["patch"].encode())
        return None
    if name == "exec":
        stdin = args.get("stdin")
        completed = subprocess.run(args["argv"], cwd=repo, timeout=args.get("timeout", 120),
                                   input=stdin.encode() if stdin is not None else None, capture_output=True)
        return {"exit": completed.returncode, "stdout": completed.stdout.decode(errors="replace"),
                "stderr": completed.stderr.decode(errors="replace")}
    raise ValueError(f"Unknown tool operation: {name}")


def bundle(name, args):
    repo = inside(ROOT, args["repo"])
    with tempfile.TemporaryDirectory() as work:
        filename = Path(work) / "repo.bundle"
        if name == "repo_export":
            git(repo, "add", "-A")
            git(repo, "-c", "user.name=Parrabench", "-c", "user.email=fleet@localhost",
                "commit", "--allow-empty", "-qm", "Publish fleet changes")
            revision = git(repo, "rev-parse", "HEAD").decode().strip()
            git(repo, "bundle", "create", str(filename), "HEAD", f'^{args["base"]}')
            return {"revision": revision, "bundle": base64.b64encode(filename.read_bytes()).decode()}
        filename.write_bytes(base64.b64decode(args["bundle"], validate=True))
        revision = args["revision"]
        git(repo, "fetch", str(filename), args["ref"])
        git(repo, "merge", "--ff-only", "--autostash", revision)
        return revision


def main():
    telemetry = Telemetry()
    last_sample = 0
    for line in sys.stdin:
        request = json.loads(line)
        try:
            result = {"status": "ok", "value": tool(request["name"], request["args"])}
        except PermissionError:
            result = {"status": "denied"}
        except FileNotFoundError:
            result = {"status": "missing"}
        except (ValueError, OSError, subprocess.SubprocessError) as error:
            details = getattr(error, "stderr", None)
            result = {"status": "error", "value": details.decode(errors="replace") if details else str(error)}
        now = time.monotonic()
        if now - last_sample >= 1:
            telemetry.sample("periodic")
            result["resource_sample"] = telemetry.samples.pop()
            last_sample = now
        print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
