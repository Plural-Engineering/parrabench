"""Supervise one reviewed Claude recording, with the token inherited by environment."""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("image")
    args = parser.parse_args()

    token = os.environ.pop("CLAUDE_CODE_OAUTH_TOKEN", "")
    if not token:
        print("CLAUDE_CODE_OAUTH_TOKEN must be provided through the environment.", file=sys.stderr)
        return 2

    os.umask(0o077)
    args.output.mkdir(mode=0o700)
    env = {key: os.environ[key] for key in ("PATH", "HOME", "TMPDIR", "DOCKER_HOST", "DOCKER_CONTEXT")
           if key in os.environ}
    env.update(CLAUDE_CODE_OAUTH_TOKEN=token, BENCHMARK_IMAGE=args.image)
    command = ["/bin/sh", str(Path(__file__).with_name("record.sh").resolve()),
               "claude", str(args.bundle.resolve())]
    with (args.output / "supervisor.log").open("x", buffering=1) as log:
        status = 1
        try:
            with (args.output / "record.log").open("xb") as output:
                worker = subprocess.Popen(command, env=env, stdin=subprocess.DEVNULL,
                                          stdout=output, stderr=subprocess.STDOUT)
                started = time.monotonic()
                print(f"recording started pid={worker.pid}", file=log)
                while True:
                    try:
                        status = worker.wait(timeout=10)
                        break
                    except subprocess.TimeoutExpired:
                        print(f"heartbeat elapsed={int(time.monotonic() - started)}", file=log)
        except OSError:
            print("Recording launch failed.", file=log)
        except KeyboardInterrupt:
            status = 130
        finally:
            print(f"recording status={status}", file=log)
            (args.output / "exit-status").write_text(f"{status}\n")
    return status if status >= 0 else 128 - status


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, RuntimeError, ValueError):
        print("Recording supervisor could not initialize or store its status.", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        sys.exit(130)
