from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from benchmark import Benchmark, launch_cli
import claude_worker_hook
import record_claude_supervised
from tasks import WAVES


class WorkerDeadlineTest(unittest.TestCase):
    def test_v2_launch_uses_scoped_prompt_and_claude_settings(self):
        run = Benchmark.__new__(Benchmark)
        run.workload = WAVES
        run.benchmark_version = 2
        prompt = run.prompt("3678", "Integration tests rejected your change.")
        self.assertIn("run only PYTHONPATH=src python3 -m pytest tests/test_commands.py::test_help_param_priority",
                      prompt)
        self.assertIn("The integration evaluator runs the full suite.", prompt)
        with TemporaryDirectory() as directory, patch("benchmark.subprocess.Popen") as launch:
            root = Path(directory)
            launch.return_value.wait.return_value = 0
            self.assertEqual(launch_cli("claude", "record", "claude", "http://127.0.0.1",
                                        prompt, root, root / "worker.cli", root / "worker.stderr",
                                        24, True, run.benchmark_version), 0)
        args, kwargs = launch.call_args
        command = args[0]
        self.assertEqual(command[command.index("--setting-sources") + 1], "")
        self.assertEqual(command[-1], prompt)
        env = kwargs["env"]
        self.assertEqual(env["BASH_DEFAULT_TIMEOUT_MS"], "120000")
        self.assertEqual(env["BASH_MAX_TIMEOUT_MS"], "120000")
        self.assertEqual(env["CLAUDE_CODE_DISABLE_BACKGROUND_TASKS"], "1")

    def test_bash_timeout_only_decreases_and_denies_exhausted_budget(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "lifecycle.jsonl"
            for requested, deadline, expected in (
                (4_000, 30, 4_000),
                (600_000, 500, 120_000),
                (120_000, 30, 15_000),
                (120_000, 15, None),
                (120_000, 14, None),
            ):
                with self.subTest(requested=requested, deadline=deadline):
                    message = {"hook_event_name": "PreToolUse", "tool_name": "Bash",
                               "tool_use_id": "fixture", "tool_input": {
                                   "command": "echo sensitive-fixture", "timeout": requested}}
                    env = {"BENCHMARK_WORKER_LIFECYCLE": str(path),
                           "BENCHMARK_WORKER_DEADLINE": str(deadline),
                           "BASH_DEFAULT_TIMEOUT_MS": "120000",
                           "BASH_MAX_TIMEOUT_MS": "120000"}
                    with (patch.dict(os.environ, env), patch("time.monotonic", return_value=10),
                          patch("sys.stdin", StringIO(json.dumps(message))), redirect_stdout(StringIO()) as output):
                        self.assertEqual(claude_worker_hook.main(), 0)
                    decision = json.loads(output.getvalue())["hookSpecificOutput"]
                    if expected is None:
                        self.assertEqual(decision["permissionDecision"], "deny")
                        self.assertNotIn("updatedInput", decision)
                    else:
                        self.assertNotIn("permissionDecision", decision)
                        self.assertEqual(decision["updatedInput"], {
                            "command": message["tool_input"]["command"], "timeout": expected})
            self.assertNotIn("sensitive-fixture", path.read_text())

    def test_recording_supervisor_hands_token_only_to_child_environment(self):
        token = "private-recording-fixture"
        with TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "supervisor"
            argv = ["record_claude_supervised.py", str(root / "bundle"), str(output), "fixture-image"]
            with (patch("sys.argv", argv), patch.dict(os.environ, {"CLAUDE_CODE_OAUTH_TOKEN": token}),
                  patch("record_claude_supervised.subprocess.Popen") as launch):
                launch.return_value.pid = 123
                launch.return_value.wait.return_value = 7
                saved_umask = os.umask(0o077)
                try:
                    self.assertEqual(record_claude_supervised.main(), 7)
                finally:
                    os.umask(saved_umask)
            args, kwargs = launch.call_args
            self.assertNotIn(token, " ".join(args[0]))
            self.assertEqual(kwargs["env"]["CLAUDE_CODE_OAUTH_TOKEN"], token)
            self.assertEqual((output / "exit-status").read_text(), "7\n")
            for path in output.iterdir():
                self.assertNotIn(token, path.read_text())

    def test_supervisor_clears_parent_token_and_limits_child_environment(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            argv = ["record_claude_supervised.py", str(root / "bundle"), str(root / "output"), "fixture-image"]
            allowed = {"PATH": "/bin", "HOME": str(root), "TMPDIR": str(root),
                       "DOCKER_HOST": "unix:///fixture.sock", "DOCKER_CONTEXT": "fixture"}
            parent = {**allowed, "CLAUDE_CODE_OAUTH_TOKEN": "fixture-token", "UNRELATED": "private"}
            with (patch("sys.argv", argv), patch.dict(os.environ, parent, clear=True),
                  patch("record_claude_supervised.subprocess.Popen") as launch):
                def start(*args, **kwargs):
                    self.assertNotIn("CLAUDE_CODE_OAUTH_TOKEN", os.environ)
                    return worker

                worker = launch.return_value
                worker.wait.return_value = 0
                launch.side_effect = start
                saved_umask = os.umask(0o077)
                try:
                    self.assertEqual(record_claude_supervised.main(), 0)
                finally:
                    os.umask(saved_umask)
                self.assertNotIn("CLAUDE_CODE_OAUTH_TOKEN", os.environ)
            self.assertEqual(launch.call_args.kwargs["env"], {
                **allowed, "CLAUDE_CODE_OAUTH_TOKEN": "fixture-token", "BENCHMARK_IMAGE": "fixture-image"})
