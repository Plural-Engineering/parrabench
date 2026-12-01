import gzip
from contextlib import redirect_stdout
from email.message import Message
from http.client import HTTPConnection
from io import StringIO
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import tarfile
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from unittest.mock import MagicMock, patch

from benchmark import Benchmark, codex_secrets, environment, launch_cli, main, scan_recording
from compare import (CLAUDE_FIRST_RECORDING, CLAUDE_FIRST_SERIAL_REPAIR, load, scores, show,
                     slowdown_seconds, use_solo_baseline)
from replay import classify_recording, oom_scopes, read_result, recorded_timeout_stream, sweep, timeout_diverged
from record_proxy import ProxyServer, verify_capture_count


def result(n, seconds, **changes):
    return {
        "recording_sha256": "a" * 64, "recording_origin": "in-image", "replay_image": "sha256:" + "b" * 64,
        "host": {"machine": "pilot", "vcpu": 4, "memory_bytes": 8 * 2**30,
                 "architecture": "arm64", "kernel": "Linux", "storage": "SSD", "runtime": "Docker",
                 "emulated": False},
        "copies": n, "wall_seconds_p50": seconds, "wall_seconds_max": seconds,
        "batch_wall_seconds": seconds, "all_landing_trees_reproduced": True,
        "all_replays_matched": True, "oom_killed": False, **changes,
    }


def render(rows, prices=None, price_date=None):
    with redirect_stdout(StringIO()) as output:
        show(rows, {"pilot": 0.5} if prices is None else prices, price_date)
    return output.getvalue()


def reference_result(n, seconds, **changes):
    row = result(n, seconds, **changes)
    row["host"]["machine"] = "c7g.xlarge"
    return row


class ComparisonTest(unittest.TestCase):
    def assert_refused(self, rows, message):
        with TemporaryDirectory() as directory:
            paths = []
            for i, row in enumerate(rows):
                path = Path(directory) / f"{i}.json"
                path.write_text(json.dumps(row))
                paths.append(path)
            with self.assertRaisesRegex(ValueError, message):
                load(paths)

    def test_refuses_emulation(self):
        row = result(1, 10)
        row["host"]["emulated"] = True
        self.assert_refused([row], "emulated replay")

    def test_refuses_incomplete_host(self):
        row = result(1, 10)
        del row["host"]["storage"]
        self.assert_refused([row], "incomplete host profile")

    def test_refuses_different_recording_digest(self):
        row = result(1, 10)
        self.assert_refused([row, reference_result(1, 10, recording_sha256="c" * 64)],
                            "different recording")

    def test_refuses_sweep_metadata_from_another_digest(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "n-1" / "result.json"
            path.parent.mkdir()
            row = result(1, 10)
            path.write_text(json.dumps(row))
            metadata = {key: row[key] for key in ("recording_sha256", "replay_image")}
            for field, digest in (("recording_sha256", "c" * 64),
                                  ("replay_image", "sha256:" + "c" * 64)):
                with self.subTest(field=field):
                    (root / "sweep.json").write_text(json.dumps({
                        **metadata, field: digest, "stop_reason": "budget",
                    }))
                    with self.assertRaisesRegex(ValueError, r"sweep\.json: different recording"):
                        load([path])

    def test_ratio_requires_eligible_reference(self):
        measured = [result(1, 5), result(2, 11)]
        reference_failure = reference_result(2, 21)
        for reference in (
            [],
            [reference_result(1, 10, timed_out_copies=1, timeout_mismatch_copies=0), reference_failure],
            [reference_result(1, 10)],
        ):
            with self.subTest(reference=reference):
                table = render([*measured, *reference])
                self.assertIn("| pilot | 720 | unavailable | 180 | unavailable | measured |", table)
                self.assertNotIn("1.00×", table)

    def test_two_completed_references_leave_ratios_unavailable(self):
        first = [reference_result(1, 10), reference_result(2, 21)]
        second = [reference_result(1, 12), reference_result(2, 25)]
        for row in second:
            row["host"]["kernel"] = "Linux 6.12"
        candidate = [result(1, 5), result(2, 11)]
        for reference in (first, second):
            self.assertIn("1.00×", render([*candidate, *reference]))
        table = render([*candidate, *first, *second])
        self.assertIn("| pilot | 720 | unavailable | 180 | unavailable | measured |", table)
        self.assertNotIn("1.00×", table)

    def test_swarms_per_hour_are_relative_to_fixed_reference(self):
        table = render([reference_result(1, 60), reference_result(2, 121),
                        result(1, 30), result(2, 45), result(3, 61)],
                       {"pilot": 0.8}, "2026-12-01")
        self.assertIn("| c7g.xlarge | 60 | 1.00× | 15 | unavailable | measured |", table)
        self.assertIn("| pilot | 160 | 2.67× | 40 | 0.005 | measured |", table)
        self.assertIn("On-demand prices checked 2026-12-01", table)

    def test_budget_stopped_sweep_shows_lower_bound(self):
        table = render([reference_result(1, 60), reference_result(2, 121),
                        result(1, 30), result(2, 45, sweep_stop="budget")])
        self.assertIn("| pilot | ≥160 | ≥2.67× | ≥40 | unavailable | "
                      "lower bound (stopped at N=2, budget) |", table)

    def test_refuses_malformed_digests(self):
        for field, malformed in (("recording_sha256", "g" * 64),
                                 ("replay_image", "sha256:" + "g" * 64)):
            with self.subTest(field=field):
                self.assert_refused([result(1, 10, **{field: malformed})], "missing recording or image digest")

    def test_slowdown_stops_capacity_even_if_a_later_row_passes(self):
        table = render([result(1, 10), result(2, 20), result(4, 21), result(8, 19)])
        self.assertIn("| pilot | 4 | 21 | 21 |", table)
        self.assertIn("| 2.1 |", table)
        self.assertIn("| pilot | 4 | arm64 | 2 | 4 | 4 | cpu (>2× wall time) |", table)

    def test_serial_timeout_does_not_hide_threefold_slowdown(self):
        baseline = self.serial_repair_result((550, 420))
        batch = self.serial_repair_result((810, 420), (780, 420))
        table = render([baseline, batch])
        self.assertIn("| pilot | 4 | arm64 | excluded | unavailable | 2 | cpu (>2× wall time) |", table)
        self.assertIn("| pilot | 2 | 795 | 810 |", table)
        self.assertIn("matched, fidelity-only (contains 420 s recorded wait)", table)

    def test_subtracts_each_replays_own_serial_repair_duration(self):
        baseline = self.serial_repair_result((550, 420))
        batch = self.serial_repair_result((750, 420), (490, 100))
        _, slowdown, cause = list(scores([baseline, batch]))[1]
        self.assertEqual(slowdown, 3)
        self.assertEqual(cause, "cpu (>2× wall time)")

    @staticmethod
    def serial_repair_result(*copies):
        wall_times = [wall for wall, _ in copies]
        return result(len(copies), max(wall_times), wall_seconds_p50=median(wall_times),
                      recording_sha256=CLAUDE_FIRST_RECORDING,
                      attempts={CLAUDE_FIRST_SERIAL_REPAIR: 124},
                      timed_out_copies=len(copies), timeout_mismatch_copies=0,
                      copy_timings=[{"wall_seconds": wall,
                                     "stream_seconds": {CLAUDE_FIRST_SERIAL_REPAIR: duration}}
                                    for wall, duration in copies])

    def test_oom_stops_capacity_even_if_landing_trees_match(self):
        table = render([result(1, 10), result(2, 15, oom_killed=True, host_oom_copies=1)])
        self.assertIn("| pilot | 4 | arm64 | 1 | 2 | 2 | memory |", table)

    def test_partial_timeout_and_divergent_replays_fail(self):
        for change, cause in (
            ({"all_replays_matched": False}, "replay mismatch"),
            ({"completed_copies": 1}, "incomplete"),
            ({"timed_out_copies": 1}, "timeout"),
            ({"all_landing_trees_reproduced": False}, "tree mismatch"),
        ):
            with self.subTest(cause=cause):
                table = render([result(1, 10), result(2, 15, **change), result(4, 19)])
                capacity = "excluded | unavailable" if change.get("timed_out_copies") else "1 | 2"
                self.assertIn(f"| pilot | 4 | arm64 | {capacity} | 2 | {cause} |", table)

    def test_per_copy_cap_invalidates_capacity(self):
        table = render([result(1, 10), result(2, 15, oom_killed=True, container_oom_copies=1)])
        self.assertIn("| invalid | unavailable | 2 | invalid: per-copy memory cap |", table)

    def test_mixed_images_are_refused(self):
        with TemporaryDirectory() as directory:
            paths = [Path(directory) / f"{i}.json" for i in range(2)]
            paths[0].write_text(json.dumps(result(1, 10)))
            paths[1].write_text(json.dumps(result(2, 16, replay_image="sha256:" + "c" * 64)))
            with self.assertRaisesRegex(ValueError, "different recording or replay image"):
                load(paths)

    def test_cross_os_results_are_excluded_from_capacity(self):
        table = render([result(1, 10, recording_origin="cross-OS baseline")])
        self.assertIn("cross-OS baseline", table)
        self.assertIn("| excluded |", table)

    def test_any_historical_batch_excludes_host_from_hardware_scoring(self):
        table = render([result(1, 10), result(2, 21, recording_origin="cross-OS baseline")])
        self.assertIn("| pilot (cross-OS baseline) | unavailable | unavailable | unavailable | "
                      "unavailable | excluded |", table)

    def test_reproduced_timeout_excludes_unrelated_recording_from_capacity(self):
        table = render([result(1, 10), result(2, 15, timed_out_copies=2, timeout_mismatch_copies=0)])
        self.assertIn("matched, fidelity-only", table)
        self.assertIn("| pilot | 4 | arm64 | excluded | unavailable | — | none reached |", table)

    def test_solo_replay_requires_every_copy_to_match_call_counts(self):
        solo = result(1, 10, all_replays_matched=False,
                      tests={"passed": 1}, landings=[], evaluations={}, attempts={"worker": 0},
                      model_call_diagnostics={"worker": {"expected": 1, "served": 1}})
        multiple = {**solo, "copies": 2, "wall_seconds_max": 12}
        with TemporaryDirectory() as directory:
            root = Path(directory)
            baseline = root / "solo.json"
            baseline.write_text(json.dumps(solo))
            paths = [baseline, root / "result.json"]
            for i in range(1, 3):
                copy = root / f"copy-{i:03}" / "result.json"
                copy.parent.mkdir()
                copy.write_text(json.dumps(solo))
            table = render(use_solo_baseline(paths, [solo, multiple], baseline, solo))
            self.assertEqual(table.count("| smoke match |"), 2)
            self.assertIn("| excluded |", table)

            copy.write_text(json.dumps({**solo, "model_call_diagnostics": {
                "worker": {"expected": 1, "served": 0, "missing": 1}}}))
            table = render(use_solo_baseline(paths, [solo, multiple], baseline, solo))
            self.assertEqual(table.count("| smoke match |"), 1)
            self.assertIn("| call mismatch |", table)

    def test_solo_baseline_guards(self):
        solo = result(1, 10, tests={"passed": 1}, landings=[], attempts={"worker": 0},
                      model_call_diagnostics={"worker": {"expected": 1, "served": 1}})
        with TemporaryDirectory() as directory:
            path = Path(directory) / "result.json"
            for changes, message in (
                ({"copies": 2}, "completed N=1"),
                ({"oom_killed": True}, "without an OOM or timeout"),
                ({"timed_out_copies": 1}, "without an OOM or timeout"),
                ({"model_call_diagnostics": {"worker": {"expected": 1, "served": 0, "missing": 1}}},
                 "missing, extra, rejected or undelivered"),
            ):
                with self.subTest(changes=changes):
                    baseline = {**solo, **changes}
                    path.write_text(json.dumps(baseline))
                    with self.assertRaisesRegex(ValueError, message):
                        use_solo_baseline([path], [solo], path, baseline)
            path.write_text(json.dumps(solo))
            other = {**solo, "host": {**solo["host"], "machine": "other"}}
            with self.assertRaisesRegex(ValueError, "reference host"):
                use_solo_baseline([path], [other], path, solo)


class SweepTest(unittest.TestCase):
    def run_fixture(self, measured, raw_result_on_timeout=None, **kwargs):
        attempted = []

        def replay_batch(command, **options):
            copies = int(command[command.index("--copies") + 1])
            attempted.append(copies)
            if copies not in measured:
                return subprocess.CompletedProcess(command, 1)
            output = Path(command[-1])
            row = measured[copies]
            result_file = row if row is not None else raw_result_on_timeout
            if result_file is not None:
                output.mkdir()
                (output / "result.json").write_text(json.dumps(result_file))
            if row is None:
                raise subprocess.TimeoutExpired(command, options["timeout"])
            return subprocess.CompletedProcess(command, 0)

        with (TemporaryDirectory() as directory,
              patch("replay.subprocess.run", side_effect=replay_batch),
              patch("replay.docker", return_value=subprocess.CompletedProcess([], 0, stdout="leftover")) as docker):
            root = Path(directory)
            output = root / "results"
            status = sweep(root / "bundle", output, **kwargs)
            rows = load(sorted(output.glob("n-*/result.json")))
        return attempted, status, rows, docker

    def test_sweep_stops_at_first_failing_score(self):
        attempted, status, _, _ = self.run_fixture({1: result(1, 10), 2: result(2, 21)})
        self.assertEqual(attempted, [1, 2])
        self.assertEqual(status, 0)

    def test_sweep_bisects_between_largest_pass_and_first_failure(self):
        measured = {n: result(n, 21 if n >= 7 else 10) for n in (1, 2, 4, 8, 6, 7)}
        attempted, status, rows, _ = self.run_fixture(measured)
        self.assertEqual(attempted, [1, 2, 4, 8, 6, 7])
        self.assertEqual(status, 0)
        self.assertIn("| pilot | 4 | arm64 | 6 | 12 | 7 | cpu (>2× wall time) |", render(rows))

    def test_budget_timeout_keeps_completed_rows_and_removes_batch_containers(self):
        attempted, status, rows, docker = self.run_fixture({1: result(1, 10), 2: None}, seconds=30)
        self.assertEqual(attempted, [1, 2])
        self.assertEqual(status, 0)
        self.assertEqual([row["copies"] for row in rows], [1])
        self.assertIn("lower bound (stopped at N=1, budget)", render(rows))
        self.assertTrue(docker.call_args_list[0].args[-1].startswith("label=swarm.benchmark.batch="))
        docker.assert_called_with("rm", "-f", "leftover", capture=True)

    def test_budget_killed_single_leaves_no_raw_result_for_scoring(self):
        attempted, status, rows, _ = self.run_fixture(
            {1: None}, raw_result_on_timeout={"attempts": {"worker": 0}}, seconds=30,
        )
        self.assertEqual(attempted, [1])
        self.assertEqual(status, 1)
        self.assertEqual(rows, [])


class ArtifactTest(unittest.TestCase):
    def test_credential_scan_refuses_symlink(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            bundle = root / "bundle"
            bundle.mkdir()
            with tarfile.open(bundle / "base.tar", "w"):
                pass
            outside = root / "outside"
            outside.write_text("a clean file outside the bundle")
            (bundle / "link").symlink_to(outside)
            with self.assertRaisesRegex(ValueError, "Unexpected file type"):
                scan_recording(bundle, {}, [b"fixture-token"])

    def test_recording_origin_requires_all_provenance_fields(self):
        manifest = {"platform": "Linux", "record_image": "sha256:" + "a" * 64,
                    "network_mode": "internal-recorder", "credential_scan": "exact-bytes-v1"}
        self.assertEqual(classify_recording(manifest), "in-image")
        for key in manifest:
            with self.subTest(missing=key):
                self.assertEqual(classify_recording({k: v for k, v in manifest.items() if k != key}),
                                 "cross-OS baseline")
    def test_result_symlink_refused(self):
        with TemporaryDirectory() as directory:
            target = Path(directory) / "target.json"
            target.write_text("{}")
            link = target.with_name("result.json")
            link.symlink_to(target)
            with self.assertRaisesRegex(ValueError, "regular result file"):
                read_result(link)

    def test_recorded_timeout_matches_and_new_or_missing_timeout_diverges(self):
        manifest = {"attempts": {"expected": 124, "other": 0},
                    "evaluations": {"final": {"build": 0, "tests": 0}}}
        self.assertFalse(timeout_diverged({"status": 0, "result": manifest}, manifest))
        for attempts in ({"expected": 124, "other": 124}, {"expected": 0, "other": 0}):
            with self.subTest(attempts=attempts):
                copy = {"status": 0, "result": {**manifest, "attempts": attempts}}
                self.assertTrue(timeout_diverged(copy, manifest))
        evaluation_timeout = {"final": {"build": 0, "tests": 124}}
        copy = {"status": 0, "result": {**manifest, "evaluations": evaluation_timeout}}
        self.assertTrue(timeout_diverged(copy, manifest))
        self.assertTrue(timeout_diverged({"status": 124, "result": manifest}, manifest))

    def test_only_single_timed_out_agent_becomes_the_adjustment_stream(self):
        manifest = {"attempts": {"worker-repair": 124, "other": 0},
                    "evaluations": {"final": {"tests": 124}}}
        row = result(1, 25, recorded_timeout_stream=recorded_timeout_stream(manifest),
                     copy_timings=[{"wall_seconds": 25, "stream_seconds": {"worker-repair": 15}}])
        self.assertEqual(row["recorded_timeout_stream"], "worker-repair")
        self.assertEqual(slowdown_seconds(row), 10)
        self.assertIsNone(recorded_timeout_stream({**manifest, "attempts": {"other": 0}}))
        multiple = {**manifest, "attempts": {"worker-repair": 124, "other": 124}}
        self.assertIsNone(recorded_timeout_stream(multiple))

    def test_scan_detects_refresh_token_inside_compressed_response(self):
        with TemporaryDirectory() as directory:
            bundle = Path(directory)
            with tarfile.open(bundle / "base.tar", "w"):
                pass
            secrets = list(codex_secrets({"tokens": {"refresh_token": "fixture-refresh-token"}}))
            (bundle / "capture.metadata.json").write_text('{"content_encoding": "gzip"}')
            response = bundle / "capture.response.body"
            response.write_bytes(gzip.compress(b"clean"))
            scan_recording(bundle, {}, secrets)
            response.write_bytes(gzip.compress(b"before fixture-refresh-token after"))
            with self.assertRaisesRegex(ValueError, "credential bytes"):
                scan_recording(bundle, {}, secrets)

    def test_scan_detects_raw_oauth_token_in_request_body(self):
        with TemporaryDirectory() as directory:
            bundle = Path(directory)
            with tarfile.open(bundle / "base.tar", "w"):
                pass
            (bundle / "capture.metadata.json").write_text('{"request_encoding": "identity"}')
            (bundle / "capture.request.body").write_bytes(b'{"text":"fixture-oauth-token"}')
            with self.assertRaisesRegex(ValueError, "credential bytes"):
                scan_recording(bundle, {}, [b"fixture-oauth-token"])

    def test_worker_rejects_provider_token_at_startup(self):
        with patch.dict(os.environ, {"CLAUDE_CODE_OAUTH_TOKEN": "fixture-oauth-token"}):
            with self.assertRaisesRegex(ValueError, "only to the recorder relay"):
                main()
            self.assertNotIn("CLAUDE_CODE_OAUTH_TOKEN", os.environ)
            self.assertNotIn("CLAUDE_CODE_OAUTH_TOKEN", environment(Path.cwd()))

    def test_worker_cli_gets_only_dummy_oauth(self):
        with TemporaryDirectory() as directory, patch("benchmark.subprocess.Popen") as start:
            path = Path(directory)
            start.return_value.wait.return_value = 0
            with patch.dict(os.environ, {"CLAUDE_CODE_OAUTH_TOKEN": "fixture-real-oauth"}):
                launch_cli("claude", "record", "claude", "http://127.0.0.1", "prompt", path,
                           path / "out", path / "error", 1, True)
            env = start.call_args.kwargs["env"]
            self.assertIn("CLAUDE_CODE_OAUTH_TOKEN", env)
            self.assertNotIn("fixture-real-oauth", env.values())

    def test_kernel_oom_attribution(self):
        reports = (
            "oom-kill:constraint=CONSTRAINT_MEMCG,oom_memcg=/docker/cap,task_memcg=/docker/cap,task=worker\n"
            "oom-kill:constraint=CONSTRAINT_NONE,global_oom,task_memcg=/docker/global,task=worker\n"
            "oom-kill:constraint=CONSTRAINT_MEMCG,oom_memcg=/docker,task_memcg=/docker/shared,task=worker"
        )
        with patch("replay.subprocess.run", return_value=subprocess.CompletedProcess([], 0, reports)):
            self.assertEqual(oom_scopes(["cap", "global", "shared", "unknown"], 0),
                             {"cap": {"container"}, "global": {"host"}, "shared": {"host"}})


class RecorderRelayTest(unittest.TestCase):
    def test_broker_count_requires_a_complete_capture_for_every_forward(self):
        with TemporaryDirectory() as directory:
            bundle = Path(directory)
            stream = bundle / "streams" / "worker"
            stream.mkdir(parents=True)
            files = [stream / f"001.{suffix}" for suffix in
                     ("metadata.json", "request.body", "response.body")]
            for file in files:
                file.touch()
            verify_capture_count(bundle, 1)
            with self.assertRaisesRegex(ValueError, "Forwarded model calls"):
                verify_capture_count(bundle, 2)
            files[-1].unlink()
            with self.assertRaisesRegex(ValueError, "complete captures"):
                verify_capture_count(bundle, 1)
    def test_replay_checks_sandbox_and_expected_recording_network(self):
        run = Benchmark.__new__(Benchmark)
        run.landings = run.conflicts = []
        run.tests = run.attempts = {}
        run.sandbox_mode = "danger-full-access"
        run.expected = {"landings": [], "conflicts": [], "tests": {}, "attempts": {},
                        "sandbox_mode": "workspace-write", "network_mode": "bridge"}
        run.divergences = []
        run.compare_recording()
        self.assertEqual({item["shape_difference"] for item in run.divergences},
                         {"sandbox_mode", "network_mode"})

    def test_only_allowlisted_requests_get_broker_credentials(self):
        response = MagicMock()
        response.status = 200
        response.headers = Message()
        response.headers["Content-Type"] = "application/json"
        response.headers["Set-Cookie"] = "fixture-private-cookie"
        response.read1.side_effect = [b'{"ok":true}', b""]
        with TemporaryDirectory() as broker_dir, \
                patch.dict(os.environ, {"BENCHMARK_RELAY_KEY": "fixture-key"}), \
                patch("record_proxy.http.client.HTTPSConnection") as connect, \
                ProxyServer(0, "chatgpt.com", None, credentials={"Authorization": "Bearer broker-token"},
                            forwarded_calls=Path(broker_dir) / "calls") as relay:
            upstream = connect.return_value
            upstream.getresponse.return_value.__enter__.return_value = response
            thread = Thread(target=relay.serve_forever, daemon=True)
            thread.start()
            try:
                with TemporaryDirectory() as directory, ProxyServer(
                    0, "chatgpt.com", Path(directory), f"127.0.0.1:{relay.server_port}",
                ) as capture:
                    worker = Thread(target=capture.serve_forever, daemon=True)
                    worker.start()
                    client = HTTPConnection("127.0.0.1", capture.server_port, timeout=2)
                    try:
                        client.request("POST", "/backend-api/codex/responses", b"{}",
                                       {"Authorization": "Bearer worker-placeholder",
                                        "Cookie": "worker-cookie"})
                        with client.getresponse() as result:
                            self.assertEqual(result.status, 200)
                            self.assertIsNone(result.getheader("Set-Cookie"))
                            self.assertEqual(result.read(), b'{"ok":true}')
                        self.assertTrue(list(Path(directory).glob("*.response.body")))
                    finally:
                        client.close()
                        capture.shutdown()
                        worker.join()
                client = HTTPConnection("127.0.0.1", relay.server_port, timeout=2)
                client.request("POST", "/backend-api/codex/responses", b"{}")
                self.assertEqual(client.getresponse().status, 403)
                client.close()
                client = HTTPConnection("127.0.0.1", relay.server_port, timeout=2)
                client.request("POST", "/wrong", b"{}", {"X-Benchmark-Relay": "fixture-key"})
                self.assertEqual(client.getresponse().status, 404)
                client.close()
                connect.assert_called_once_with("chatgpt.com", timeout=120)
                self.assertEqual((Path(broker_dir) / "calls").read_bytes(), b"1")
                headers = {name.lower(): value for name, value in
                           (call.args for call in upstream.putheader.call_args_list)}
                self.assertEqual(headers["authorization"], "Bearer broker-token")
                self.assertNotIn("cookie", headers)
                self.assertNotIn("x-benchmark-relay", headers)
            finally:
                relay.shutdown()
                thread.join()


if __name__ == "__main__":
    unittest.main()
