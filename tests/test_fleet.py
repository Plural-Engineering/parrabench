import asyncio
import unittest

from fleet_controls import NullAdapter
from fleet_runner import instantiate, recompute, replay, schedule
from fleet_score import NS, score
from fleet_sweep import bracket
from fleet_verify import fixture


class FleetTest(unittest.TestCase):
    def test_open_loop_schedule_is_reproducible(self):
        first = list(schedule(7, 10, 2))
        self.assertEqual(first, list(schedule(7, 10, 2)))
        self.assertNotEqual(first, list(schedule(8, 10, 2)))
        self.assertTrue(all(0 <= time < 2 * NS for time in first))

    def test_operation_intent_and_oracle_are_separate(self):
        step, = instantiate([{"id": "put", "args": {"key": "${task}/key"},
                              "expect": {"value": {"version": 1}}}], {"task": "44"})
        self.assertEqual(step["args"], {"key": "44/key"})
        self.assertEqual(len(step["expect"]["sha256"]), 64)
        self.assertNotIn("value", step["expect"])

    def test_recompute_uses_scheduled_latency_and_raw_reply_hash(self):
        plan = fixture()
        adapter = NullAdapter()
        adapter.org_setup([], plan["memory_seed"], plan)
        try:
            evidence = asyncio.run(replay(adapter, plan, fleet=1, seed=1, scenario="steady",
                                          warmup=0, duration=.15, rate=5))
        finally:
            adapter.close()
        good = recompute(evidence)
        self.assertTrue(good["passed"])
        for row in evidence["events"]:
            if row["operation"] == "read":
                row["sent_ns"] = row["scheduled_ns"] + 60_000_000
                row["completed_ns"] = row["sent_ns"] + 1_000_000
                row["reply_hash"] = "wrong"
                row["verdict"] = "ok"
        bad = recompute(evidence)
        self.assertFalse(bad["gates"]["correct"])
        self.assertFalse(bad["gates"]["fast shared reads"])
        self.assertEqual(bad["operations"]["read"]["p99_ns"], 61_000_000)

    def test_sweep_brackets_failure_and_distinguishes_a_ceiling(self):
        tried = []

        def trial(size):
            tried.append(size)
            return size < 7

        self.assertEqual(bracket(trial, 30), {"largest_passing": 6, "smallest_failing": 7})
        self.assertEqual(tried, [1, 2, 4, 8, 6, 7])
        self.assertEqual(bracket(lambda _: True, 3), {"largest_passing": 3, "smallest_failing": None})

    def test_empty_windows_cannot_pass(self):
        result = score({"start_ns": 0, "end_ns": NS}, [], [])
        self.assertFalse(result["passed"])
        self.assertEqual(set(result["missing_reads"]), {"read", "mem_get", "search"})
