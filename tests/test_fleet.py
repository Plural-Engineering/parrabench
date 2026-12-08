import asyncio
import time
from threading import Barrier
import unittest
from unittest.mock import patch

from fleet_adapter import Reply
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
        plan = fixture(bound_seconds=0)
        adapter = NullAdapter()
        adapter.org_setup([], plan["memory_seed"], plan)
        try:
            evidence = asyncio.run(replay(adapter, plan, fleet=1, seed=1, scenario="steady",
                                          warmup=0, duration=.3, rate=0.000001))
        finally:
            adapter.close()
        good = recompute(evidence)
        self.assertTrue(good["passed"], good)
        self.assertEqual(good["checks"], {"private edits": 3, "fresh": 1})
        evidence["manifest"]["arrival_schedule_lag_ns"] = [2_000_000]
        delayed = recompute(evidence)
        self.assertFalse(delayed["measurement_valid"])
        self.assertFalse(delayed["passed"])
        self.assertTrue(all(delayed["gates"].values()))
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

    def test_dispatch_has_capacity_beyond_default_thread_pool_size(self):
        plan = fixture(checks=False)
        plan["steps"] = plan["steps"][:1]
        fleet = 40
        barrier = Barrier(fleet)

        class ConcurrentAdapter(NullAdapter):
            def execute(self, agent, operation):
                barrier.wait(timeout=1)
                return super().execute(agent, operation)

        adapter = ConcurrentAdapter()
        adapter.org_setup([], plan["memory_seed"], plan)
        try:
            with patch("fleet_runner.schedule", return_value=[0] * fleet):
                evidence = asyncio.run(replay(adapter, plan, fleet=fleet, seed=0, scenario="steady",
                                              warmup=0, duration=.4, rate=1))
        finally:
            adapter.close()
        self.assertEqual(len(evidence["events"]), fleet)
        self.assertTrue(all(row["status"] == "ok" for row in evidence["events"]))

    def test_sequential_steps_start_at_dependency_completion(self):
        plan = fixture(bound_seconds=0)
        next(step for step in plan["steps"] if step["id"] == "fresh-check")["fanout"] = True
        adapter = NullAdapter()
        adapter.org_setup([], plan["memory_seed"], plan)
        try:
            evidence = asyncio.run(replay(adapter, plan, fleet=1, seed=1, scenario="steady",
                                          warmup=0, duration=.4, rate=0.000001, fanout=3))
        finally:
            adapter.close()
        events = {event["step"]: event for event in evidence["events"]}
        self.assertEqual(events["employee-secret"]["scheduled_ns"], events["leak"]["completed_ns"])
        fanout = [event for name, event in events.items() if name.startswith("fresh-check-")]
        self.assertEqual(len({event["agent"] for event in fanout}), 3)
        self.assertEqual(recompute(evidence)["checks"]["fresh"], 3)

    def test_no_op_private_writes_fail_correctness(self):
        plan = fixture(bound_seconds=0)

        class MissingWrites(NullAdapter):
            def execute(self, agent, operation):
                if operation.name == "write":
                    return Reply()
                return super().execute(agent, operation)

        adapter = MissingWrites()
        adapter.org_setup([], plan["memory_seed"], plan)
        try:
            evidence = asyncio.run(replay(adapter, plan, fleet=1, seed=1, scenario="steady",
                                          warmup=0, duration=.4, rate=0.000001))
        finally:
            adapter.close()
        result = recompute(evidence)
        self.assertFalse(result["gates"]["correct"])
        self.assertEqual(result["failure_operations"]["correct"], ["read"])

    def test_scope_witnesses_are_sharded_and_excluded_from_latency(self):
        plan = fixture(bound_seconds=0)
        plan["agents_per_employee"] = 2
        adapter = NullAdapter()
        adapter.org_setup([], plan["memory_seed"], plan)
        try:
            with patch("fleet_runner.schedule", return_value=[0] * 4):
                evidence = asyncio.run(replay(adapter, plan, fleet=4, seed=0, scenario="steady",
                                              warmup=0, duration=.4, rate=1, fanout=2))
        finally:
            adapter.close()
        scope = [event for event in evidence["events"] if event["step"] == "employee-check"]
        self.assertEqual(evidence["manifest"]["probe_sandboxes"], 4)
        strangers = {row["agent"] for row in scope}
        self.assertEqual(len(strangers), 2)
        for agent in strangers:
            self.assertRegex(agent, r"^agent-[a-f0-9]{32}$")
            self.assertEqual(sum(row["agent"] == agent for row in scope), 2)
        checks = [event for event in evidence["events"]
                  if event["step"] in {"employee-check", "team-check", "leak"}]
        self.assertEqual(len(checks), 12)
        for event in checks:
            self.assertFalse(event["measure"])
            event["completed_ns"] += 9 * NS
            event["adapter_queue_ns"] += 9 * NS
        result = recompute(evidence)
        self.assertEqual(result["checks"]["private edits"], 12)
        self.assertLess(result["operations"]["mem_get"]["p99_ns"], NS)
        self.assertLess(result["queue_p99_ns"], NS)

    def test_visibility_polls_observe_delay_and_count_timeouts(self):
        plan = fixture(checks=False)
        plan["shared_reads"] = [{"finding_key": "findings/shared", "steps": []}]
        plan["steps"] += [
            {"id": "prepare", "operation": "write",
             "args": {"repo": "fixture/repo", "path": "publisher", "data": "ready"}},
            {"id": "publish", "operation": "mem_put",
             "args": {"key": "${finding_key}", "scope": "org", "value": "finding ${task}"},
             "expect": {"publishes_finding": True}},
            {"id": "consume", "operation": "mem_get", "actor": "peer", "after": "publish", "fanout": True,
             "args": {"key": "${finding_key}"},
             "expect": {"shared_finding": True, "ack": "publish", "bound_ns": 100_000_000, "visibility": True}},
        ]

        class DelayedFindings(NullAdapter):
            def __init__(self, delay):
                super().__init__()
                self.delay = delay
                self.writers = set()
                self.first_reads = Barrier(2)

            def execute(self, agent, operation):
                if operation.name == "write":
                    self.writers.add(agent)
                if operation.args.get("key") == "findings/shared":
                    if operation.name == "mem_put":
                        self.visible_at = time.monotonic() + self.delay
                    elif agent not in self.writers and time.monotonic() < self.visible_at:
                        return Reply("missing")
                    elif agent in self.writers:
                        response = super().execute(agent, operation)
                        if response.status == "missing":
                            self.first_reads.wait(timeout=1)
                        return response
                return super().execute(agent, operation)

        for delay in (.025, 1):
            adapter = DelayedFindings(delay)
            adapter.org_setup([], plan["memory_seed"], plan)
            try:
                with patch("fleet_runner.schedule", return_value=[0, 0]):
                    evidence = asyncio.run(replay(adapter, plan, fleet=2, seed=1, scenario="steady",
                                                  warmup=0, duration=.3, rate=1))
            finally:
                adapter.close()
            publication = [event for event in evidence["events"] if event["step"] == "publish"]
            self.assertEqual([event["version"] for event in publication], [1, 2])
            self.assertEqual([attempt["put"]["status"] for attempt in publication[1]["publication_attempts"]],
                             ["conflict", "ok"])
            reads = [event for event in evidence["events"] if "visibility_polls" in event]
            self.assertEqual(len(reads), 6)
            self.assertTrue(all(event["visibility_polls"] for event in reads))
            result = recompute(evidence)
            visibility = result["publish_to_visible"]
            if delay < 1:
                self.assertEqual(visibility["count"], 6)
                self.assertGreaterEqual(visibility["p99_ns"], 20_000_000)
                self.assertEqual(visibility["unobserved"], 0)
                self.assertTrue(result["gates"]["fresh"])
            else:
                self.assertEqual(visibility, {"count": 0, "p99_ns": None, "unobserved": 6})
                self.assertFalse(result["gates"]["fresh"])

    def test_finding_retry_exhaustion_fails_sustained_without_failing_correctness(self):
        plan = fixture(bound_seconds=0)
        plan["steps"] += [
            {"id": "finding", "operation": "mem_put",
             "args": {"key": "hot", "scope": "org", "value": "finding"},
             "expect": {"publishes_finding": True}},
            {"id": "consume", "operation": "mem_get", "actor": "peer", "after": "finding",
             "args": {"key": "hot"},
             "expect": {"shared_finding": True, "ack": "finding", "bound_ns": NS, "visibility": True}},
        ]

        class ContendedFinding(NullAdapter):
            def execute(self, agent, operation):
                if operation.name == "mem_put" and operation.args["key"] == "hot":
                    return Reply("conflict")
                return super().execute(agent, operation)

        adapter = ContendedFinding()
        adapter.org_setup([], plan["memory_seed"], plan)
        try:
            with patch("fleet_runner.FINDING_CAS_ATTEMPTS", 3):
                evidence = asyncio.run(replay(adapter, plan, fleet=1, seed=7, scenario="steady",
                                              warmup=0, duration=.3, rate=.000001))
                result = recompute(evidence)
        finally:
            adapter.close()
        publish = next(event for event in evidence["events"] if event["step"] == "finding")
        first, second, third = publish["publication_attempts"]
        delays = [following["read"]["scheduled_ns"] - previous["put"]["completed_ns"]
                  for previous, following in ((first, second), (second, third))]
        self.assertTrue(all(5_000_000 <= delay <= 15_000_000 for delay in delays))
        self.assertNotEqual(*delays)
        self.assertFalse(any(event["step"] == "consume" for event in evidence["events"]))
        self.assertEqual(result["publication_retry_exhaustions"], 1)
        self.assertEqual(result["first_failing_gate"], "sustained")
        self.assertTrue(result["gates"]["correct"])
        self.assertTrue(result["gates"]["fresh"])
        self.assertIsNone(result["replay_fidelity"])
        self.assertEqual(result["validated_tasks"], 0)

    def test_scope_checks_reject_an_adapter_that_opens_only_the_primary_team(self):
        class SelectiveScopes(NullAdapter):
            def _access(self, agent, scope, owner):
                return self.identity[agent].team == "team-0" or super()._access(agent, scope, owner)

        for fleet in (1, 2, 16):
            with self.subTest(fleet=fleet):
                plan = fixture(bound_seconds=0)
                adapter = SelectiveScopes()
                adapter.org_setup([], plan["memory_seed"], plan)
                try:
                    with patch("fleet_runner.schedule", return_value=[0] * fleet):
                        evidence = asyncio.run(replay(adapter, plan, fleet=fleet, seed=0, scenario="steady",
                                                      warmup=0, duration=.4, rate=1))
                    events = evidence["events"]
                    active = {row["task"]: adapter.identity[row["agent"]]
                              for row in events if row["step"] == "read"}
                    teams = {identity.team for identity in active.values()}
                    for row in (row for row in events if row["step"] == "team-check"):
                        reader = adapter.identity[row["agent"]]
                        if fleet == 1:
                            self.assertEqual(reader, active[row["task"]])
                            self.assertFalse(row["measure"])
                        else:
                            self.assertIn(reader.team, teams)
                            self.assertNotEqual(reader.team, active[row["task"]].team)
                    self.assertEqual(len(teams), min(fleet, 2))
                finally:
                    adapter.close()
                result = recompute(evidence)
                self.assertFalse(result["gates"]["private edits"])
                self.assertEqual(result["failure_operations"]["private edits"], ["mem_get"])
                self.assertEqual(result["active_teams"], min(fleet, 2))
                self.assertEqual(result["agents_per_employee"], 10 if fleet == 1 else min(10, fleet - 1))

    def test_calibration_measures_every_template_once_after_warmup(self):
        plan = fixture(checks=False)
        steps = plan.pop("steps")
        plan["templates"] = [{"task": name, "steps": steps} for name in ("first", "second", "third", "fourth")]
        adapter = NullAdapter()
        adapter.org_setup([], plan["memory_seed"], plan)
        try:
            evidence = asyncio.run(replay(adapter, plan, fleet=1, seed=1, scenario="hotspot",
                                          warmup=0, duration=1, rate=1, calibration=True))
        finally:
            adapter.close()
        manifest = evidence["manifest"]
        self.assertEqual(manifest["fanout"], 20)
        self.assertEqual(manifest["calibration_template_ids"], ["first", "second", "third", "fourth"])
        warmup, *measured = evidence["tasks"]
        self.assertLessEqual(warmup["completed_ns"], manifest["start_ns"])
        self.assertEqual(len(measured), 4)
        self.assertEqual(recompute(evidence)["validated_tasks"], 4)

    def test_task_admission_wait_is_separate_from_operation_latency(self):
        plan = fixture(checks=False)
        plan["steps"] = plan["steps"][:1]

        class SlowReads(NullAdapter):
            def execute(self, agent, operation):
                time.sleep(.03)
                return super().execute(agent, operation)

        adapter = SlowReads()
        adapter.org_setup([], plan["memory_seed"], plan)
        try:
            with patch("fleet_runner.schedule", return_value=[0, 0, 0]):
                evidence = asyncio.run(replay(adapter, plan, fleet=2, seed=0, scenario="steady",
                                              warmup=0, duration=.2, rate=1))
        finally:
            adapter.close()
        tasks = {task["id"]: task for task in evidence["tasks"]}
        first_completion = min(tasks["0"]["completed_ns"], tasks["1"]["completed_ns"])
        self.assertLess(max(tasks["0"]["admitted_ns"], tasks["1"]["admitted_ns"]), first_completion)
        self.assertGreaterEqual(tasks["2"]["admitted_ns"], first_completion)
        for event in evidence["events"]:
            self.assertEqual(event["scheduled_ns"], tasks[event["task"]]["admitted_ns"])
        result = recompute(evidence)
        self.assertGreaterEqual(result["task_admission_wait_p99_ns"], 30_000_000)
        self.assertLess(result["operations"]["read"]["p99_ns"], 60_000_000)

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
        self.assertFalse(result["gates"]["private edits"])
        self.assertFalse(result["gates"]["fresh"])
        self.assertEqual(set(result["missing_reads"]), {"read", "mem_get", "search"})
