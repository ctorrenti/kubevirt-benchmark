"""Hotplug readiness: one VMI poll per VM, per-phase timings, strict Ready signal."""
import contextlib
import importlib.util
import io
import logging
import pathlib
import re
import sys
import unittest
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

spec = importlib.util.spec_from_file_location(
    "disk_ops_phases", ROOT / "disk-ops-benchmark/measure-disk-ops.py")
disk_ops = importlib.util.module_from_spec(spec)
spec.loader.exec_module(disk_ops)
LOG = logging.getLogger("phase-test")


class FakeVmi:
    """volumeStatus for each added PVC follows a schedule of (seconds since add, phase, target)."""

    def __init__(self, schedule=None):
        self.now = 100.0
        self.added = {}                 # pvc -> time added
        self.status_polls = 0
        self.schedule = schedule or [(1, "Pending", ""), (3, "AttachedToNode", ""),
                                     (5, "MountedToPod", ""), (7, "Ready", "sdb")]

    def time(self):
        return self.now

    def sleep(self, s):
        self.now += s

    def run_cmd(self, cmd, timeout=60):
        m = re.search(r"virtctl addvolume \S+ --volume-name=(\S+)", cmd)
        if m:
            self.added[m.group(1)] = self.now
            return 0, "", ""
        if "volumeStatus" in cmd:
            self.status_polls += 1
            lines = []
            for pvc, t0 in self.added.items():
                state = None
                for at, phase, target in self.schedule:
                    if self.now - t0 >= at:
                        state = (phase, target)
                if state:
                    lines.append(f"{pvc}|{state[0]}|{state[1]}")
            return 0, "\n".join(lines), ""
        return 0, "", ""

    def patches(self):
        return (mock.patch.object(disk_ops, "run_cmd", self.run_cmd),
                mock.patch.object(disk_ops, "create_pvc", return_value=True),
                mock.patch.object(disk_ops.time, "time", self.time),
                mock.patch.object(disk_ops.time, "sleep", self.sleep))


def hotplug(fake, parallel, disks=4, timeout=60):
    with contextlib.ExitStack() as st:
        for p in fake.patches():
            st.enter_context(p)
        return disk_ops.hotplug_disks("ns", "vm", disks, "1Gi", "sc", None, None, True, timeout, LOG,
                                      parallel=parallel)


class ParseTests(unittest.TestCase):
    def test_parse_volume_status(self):
        out = "rootdisk||vda\nhp-a|Ready|sdb\nhp-b|AttachedToNode|\n"
        self.assertEqual(disk_ops.parse_volume_status(out), {
            "rootdisk": {"phase": "", "target": "vda"},
            "hp-a": {"phase": "Ready", "target": "sdb"},
            "hp-b": {"phase": "AttachedToNode", "target": ""}})
        self.assertEqual(disk_ops.parse_volume_status(""), {})


class WaitTests(unittest.TestCase):
    def run_wait(self, fake, names, timeout=60):
        for n in names:
            fake.added[n] = fake.now
        with mock.patch.object(disk_ops, "run_cmd", fake.run_cmd), \
                mock.patch.object(disk_ops.time, "time", fake.time), \
                mock.patch.object(disk_ops.time, "sleep", fake.sleep):
            return disk_ops.wait_for_volumes_ready("ns", "vm", {n: fake.now for n in names}, timeout)

    def test_records_when_each_phase_was_first_seen_and_is_ready_at_ready(self):
        fake = FakeVmi()
        ready, phases, not_ready = self.run_wait(fake, ["a"])
        self.assertEqual(not_ready, {})
        p = phases["a"]
        self.assertEqual(list(p), ["listed", "Pending", "AttachedToNode", "MountedToPod", "Ready"])
        # 1s poll interval: each phase is seen within a second of its scheduled time
        for phase, at in (("Pending", 1), ("AttachedToNode", 3), ("MountedToPod", 5), ("Ready", 7)):
            self.assertAlmostEqual(p[phase], at, delta=1.0)
        self.assertAlmostEqual(ready["a"], 7, delta=1.0)
        self.assertEqual(p["listed"], p["Pending"])

    def test_one_kubectl_call_per_poll_for_all_disks(self):
        fake = FakeVmi()
        ready, _, _ = self.run_wait(fake, ["a", "b", "c", "d"])
        self.assertEqual(len(ready), 4)
        self.assertLessEqual(fake.status_polls, 9)       # ~one per second for ~8s, not 4x that

    def test_disk_without_phase_is_ready_once_it_has_a_target(self):
        fake = FakeVmi(schedule=[(1, "", ""), (3, "", "vdc")])
        ready, phases, _ = self.run_wait(fake, ["a"])
        self.assertAlmostEqual(ready["a"], 3, delta=1.0)
        self.assertIn("Ready", phases["a"])

    def test_listed_but_never_ready_is_reported_with_reason(self):
        fake = FakeVmi(schedule=[(1, "AttachedToNode", "")])
        ready, phases, not_ready = self.run_wait(fake, ["a"], timeout=10)
        self.assertEqual(ready, {})
        self.assertIn("AttachedToNode", not_ready["a"])
        self.assertIn("listed", phases["a"])

    def test_missing_entry_is_reported(self):
        fake = FakeVmi(schedule=[(10_000, "Ready", "sdb")])
        _, phases, not_ready = self.run_wait(fake, ["a"], timeout=5)
        self.assertEqual(not_ready["a"], "no volumeStatus entry")
        self.assertEqual(phases["a"], {})

    def test_slowest_phase_times_takes_the_max_per_phase(self):
        out = disk_ops.slowest_phase_times([{"listed": 1.0, "Ready": 5.0}, {"listed": 2.5, "Ready": 4.0}])
        self.assertEqual(out, {"listed": 2.5, "Ready": 5.0})


class HotplugTests(unittest.TestCase):
    def test_both_modes_report_phases_and_count_ready_disks(self):
        for parallel in (True, False):
            with self.subTest(parallel=parallel):
                r = hotplug(FakeVmi(), parallel)
                self.assertTrue(r["success"], r["errors"])
                self.assertEqual(r["disks_attached"], 4)
                self.assertEqual(list(r["volume_phases"]), ["listed", "Pending", "AttachedToNode", "MountedToPod", "Ready"])
                self.assertGreater(r["volume_ready_time"], 0)

    def test_parallel_mode_polls_once_per_vm_not_once_per_disk(self):
        fake = FakeVmi()
        hotplug(fake, True)
        self.assertLessEqual(fake.status_polls, 9)

    def test_listed_but_not_ready_disk_is_not_counted_attached(self):
        for parallel in (True, False):
            with self.subTest(parallel=parallel):
                r = hotplug(FakeVmi(schedule=[(1, "AttachedToNode", "")]), parallel, disks=2, timeout=8)
                self.assertFalse(r["success"])
                self.assertEqual(r["disks_attached"], 0)
                self.assertTrue(any("not ready in time: volume phase is AttachedToNode" in e for e in r["errors"]))


class AggregateTests(unittest.TestCase):
    def rows(self):
        return [{"namespace": f"n{i}", "operation": "hotplug", "success": True, "disks_attached": 1,
                 "disks_validated": 1, "api_attach_time": 1, "volume_ready_time": 5,
                 "validation_time": 1, "total_time": 9,
                 "volume_phases": {"listed": float(i), "Ready": float(i + 5)}} for i in range(1, 11)]

    def test_phase_stats_in_summary_and_console(self):
        agg = disk_ops.aggregate_results(self.rows(), {})
        ph = agg["hotplug"]["phases"]
        self.assertEqual(list(ph), ["listed", "Ready"])                 # ordered by average time
        self.assertEqual((ph["Ready"]["count"], ph["Ready"]["avg"], ph["Ready"]["p50"],
                          ph["Ready"]["p90"], ph["Ready"]["p95"]), (10, 10.5, 10, 14, 15))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            disk_ops.print_summary(agg, LOG)
        self.assertIn("Volume phases", out.getvalue())
        self.assertIn("Ready", out.getvalue())
        self.assertIn("(n=10/10)", out.getvalue())

    def test_console_shows_how_many_vms_a_phase_was_seen_on(self):
        rows = self.rows()
        for r in rows[3:]:
            r["volume_phases"]["MountedToPod"] = 30.0
        agg = disk_ops.aggregate_results(rows, {})
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            disk_ops.print_summary(agg, LOG)
        self.assertIn("MountedToPod", out.getvalue())
        self.assertIn("(n=7/10)", out.getvalue())

    def test_phases_are_listed_in_lifecycle_order_not_by_average(self):
        rows = self.rows()
        for r in rows:
            r["volume_phases"] = {"Ready": 10.0, "MountedToPod": 30.0, "AttachedToNode": 5.0,
                                  "listed": 2.0, "Bound": 1.0, "Pending": 3.0, "Odd": 1.5}
        ph = disk_ops.aggregate_results(rows, {})["hotplug"]["phases"]
        self.assertEqual(list(ph), ["listed", "Pending", "Bound", "AttachedToNode",
                                    "MountedToPod", "Ready", "Odd"])

    def test_results_without_phases_still_aggregate(self):
        rows = [{k: v for k, v in r.items() if k != "volume_phases"} for r in self.rows()]
        self.assertEqual(disk_ops.aggregate_results(rows, {})["hotplug"]["phases"], {})


if __name__ == "__main__":
    unittest.main()
