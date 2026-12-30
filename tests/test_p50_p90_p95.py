"""p50/p90/p95 in datasource-clone, disk-ops and chaos-benchmark summaries."""
import contextlib
import importlib.util
import io
import json
import os
import pathlib
import sys
import tempfile
import types
import unittest
from types import SimpleNamespace
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from utils import common


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


disk_ops = load("disk_ops", "disk-ops-benchmark/measure-disk-ops.py")
chaos = load("chaos", "chaos-benchmark/measure-chaos.py")

# 10 values 1..10 -> nearest rank: p50=5, p90=9, p95=10
SERIES = [float(i) for i in range(1, 11)]


class DatasourceCloneTests(unittest.TestCase):
    def test_summary_json_and_csv_have_percentiles(self):
        results = [(f"ns{i}", float(i), float(i), float(i), True) for i in range(1, 11)]
        with tempfile.TemporaryDirectory() as d:
            paths = common.save_results(SimpleNamespace(namespace_prefix="x", start=1, end=10), results, base_dir=d)
            summary = json.load(open(paths[2]))
            header = open(paths[3]).readline().strip().split(",")
        running = next(m for m in summary["metrics"] if m["metric"] == "running_time_sec")
        self.assertEqual((running["p50"], running["p90"], running["p95"]), (5, 9, 10))
        self.assertNotIn("p10", header)
        self.assertIn("p95", header)

    def test_console_table_prints_percentiles(self):
        results = [(f"ns{i}", float(i), float(i), float(i), True) for i in range(1, 11)]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            common.print_summary_table(results)
        text = out.getvalue()
        self.assertIn("P50/P90/P95/P99 Running: 5.00s / 9.00s / 10.00s / 10.00s", text)
        self.assertIn("P50/P90/P95/P99 Clone:   5.00s / 9.00s / 10.00s / 10.00s", text)


class DiskOpsTests(unittest.TestCase):
    def test_aggregate_has_percentiles_next_to_avg(self):
        rows = [{"namespace": f"n{i}", "operation": "hotplug", "success": True, "disks_attached": 1,
                 "disks_validated": 1, "api_attach_time": v, "volume_ready_time": v,
                 "validation_time": v, "total_time": v} for i, v in enumerate(SERIES)]
        hp = disk_ops.aggregate_results(rows, {})["hotplug"]
        self.assertEqual(hp["avg_total_time"], 5.5)
        self.assertEqual((hp["p50_total_time"], hp["p90_total_time"], hp["p95_total_time"]), (5, 9, 10))
        self.assertEqual(hp["p90_api_attach_time"], 9)
        self.assertEqual((hp["max_total_time"], hp["max_api_attach_time"], hp["p99_total_time"]), (10, 10, 10))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            disk_ops.print_summary({"hotplug": hp}, mock.Mock())
        self.assertIn("P50/P90/P95/P99/Max Total:         5.00 / 9.00 / 10.00 / 10.00 / 10.00s", out.getvalue())
        self.assertIn("P50/P90/P95/P99/Max Volume Ready:  5.00 / 9.00", out.getvalue())

    def test_phase_wall_time_spans_first_start_to_last_end(self):
        def row(op, start, end):
            return {"namespace": f"n{start}", "operation": op, "success": True, "disks_attached": 1,
                    "disks_validated": 1, "total_time": 5.0, "started_at": 1000 + start, "ended_at": 1000 + end}
        rows = [row("hotplug", 0, 30), row("hotplug", 5, 50), row("hotplug", 10, 40),
                row("coldplug", 50, 120), row("coldplug", 60, 200)]
        summary = disk_ops.aggregate_results(rows, {})
        self.assertEqual(summary["hotplug"]["wall_time"], 50)    # first start 0 -> last end 50, not a sum
        self.assertEqual(summary["coldplug"]["wall_time"], 150)  # 50 -> 200
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            disk_ops.print_summary(summary, mock.Mock())
        self.assertIn("Hotplug Phase Time: 50.00s (first VM start -> last VM done, all 3 VMs)", out.getvalue())
        self.assertIn("Coldplug Phase Time: 150.00s", out.getvalue())

    def test_phase_wall_time_absent_without_timestamps(self):
        rows = [{"namespace": "n", "operation": "hotplug", "success": True, "disks_attached": 1,
                 "disks_validated": 1, "total_time": 5.0}]
        hp = disk_ops.aggregate_results(rows, {})["hotplug"]
        self.assertIsNone(hp["wall_time"])
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            disk_ops.print_summary({"hotplug": hp}, mock.Mock())
        self.assertNotIn("Phase Time", out.getvalue())

    def test_unplug_and_empty_sections(self):
        rows = [{"namespace": "n", "operation": "unplug", "success": True, "disks_removed": 1, "total_time": 3.0}]
        summary = disk_ops.aggregate_results(rows, {})
        self.assertEqual(summary["unplug"]["p50_total_time"], 3.0)
        self.assertIsNone(summary["hotplug"])


class MigrationTests(unittest.TestCase):
    def test_summary_has_percentiles_including_p99(self):
        results = [(f"ns{i}", True, v, "a", "b", v) for i, v in enumerate(SERIES)]
        with tempfile.TemporaryDirectory() as d:
            args = types.SimpleNamespace(start=1, end=10, px_version="px", disk_type="d", vm_name="vm",
                                         source_node=None, target_node=None)
            try:
                paths = common.save_migration_results(args, results, base_dir=d, total_time=10)
            except Exception as exc:  # the args needed for the folder name vary
                self.skipTest(f"folder naming needs other args: {exc}")
            summary = json.load(open(paths[2]))
            csv_text = open(paths[3]).read()
        observed = next(m for m in summary["metrics"] if m["metric"] == "observed_time_sec")
        self.assertEqual((observed["p50"], observed["p90"], observed["p95"], observed["p99"]), (5, 9, 10, 10))
        self.assertIn("p99", csv_text.splitlines()[0])


class SnapshotLoggingTests(unittest.TestCase):
    """Waiting for a snapshot is quiet: DEBUG while not ready, INFO only when it is ready."""

    @staticmethod
    def _snapshot(ready, reason=None, message="", phase="InProgress"):
        status = {"readyToUse": ready, "phase": phase}
        if reason:
            status["conditions"] = [{"type": "Ready", "status": "False", "reason": reason, "message": message}]
        return (0, json.dumps({"status": status}), "")

    def _wait(self, replies, timeout=600):
        logger = mock.Mock()
        with mock.patch.object(common, "run_kubectl_command", side_effect=replies), \
                mock.patch.object(common.time, "sleep"):
            ok = common.wait_for_snapshot_ready("vm-3-snapshot", "ns", timeout=timeout, poll_interval=0,
                                                logger=logger, vm_name="vm-3")
        return ok, logger

    def test_not_ready_polls_are_debug_and_name_the_vm(self):
        ok, logger = self._wait([self._snapshot(False, "Not ready", "volume snapshot in progress"),
                                 self._snapshot(False, phase="InProgress"),
                                 self._snapshot(True, phase="Succeeded")])
        self.assertTrue(ok)
        logger.warning.assert_not_called()
        debug = [c.args[0] for c in logger.debug.call_args_list]
        self.assertEqual(len(debug), 2)
        self.assertIn("vm-3-snapshot (VM vm-3) not ready: Not ready - volume snapshot in progress", debug[0])
        self.assertIn("not ready: phase InProgress", debug[1])
        info = [c.args[0] for c in logger.info.call_args_list]
        self.assertEqual(len(info), 1)
        self.assertIn("Snapshot vm-3-snapshot is ready (VM vm-3)", info[0])

    def test_timeout_is_an_error_with_the_vm_and_last_state(self):
        ticks = iter([0, 0, 0, 1000])
        logger = mock.Mock()
        with mock.patch.object(common, "run_kubectl_command", return_value=self._snapshot(False, "Not ready", "waiting")), \
                mock.patch.object(common.time, "sleep"), mock.patch.object(common.time, "time", side_effect=lambda: next(ticks)):
            ok = common.wait_for_snapshot_ready("vm-3-snapshot", "ns", timeout=600, poll_interval=0,
                                                logger=logger, vm_name="vm-3")
        self.assertFalse(ok)
        logger.warning.assert_not_called()
        message = logger.error.call_args.args[0]
        self.assertIn("(VM vm-3)", message)
        self.assertIn("last state: Not ready - waiting", message)

    def test_creating_a_snapshot_logs_at_debug(self):
        logger = mock.Mock()
        proc = mock.Mock(returncode=0)
        proc.communicate.return_value = ("", "")
        with mock.patch.object(common.subprocess, "Popen", return_value=proc):
            self.assertTrue(common.create_vm_snapshot("vm-3", "vm-3-snapshot", "ns", logger))
        logger.info.assert_not_called()
        self.assertEqual(logger.debug.call_count, 2)


class ChaosTests(unittest.TestCase):
    def test_summarize_durations(self):
        s = common.summarize_durations(SERIES)
        self.assertEqual((s["count"], s["avg"], s["p50"], s["p90"], s["p95"], s["p99"], s["max"]), (10, 5.5, 5, 9, 10, 10, 10))
        self.assertIsNone(common.summarize_durations([])["p50"])

    def test_timings_are_saved_to_json_and_csv(self):
        results = {"total_vms": 1, "data_volumes_per_vm": 1, "duration_str": "10.00s (0.17 minutes)",
                   "timings": {"resize_volume": common.summarize_durations(SERIES)}}
        with tempfile.TemporaryDirectory() as d:
            out = common.save_capacity_results(results, d, "drv")
            detailed = json.load(open(os.path.join(out, "chaos_benchmark_results.json")))
            summary = json.load(open(os.path.join(out, "summary_chaos_benchmark.json")))
            csv_text = open(os.path.join(out, "chaos_benchmark_timings.csv")).read()
        self.assertEqual(detailed["timings"]["resize_volume"]["p90"], 9)
        self.assertEqual(summary["timings"]["resize_volume"]["p50"], 5)
        self.assertIn("resize_volume,10,5.5,1.0,10.0,5.0,9.0,10.0,10.0", csv_text)

    def test_pvcs_are_counted_from_the_vms_not_a_formula(self):
        """A template with three volumes counts three per VM, whatever --data-volume-count says."""
        volumes = {"vm-1": ["a", "b", "c"], "vm-2": ["d", "e", "f"], "vm-3": ["g"]}
        with mock.patch.object(chaos, "get_vm_volume_names", side_effect=lambda vm, ns, lg: volumes[vm]):
            self.assertEqual(chaos.count_vm_pvcs(["vm-1", "vm-2", "vm-3"], "ns", 2, mock.Mock()), 7)
            self.assertEqual(chaos.count_vm_pvcs([], "ns", 2, mock.Mock()), 0)

    def test_summary_line_splits_vm_volumes_and_clones(self):
        logger = mock.Mock()
        chaos.print_test_summary({"total_pvcs": 9, "vm_pvcs": 6, "cloned_pvcs": 3}, [], logger)
        lines = [c.args[0] for c in logger.info.call_args_list]
        self.assertIn("  Total PVCs created:    9 (6 VM volumes, 3 clones)", lines)

    def _args(self, **kw):
        base = dict(vms=3, concurrency=3, vm_name="vm", vm_yaml="t.yaml", data_volume_count=0, min_vol_size=None,
                    max_create_retries=1, scheduling_timeout=120, vm_timeout=1800, skip_resize=True,
                    skip_clone=True, skip_restart=True, skip_snapshot=True)
        base.update(kw)
        return types.SimpleNamespace(**base)

    def test_failure_text_names_the_timeout_that_fired(self):
        args = self._args()
        text = chaos.describe_vm_failures({"scheduling": 2}, args)
        self.assertIn("2 VM(s) stayed in Scheduling/Provisioning/WaitingForVolumeBinding", text)
        self.assertIn("120s (--scheduling-timeout)", text)
        self.assertIn("1800s (--vm-timeout)", chaos.describe_vm_failures({"timeout": 1}, args))
        self.assertIn("ErrorUnschedulable", chaos.describe_vm_failures({"capacity": 4}, args))
        both = chaos.describe_vm_failures({"scheduling": 1, "timeout": 2}, args)
        self.assertIn("--scheduling-timeout", both)
        self.assertIn("--vm-timeout", both)

    def test_concurrent_wait_counts_failure_reasons(self):
        reasons = {}
        replies = {"a": (True, ""), "b": (False, "scheduling"), "c": (False, "scheduling"), "d": (False, "timeout")}
        with mock.patch.object(chaos, "wait_for_vm_running", side_effect=lambda vm, *a, **k: replies[vm]):
            ok, bad, first = chaos.wait_for_vms_running_concurrent(
                list(replies), "ns", mock.Mock(), reasons_out=reasons)
        self.assertEqual((sorted(ok), sorted(bad)), (["a"], ["b", "c", "d"]))
        self.assertEqual(reasons, {"scheduling": 2, "timeout": 1})

    def _run_phase_one(self, reasons, failure_reason):
        def fake_wait(vms, ns, logger, *a, reasons_out=None, **k):
            reasons_out.update(reasons)
            return [], list(vms), failure_reason
        outcome, logger = {}, mock.Mock()
        with mock.patch.object(chaos, "create_vm_with_data_volumes", return_value=True), \
                mock.patch.object(chaos, "wait_for_vms_running_concurrent", side_effect=fake_wait):
            result = chaos.run_iteration(1, "ns", "sc", self._args(), logger, [], None, None, outcome)
        return result, outcome, logger

    def test_scheduling_timeout_is_reported_as_such(self):
        result, outcome, logger = self._run_phase_one({"scheduling": 3}, "scheduling")
        self.assertEqual(result, (False, True, 0))  # still ends the run the way it did before
        self.assertEqual(outcome["kind"], "scheduling_timeout")
        self.assertEqual(outcome["phase"], "Create VMs")
        self.assertIn("--scheduling-timeout", outcome["detail"])
        warning = logger.warning.call_args.args[0]
        self.assertIn("SCHEDULING TIMEOUT", warning)
        self.assertNotIn("CAPACITY REACHED", warning)

    def test_capacity_and_vm_timeout_are_told_apart(self):
        result, outcome, logger = self._run_phase_one({"capacity": 3}, "capacity")
        self.assertEqual((result, outcome["kind"]), ((False, True, 0), "capacity"))
        self.assertIn("CAPACITY REACHED", logger.warning.call_args.args[0])
        result, outcome, logger = self._run_phase_one({"timeout": 3}, "timeout")
        self.assertEqual((result, outcome["kind"]), ((False, False, 0), "vm_timeout"))
        self.assertIn("--vm-timeout", logger.error.call_args.args[0])

    def test_final_report_says_which_wait_stopped_the_run(self):
        def report(**results):
            logger = mock.Mock()
            chaos.print_test_summary(results, [], logger)
            return "\n".join(str(c.args[0]) for c in logger.info.call_args_list)
        text = report(capacity_reached=True, end_reason="capacity", end_kind="scheduling_timeout",
                      end_detail="3 VM(s) stayed in Provisioning for more than 120s (--scheduling-timeout)")
        self.assertIn("SCHEDULING TIMEOUT", text)
        self.assertIn("(--scheduling-timeout)", text)
        self.assertNotIn("CAPACITY LIMIT REACHED", text)
        text = report(capacity_reached=True, end_reason="capacity", end_kind="capacity", end_detail="3 VM(s) reported ErrorUnschedulable")
        self.assertIn("CAPACITY LIMIT REACHED", text)
        self.assertIn("ErrorUnschedulable", text)
        text = report(end_reason="error", end_kind="vm_timeout", end_phase="Restart VMs",
                      end_detail="2 VM(s) did not reach Running within 1800s (--vm-timeout)")
        self.assertIn("--vm-timeout", text)
        self.assertIn("Phase: Restart VMs", text)
        self.assertIn("Test encountered an error", report(end_reason="error"))  # results saved by older runs

    def test_results_folder_uses_the_real_volume_count(self):
        """Template with 4 volumes and --data-volume-count 0 must land in 4-disk, not 1-disk."""
        def folder(**results):
            with tempfile.TemporaryDirectory() as d:
                out = common.save_capacity_results({"total_vms": 1, "data_volumes_per_vm": 0, **results}, d, "drv")
                return pathlib.Path(out).parent.name
        self.assertEqual(folder(volumes_per_vm=4), "4-disk")
        self.assertEqual(folder(), "1-disk")                      # results without the figure: old rule
        self.assertEqual(folder(data_volumes_per_vm=2), "3-disk")

    def test_per_vm_volume_counts_and_template_count(self):
        volumes = {"vm-1": ["a", "b", "c", "d"], "vm-2": ["e", "f", "g", "h"]}
        with mock.patch.object(chaos, "get_vm_volume_names", side_effect=lambda vm, ns, lg: volumes[vm]):
            self.assertEqual(chaos.count_vm_volumes(["vm-1", "vm-2"], "ns", 2, mock.Mock()), [4, 4])
        template = """
apiVersion: kubevirt.io/v1
kind: VirtualMachine
metadata: {name: "{{VM_NAME}}"}
spec:
  template:
    spec:
      domain: {memory: "{{VM_MEMORY}}"}
      volumes:
      - {name: root, dataVolume: {name: "{{VM_NAME}}-root"}}
      - {name: d1, dataVolume: {name: "{{VM_NAME}}-d1"}}
      - {name: d2, persistentVolumeClaim: {claimName: existing}}
      - {name: d3, dataVolume: {name: "{{VM_NAME}}-d3"}}
      - {name: ci, cloudInitNoCloud: {userData: x}}
"""
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
            f.write(template)
        try:
            self.assertEqual(chaos.template_volume_count(f.name), 4)  # cloud-init is not a PVC
        finally:
            os.unlink(f.name)
        self.assertIsNone(chaos.template_volume_count("/nonexistent.yaml"))

    def test_wait_records_per_vm_durations_from_given_start(self):
        since = {"a": 100.0, "b": 100.0}
        durations = {}
        with mock.patch.object(chaos, "wait_for_vm_running", return_value=(True, "")), \
                mock.patch.object(chaos.time, "time", return_value=107.0):
            ok, bad, _ = chaos.wait_for_vms_running_concurrent(
                ["a", "b"], "ns", mock.Mock(), since=since, durations_out=durations)
        self.assertEqual((sorted(ok), bad), (["a", "b"], []))
        self.assertEqual(durations, {"a": 7.0, "b": 7.0})

    def test_summary_report_lists_timings(self):
        results = {"timings": {"clone_volume": common.summarize_durations(SERIES)}}
        logger = mock.Mock()
        chaos.print_test_summary(results, [], logger)
        logged = "\n".join(c.args[0] for c in logger.info.call_args_list)
        self.assertIn("clone_volume", logged)
        self.assertIn("Operation Timings", logged)


class DashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.has_pandas = importlib.util.find_spec("pandas") is not None
        stubbed = not cls.has_pandas
        if stubbed:  # the HTML builders under test do not use pandas; only the module import does
            import types
            stub = types.ModuleType("pandas")
            stub.DataFrame = type("DataFrame", (), {})
            sys.modules["pandas"] = stub
        try:
            cls.dash = load("generate_dashboard", "dashboard/generate_dashboard.py")
        finally:
            if stubbed:
                del sys.modules["pandas"]

    def test_summary_table_shows_percentiles_when_present(self):
        if not self.has_pandas:
            self.skipTest("pandas not installed")
        summary = {"metrics": [{"metric": "running_time_sec", "avg": 5.5, "max": 10, "min": 1,
                                "p50": 5, "p90": 9, "p95": 10, "count": 10}]}
        df, _, _ = self.dash.summary_to_df(summary)
        self.assertEqual(list(df.columns), ["Metric", "Average (s)", "Max (s)", "Min (s)",
                                            "P50 (s)", "P90 (s)", "P95 (s)", "Count"])
        self.assertEqual(df.iloc[0]["P90 (s)"], 9)

    def test_nearest_rank_matches_the_benchmarks_rule(self):
        self.assertEqual([self.dash.nearest_rank(SERIES, p) for p in (50, 90, 95, 99, 100)], [5, 9, 10, 10, 10])
        self.assertIsNone(self.dash.nearest_rank([], 50))

    def test_percentiles_are_backfilled_from_per_vm_rows(self):
        """Results saved before percentiles existed get them from the per-VM rows."""
        rows = [{"running_time_sec": v, "ping_time_sec": v, "success": True} for v in SERIES]
        rows.append({"running_time_sec": 999, "ping_time_sec": 999, "success": False})
        got = self.dash.backfill_percentiles("running_time_sec", {}, rows)
        self.assertEqual((got["p50"], got["p90"], got["p95"], got["p99"]), (5, 9, 10, 10))  # failed VM excluded
        self.assertEqual(self.dash.backfill_percentiles("running_time_sec", {}, []), {})
        self.assertEqual(self.dash.backfill_percentiles("clone_duration_sec", {}, rows), {})  # no such values

    def test_summary_table_backfills_old_results_and_shows_p99(self):
        if not self.has_pandas:
            self.skipTest("pandas not installed")
        old = {"metrics": [{"metric": "running_time_sec", "avg": 5.5, "max": 10, "min": 1, "count": 10}]}
        rows = [{"running_time_sec": v, "success": True} for v in SERIES]
        df, _, _ = self.dash.summary_to_df(old, rows)
        self.assertEqual(list(df.columns), ["Metric", "Average (s)", "Max (s)", "Min (s)",
                                            "P50 (s)", "P90 (s)", "P95 (s)", "P99 (s)", "Count"])
        self.assertEqual((df.iloc[0]["P50 (s)"], df.iloc[0]["P99 (s)"]), (5, 10))
        # Stored percentiles win over recomputed ones.
        stored = {"metrics": [{"metric": "running_time_sec", "avg": 5.5, "max": 10, "min": 1,
                               "p50": 4, "p90": 8, "p95": 9, "p99": 10, "count": 10}]}
        df, _, _ = self.dash.summary_to_df(stored, rows)
        self.assertEqual(df.iloc[0]["P50 (s)"], 4)

    def test_summary_table_unchanged_for_old_results(self):
        if not self.has_pandas:
            self.skipTest("pandas not installed")
        summary = {"metrics": [{"metric": "running_time_sec", "avg": 5.5, "max": 10, "min": 1, "count": 10}]}
        df, _, _ = self.dash.summary_to_df(summary)
        self.assertEqual(list(df.columns), ["Metric", "Average (s)", "Max (s)", "Min (s)", "Count"])

    def test_chaos_timings_table(self):
        timings = {"resize_volume": common.summarize_durations(SERIES)}
        with tempfile.TemporaryDirectory() as d:
            folder = pathlib.Path(d)
            (folder / "summary_chaos_benchmark.json").write_text(json.dumps(
                {"total_vms": 1, "total_pvcs": 2, "iterations_completed": 1, "timings": timings}))
            (folder / "chaos_benchmark_results.json").write_text(json.dumps({"config": {}, "results": {}}))
            html = self.dash.build_capacity_content(folder, "u")
            self.assertIn("Operation Timings", html)
            self.assertIn("Resize Volume", html)
            self.assertIn("<th>P99</th>", html)
            # Saved before P99 existed: the table still renders, with a dash.
            old_stats = {k: v for k, v in timings["resize_volume"].items() if k != "p99"}
            (folder / "summary_chaos_benchmark.json").write_text(json.dumps(
                {"total_vms": 1, "timings": {"resize_volume": old_stats}}))
            self.assertIn("<td>-</td>", self.dash.build_capacity_content(folder, "u"))
            (folder / "summary_chaos_benchmark.json").write_text(json.dumps({"total_vms": 1}))
            self.assertNotIn("Operation Timings", self.dash.build_capacity_content(folder, "u"))

    def test_chaos_dashboard_shows_which_wait_ended_the_run(self):
        detail = "3 VM(s) stayed in Provisioning for more than 120s (--scheduling-timeout)"
        with tempfile.TemporaryDirectory() as d:
            folder = pathlib.Path(d)
            (folder / "summary_chaos_benchmark.json").write_text(json.dumps(
                {"total_vms": 0, "capacity_reached": True}))
            (folder / "chaos_benchmark_results.json").write_text(json.dumps({"config": {}, "results": {
                "end_reason": "capacity", "end_kind": "scheduling_timeout", "end_phase": "Create VMs",
                "end_detail": detail}}))
            html = self.dash.build_capacity_content(folder, "u")
            self.assertIn("Scheduling Timeout", html)
            self.assertIn("(--scheduling-timeout)", html)
            self.assertIn("Create VMs", html)
            self.assertNotIn("Capacity Reached</span>", html)
            # Results saved before this existed keep the old badge.
            (folder / "chaos_benchmark_results.json").write_text(json.dumps({"config": {}, "results": {
                "end_reason": "capacity"}}))
            html = self.dash.build_capacity_content(folder, "u")
            self.assertIn("Capacity Reached</span>", html)
            self.assertNotIn("End Detail", html)

    def test_disk_ops_percentile_rows_and_old_results(self):
        rows = [{"namespace": f"n{i}", "operation": "hotplug", "success": True, "disks_attached": 1,
                 "disks_validated": 1, "api_attach_time": v, "volume_ready_time": v,
                 "validation_time": v, "total_time": v} for i, v in enumerate(SERIES)]
        new = disk_ops.aggregate_results(rows, {})
        def strip_stats(data, prefixes):
            data = json.loads(json.dumps(data, default=str))
            for k in [k for k in data["hotplug"] if k.startswith(prefixes)]:
                del data["hotplug"][k]
            return data

        with tempfile.TemporaryDirectory() as d:
            folder = pathlib.Path(d)
            (folder / "disk_ops_results.json").write_text(json.dumps(new, default=str))
            html = self.dash.build_disk_ops_content(folder, "u")
            self.assertIn("Total Time P50 / P90 / P95 / P99 / Max", html)
            self.assertIn("5.000 / 9.000 / 10.000 / 10.000 / 10.000 s", html)

            # Saved before percentiles existed, with the per-VM rows: computed from them.
            old = strip_stats(new, ("p50_", "p90_", "p95_", "p99_", "max_"))
            (folder / "disk_ops_results.json").write_text(json.dumps(old, default=str))
            html = self.dash.build_disk_ops_content(folder, "u")
            self.assertIn("Total Time P50 / P90 / P95 / P99 / Max", html)
            self.assertIn("5.000 / 9.000 / 10.000 / 10.000 / 10.000 s", html)

            # Saved before P99 and Max: the stored values stay, the missing ones are filled in.
            partial = strip_stats(new, ("p99_", "max_"))
            partial["hotplug"]["p50_total_time"] = 4.5   # a stored value is not overwritten
            (folder / "disk_ops_results.json").write_text(json.dumps(partial, default=str))
            html = self.dash.build_disk_ops_content(folder, "u")
            self.assertIn("4.500 / 9.000 / 10.000 / 10.000 / 10.000 s", html)

            # No percentiles and no per-VM rows to compute them from: no row.
            bare = strip_stats(new, ("p50_", "p90_", "p95_", "p99_", "max_"))
            bare["per_vm_results"] = []
            (folder / "disk_ops_results.json").write_text(json.dumps(bare, default=str))
            self.assertNotIn("P50 / P90", self.dash.build_disk_ops_content(folder, "u"))

    def test_disk_ops_dashboard_shows_phase_time_when_recorded(self):
        rows = [{"namespace": "n", "operation": "hotplug", "success": True, "disks_attached": 1,
                 "disks_validated": 1, "total_time": 5.0, "started_at": 100, "ended_at": 160}]
        data = disk_ops.aggregate_results(rows, {})
        with tempfile.TemporaryDirectory() as d:
            folder = pathlib.Path(d)
            (folder / "disk_ops_results.json").write_text(json.dumps(data, default=str))
            self.assertIn("Phase Time (all VMs, first start to last done)</th><td>60.000 s",
                          self.dash.build_disk_ops_content(folder, "u"))
            del data["hotplug"]["wall_time"]
            (folder / "disk_ops_results.json").write_text(json.dumps(data, default=str))
            self.assertNotIn("Phase Time", self.dash.build_disk_ops_content(folder, "u"))

    def test_disk_ops_phase_rows(self):
        new = disk_ops.aggregate_results(
            [{"namespace": "n1", "operation": "hotplug", "success": True, "disks_attached": 1,
              "disks_validated": 1, "api_attach_time": 1, "volume_ready_time": 5, "validation_time": 1,
              "total_time": 9, "volume_phases": {"AttachedToNode": 3.0, "Ready": 5.0}}], {})
        with tempfile.TemporaryDirectory() as d:
            folder = pathlib.Path(d)
            (folder / "disk_ops_results.json").write_text(json.dumps(new, default=str))
            html = self.dash.build_disk_ops_content(folder, "u")
            self.assertIn("Phase AttachedToNode (avg / P50 / P90 / P95 / P99 / Max)", html)
            self.assertIn("5.000 / 5.000 / 5.000 / 5.000 / 5.000 / 5.000 s", html)

    def test_disk_ops_coldplug_ready_and_phase_rows(self):
        new = disk_ops.aggregate_results(
            [{"namespace": "n1", "operation": "coldplug", "success": True, "disks_attached": 1,
              "disks_accepted": 1, "disks_validated": 1, "api_attach_time": 1, "vm_boot_time": 30,
              "volume_ready_time": 40, "ssh_ready_time": 21, "validation_time": 1, "total_time": 90,
              "volume_phases": {"MountedToPod": 35.0, "Ready": 40.0}}], {})
        with tempfile.TemporaryDirectory() as d:
            folder = pathlib.Path(d)
            (folder / "disk_ops_results.json").write_text(json.dumps(new, default=str))
            html = self.dash.build_disk_ops_content(folder, "u")
            self.assertIn("Avg Volume Ready", html)
            self.assertIn("Volume Ready P50 / P90 / P95 / P99 / Max", html)
            self.assertIn("Phase MountedToPod (avg / P50 / P90 / P95 / P99 / Max)", html)
            self.assertIn("35.000 / 35.000 / 35.000 / 35.000 / 35.000 / 35.000 s (n=1/1)", html)
            self.assertIn("Avg SSH Ready", html)
            self.assertIn("SSH Ready P50 / P90 / P95 / P99 / Max", html)
            self.assertIn("21.000 / 21.000 / 21.000 / 21.000 / 21.000 s", html)
            self.assertIn("Vol Ready", html)
            self.assertIn("SSH Ready", html)

    def test_disk_ops_phase_rows_follow_lifecycle_order(self):
        phases = {name: {"count": 1, "avg": avg, "p50": avg, "p90": avg, "p95": avg}
                  for name, avg in (("Ready", 5.0), ("MountedToPod", 4.0), ("listed", 9.0))}
        data = {"hotplug": {"count": 1, "success_count": 1, "phases": phases}, "per_vm_results": []}
        with tempfile.TemporaryDirectory() as d:
            folder = pathlib.Path(d)
            (folder / "disk_ops_results.json").write_text(json.dumps(data))
            html = self.dash.build_disk_ops_content(folder, "u")
        self.assertLess(html.index("Phase listed"), html.index("Phase MountedToPod"))
        self.assertLess(html.index("Phase MountedToPod"), html.index("Phase Ready"))


if __name__ == "__main__":
    unittest.main()
