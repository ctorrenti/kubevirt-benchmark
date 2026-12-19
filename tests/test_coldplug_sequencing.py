"""Coldplug sequencing: wait for the VM template, then verify the new VMI.

A small fake cluster drives run_cmd and a fake clock, so reconciliation delays are
modelled without sleeping and every kubectl/virtctl call is recorded in order.
"""
import contextlib
import importlib.util
import json
import logging
import pathlib
import re
import sys
import unittest
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

spec = importlib.util.spec_from_file_location(
    "disk_ops_cp", ROOT / "disk-ops-benchmark/measure-disk-ops.py")
disk_ops = importlib.util.module_from_spec(spec)
spec.loader.exec_module(disk_ops)

LOG = logging.getLogger("coldplug-test")
NS, VM = "disk-ops-1", "disk-ops-vm"


class FakeCluster:
    """Just enough of KubeVirt: delayed template reconciliation, new VMI on start."""

    def __init__(self, template_delay=0, drop_from_vmi=(), ready_delay=0,
                 reject_addvolume=(), stop_delay=0, status_phase="Ready",
                 reuse_uid=False):
        self.now = 1000.0
        self.template_delay = template_delay
        self.drop_from_vmi = set(drop_from_vmi)
        self.ready_delay = ready_delay
        self.reject = set(reject_addvolume)
        self.stop_delay = stop_delay
        self.status_phase = status_phase
        self.reuse_uid = reuse_uid
        self.events = []
        self.pending = []            # (apply_at, pvc)
        self.template = []           # pvc names present as volume + disk
        self.vmi = {"uid": "uid-old", "started": 0, "pvcs": [], "gone_at": None}
        self.stopped_at = None
        self.vmi_seq = 0
        self.add_times = []          # (time, old VMI still present?) per addvolume

    def vmi_present(self):
        return self.vmi is not None

    # --- fake clock -------------------------------------------------------
    def time(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds

    def _reconcile(self):
        for item in list(self.pending):
            if self.now >= item[0]:
                self.pending.remove(item)
                self.template.append(item[1])
        if self.vmi and self.vmi.get("gone_at") is not None and self.now >= self.vmi["gone_at"]:
            self.vmi = None

    # --- command dispatch ---------------------------------------------------
    def run_cmd(self, cmd, timeout=60):
        self._reconcile()
        m = re.search(r"virtctl (stop|start|addvolume) \S+(?: --volume-name=(\S+))?", cmd)
        if m:
            return getattr(self, "_" + m.group(1))(m.group(2))
        if "get vmi" in cmd and "jsonpath" in cmd and ".status.phase" in cmd:
            if not self.vmi:
                return 1, "", "NotFound"
            return 0, "Running" if self.now >= self.vmi["started"] else "Scheduling", ""
        if "get vmi" in cmd and "-o json" in cmd:
            return 0, json.dumps(self._vmi_json()) if self.vmi else "", ""
        if "get vm " in cmd and "-o json" in cmd:
            return 0, json.dumps(self._vm_json()), ""
        return 0, "", ""

    def _stop(self, _):
        self.events.append("stop")
        if self.vmi:
            self.vmi["gone_at"] = self.now + self.stop_delay
        return 0, "", ""

    def _addvolume(self, pvc):
        self.events.append(f"addvolume:{pvc}")
        self.add_times.append((self.now, self.vmi_present()))
        if pvc in self.reject:
            return 1, "", "rejected"
        self.pending.append((self.now + self.template_delay, pvc))
        return 0, "", ""

    def _start(self, _):
        # Snapshot the template as it is at the moment of the start call
        self.events.append("start:" + ",".join(sorted(self.template)))
        self.vmi_seq += 1
        uid = "uid-old" if self.reuse_uid else f"uid-new-{self.vmi_seq}"
        self.vmi = {"uid": uid, "started": self.now + 1, "ready_at": self.now + 1 + self.ready_delay,
                    "pvcs": [p for p in self.template if p not in self.drop_from_vmi],
                    "gone_at": None}
        return 0, "", ""

    def _spec(self, pvcs):
        return {"volumes": [{"name": p, "persistentVolumeClaim": {"claimName": p}} for p in pvcs],
                "domain": {"devices": {"disks": [{"name": p} for p in pvcs]}}}

    def _vm_json(self):
        return {"spec": {"template": {"spec": self._spec(self.template)}}}

    def _vmi_json(self):
        v = self.vmi
        ready = self.now >= v.get("ready_at", 0)
        status = []
        for p in v["pvcs"]:
            entry = {"name": p}
            if self.status_phase == "boot":      # boot-time disk: no phase, target only
                if ready:
                    entry["target"] = "vdb"
            else:
                entry["phase"] = self.status_phase if ready else "AttachedToNode"
            status.append(entry)
        return {"metadata": {"uid": v["uid"]}, "spec": self._spec(v["pvcs"]),
                "status": {"phase": "Running" if self.now >= v["started"] else "Scheduling",
                           "volumeStatus": status}}


def run_coldplug(cluster, num_disks=4, parallel=True, skip_validation=True, attach_timeout=60,
                 create_ok=True):
    with mock.patch.object(disk_ops, "run_cmd", cluster.run_cmd), \
            mock.patch.object(disk_ops, "create_pvc", return_value=create_ok), \
            mock.patch.object(disk_ops.time, "time", cluster.time), \
            mock.patch.object(disk_ops.time, "sleep", cluster.sleep):
        return disk_ops.coldplug_disks(
            NS, VM, num_disks, "1Gi", "sc", None, skip_validation, attach_timeout, LOG,
            parallel=parallel)


def accepted(cluster):
    return sorted(e.split(":", 1)[1] for e in cluster.events if e.startswith("addvolume:"))


class SuccessTests(unittest.TestCase):
    def test_success_both_modes(self):
        for parallel in (True, False):
            with self.subTest(parallel=parallel):
                c = FakeCluster()
                r = run_coldplug(c, parallel=parallel)
                self.assertTrue(r["success"], r["errors"])
                self.assertEqual((r["disks_accepted"], r["disks_attached"]), (4, 4))
                self.assertEqual(len(r["attached_volumes"]), 4)
                start = [e for e in c.events if e.startswith("start:")][0]
                self.assertEqual(sorted(start[6:].split(",")), accepted(c))

    def test_boot_time_disks_without_phase_use_target(self):
        r = run_coldplug(FakeCluster(status_phase="boot", ready_delay=6))
        self.assertTrue(r["success"], r["errors"])
        self.assertEqual(r["disks_attached"], 4)


class TemplateWaitTests(unittest.TestCase):
    def test_start_waits_for_delayed_template_reconciliation(self):
        for parallel in (True, False):
            with self.subTest(parallel=parallel):
                c = FakeCluster(template_delay=20)
                r = run_coldplug(c, parallel=parallel)
                start = [e for e in c.events if e.startswith("start:")]
                self.assertEqual(len(start), 1)
                # every accepted PVC was already in the template when start was called
                self.assertEqual(sorted(start[0][6:].split(",")), accepted(c))
                self.assertTrue(r["success"], r["errors"])

    def test_timeout_with_missing_entries_never_starts(self):
        c = FakeCluster(template_delay=10_000)
        with self.assertLogs(LOG, level="ERROR") as logs:
            r = run_coldplug(c, attach_timeout=30)
        self.assertFalse([e for e in c.events if e.startswith("start")])
        self.assertFalse(r["success"])
        self.assertEqual((r["disks_accepted"], r["disks_attached"]), (4, 0))
        for name in accepted(c):
            self.assertIn(name, "\n".join(logs.output))     # missing PVCs are logged
            self.assertIn(name, " ".join(r["errors"]))
        # accepted requests stay available for cleanup
        self.assertEqual(len(r["attached_volumes"]), 4)

    def test_failed_submission_does_not_start(self):
        for parallel in (True, False):
            with self.subTest(parallel=parallel):
                c = FakeCluster()
                with mock.patch.object(disk_ops.uuid, "uuid4") as u:
                    ids = iter(["aaaaaa1", "bbbbbb2", "cccccc3", "dddddd4"])
                    u.side_effect = lambda: mock.Mock(hex=next(ids) + "0" * 25)
                    c.reject = {"coldplug-disk-cccccc"}
                    r = run_coldplug(c, parallel=parallel)
                self.assertFalse([e for e in c.events if e.startswith("start")])
                self.assertFalse(r["success"])
                self.assertEqual(r["disks_accepted"], 3)
                self.assertIn("coldplug-disk-cccccc", " ".join(r["errors"]))
                self.assertEqual(len(r["attached_volumes"]), 3)

    def test_failed_pvc_creation_does_not_start(self):
        c = FakeCluster()
        r = run_coldplug(c, create_ok=False)
        self.assertFalse([e for e in c.events if e.startswith("start")])
        self.assertFalse(r["success"])
        self.assertEqual(r["disks_accepted"], 0)


class VmiVerificationTests(unittest.TestCase):
    def test_new_vmi_missing_disk_is_not_reported_attached_even_without_ssh(self):
        for parallel in (True, False):
            with self.subTest(parallel=parallel):
                c = FakeCluster()
                # drop one coldplug PVC from the VMI once its name is known
                orig = c._start

                def start(_, orig=orig, c=c):
                    c.drop_from_vmi = {sorted(c.template)[0]}
                    return orig(_)
                c._start = start
                r = run_coldplug(c, parallel=parallel, skip_validation=True, attach_timeout=20)
                self.assertFalse(r["success"])
                self.assertEqual(r["disks_accepted"], 4)
                self.assertEqual(r["disks_attached"], 3)     # not 4/4
                self.assertTrue(any("not confirmed in new VMI" in e for e in r["errors"]))

    def test_vmi_that_is_not_new_is_rejected(self):
        r = run_coldplug(FakeCluster(reuse_uid=True), attach_timeout=10)
        self.assertEqual(r["disks_attached"], 0)
        self.assertFalse(r["success"])
        self.assertTrue(any("pre-stop instance" in e for e in r["errors"]))

    def test_volume_that_never_becomes_ready_is_not_counted(self):
        r = run_coldplug(FakeCluster(status_phase="AttachedToNode"), attach_timeout=10)
        self.assertEqual(r["disks_attached"], 0)
        self.assertFalse(r["success"])

    def test_readiness_is_polled_not_assumed(self):
        c = FakeCluster(ready_delay=15)
        r = run_coldplug(c, attach_timeout=60)
        self.assertTrue(r["success"], r["errors"])


class StopTests(unittest.TestCase):
    def test_disks_not_added_until_old_vmi_is_gone(self):
        c = FakeCluster(stop_delay=12)
        run_coldplug(c)
        self.assertEqual(c.events[0], "stop")
        self.assertEqual(len(c.add_times), 4)
        # no addvolume was issued while the old VMI still existed
        self.assertFalse(any(old_present for _, old_present in c.add_times))
        self.assertGreaterEqual(min(t for t, _ in c.add_times), 1000.0 + 12)

    def test_kubectl_error_is_not_read_as_vmi_gone(self):
        calls = {"n": 0}

        def flaky(cmd, timeout=60):
            if "virtctl stop" in cmd:
                return 0, "", ""
            calls["n"] += 1
            return (1, "", "api down") if calls["n"] < 3 else (0, "", "")
        clock = FakeCluster()
        with mock.patch.object(disk_ops, "run_cmd", flaky), \
                mock.patch.object(disk_ops.time, "time", clock.time), \
                mock.patch.object(disk_ops.time, "sleep", clock.sleep):
            self.assertTrue(disk_ops.stop_vm(NS, VM))
        self.assertGreaterEqual(calls["n"], 3)    # errors were retried, not accepted

    def test_stop_times_out_if_vmi_never_disappears(self):
        c = FakeCluster()
        c.vmi["gone_at"] = None
        with mock.patch.object(disk_ops, "run_cmd", lambda cmd, timeout=60: (0, json.dumps({"metadata": {"uid": "u"}}), "")), \
                mock.patch.object(disk_ops.time, "time", c.time), \
                mock.patch.object(disk_ops.time, "sleep", c.sleep):
            self.assertFalse(disk_ops.stop_vm(NS, VM, timeout=20))

    def test_stop_failure_adds_nothing(self):
        c = FakeCluster()
        with mock.patch.object(disk_ops, "stop_vm", return_value=False):
            r = run_coldplug(c)
        self.assertFalse(r["success"])
        self.assertEqual(accepted(c), [])


class ColdplugVolumePhaseTests(unittest.TestCase):
    """Volume Ready and the phases are timed from `virtctl start`, apart from Boot."""

    def test_ready_is_measured_from_start_and_boot_is_separate(self):
        r = run_coldplug(FakeCluster(ready_delay=15))
        self.assertTrue(r["success"])
        self.assertLess(r["vm_boot_time"], 5)                 # VMI Running about 1s after start
        self.assertGreaterEqual(r["volume_ready_time"], 15)   # disks only Ready after 16s
        self.assertLess(r["volume_ready_time"], 20)

    def test_phases_are_recorded_since_start(self):
        r = run_coldplug(FakeCluster(ready_delay=15))
        ph = r["volume_phases"]
        self.assertIn("AttachedToNode", ph)
        self.assertIn("Ready", ph)
        self.assertLess(ph["AttachedToNode"], ph["Ready"])
        self.assertGreaterEqual(ph["Ready"], 15)

    def test_disks_never_ready_are_reported_not_counted(self):
        c = FakeCluster(ready_delay=10_000)
        r = run_coldplug(c, attach_timeout=30)
        self.assertFalse(r["success"])
        self.assertEqual(r["disks_attached"], 0)
        self.assertGreaterEqual(r["volume_ready_time"], 30)    # it did wait the full limit
        self.assertNotIn("Ready", r["volume_phases"])

    def test_one_final_check_not_a_second_full_wait(self):
        # tracker waits attach_timeout for readiness; the confirmation must not wait again
        c = FakeCluster(ready_delay=10_000)
        run_coldplug(c, attach_timeout=30)
        self.assertLess(c.now - 1000.0, 30 + 120)

    def test_aggregation_has_coldplug_ready_and_phases(self):
        res = {"namespace": "n", "operation": "coldplug", "success": True, "disks_attached": 4,
               "disks_accepted": 4, "disks_validated": 4, "api_attach_time": 1, "vm_boot_time": 30,
               "volume_ready_time": 40, "ssh_ready_time": 10, "baseline_time": 1,
               "validation_time": 1, "total_time": 90,
               "volume_phases": {"AttachedToNode": 2.0, "MountedToPod": 30.0, "Ready": 40.0}}
        agg = disk_ops.aggregate_results([res, dict(res, namespace="m", volume_ready_time=60)], {})
        cp = agg["coldplug"]
        self.assertEqual(cp["avg_volume_ready_time"], 50)
        self.assertEqual(cp["p95_volume_ready_time"], 60)
        self.assertEqual(set(cp["phases"]), {"AttachedToNode", "MountedToPod", "Ready"})
        self.assertEqual(cp["phases"]["Ready"]["count"], 2)


class PowerTimeoutTests(unittest.TestCase):
    """--power-timeout reaches the stop and start waits (they used a fixed 300s)."""

    def run_with(self, **kw):
        seen = {}
        real_stop = disk_ops.stop_vm

        def stop(ns, vm, timeout=300):
            seen["stop"] = timeout
            return real_stop(ns, vm, timeout)

        def start(ns, vm, pvcs, boot_timeout, ready_timeout, **_):
            seen["start"] = boot_timeout
            return {"started": False, "boot_time": float(boot_timeout), "waited": float(boot_timeout),
                    "ready": {}, "phases": {}, "not_ready": {}}      # VM never reaches Running

        c = FakeCluster()
        with mock.patch.object(disk_ops, "stop_vm", stop), mock.patch.object(disk_ops, "start_vm_tracking_volumes", start):
            with mock.patch.object(disk_ops, "run_cmd", c.run_cmd), \
                    mock.patch.object(disk_ops, "create_pvc", return_value=True), \
                    mock.patch.object(disk_ops.time, "time", c.time), \
                    mock.patch.object(disk_ops.time, "sleep", c.sleep):
                r = disk_ops.coldplug_disks(NS, VM, 4, "1Gi", "sc", None, True, 60, LOG,
                                            parallel=True, **kw)
        return r, seen

    def test_default_is_300(self):
        _, seen = self.run_with()
        self.assertEqual(seen, {"stop": 300, "start": 300})

    def test_configured_value_reaches_stop_and_start(self):
        r, seen = self.run_with(power_timeout=1200)
        self.assertEqual(seen, {"stop": 1200, "start": 1200})
        self.assertIn("VM not Running within 1200s of start", r["errors"])

    def test_cli_option_is_parsed(self):
        with mock.patch.object(sys, "argv", ["x", "--start", "1", "--end", "1", "--storage-class", "sc", "--power-timeout", "900"]):
            self.assertEqual(disk_ops.parse_args().power_timeout, 900)


class GuestValidationTests(unittest.TestCase):
    """The guest is unreachable for a while after boot; that must not use up disk-check retries."""
    SSH = {"pod": "p", "pod_ns": "n", "user": "u", "password": "pw"}

    def run_with_guest(self, unreachable_probes, visible_after_ssh=4, retries=2, ssh_timeout=300):
        c = FakeCluster()
        state = {"probes_after_start": 0}
        base = {"vda", "vdb"}

        def guest_disks(vm_ip, ssh_config):
            if not any(e.startswith("start:") for e in c.events):
                return set(base)                                # before the restart
            state["probes_after_start"] += 1
            if state["probes_after_start"] <= unreachable_probes:
                return None                                     # unreachable / refused
            return base | {f"sd{chr(ord('a') + i)}" for i in range(visible_after_ssh)}

        with contextlib.ExitStack() as st:
            st.enter_context(mock.patch.object(disk_ops, "run_cmd", c.run_cmd))
            st.enter_context(mock.patch.object(disk_ops, "create_pvc", return_value=True))
            st.enter_context(mock.patch.object(disk_ops.time, "time", c.time))
            st.enter_context(mock.patch.object(disk_ops.time, "sleep", c.sleep))
            st.enter_context(mock.patch.object(disk_ops, "get_vm_ip", return_value="10.0.0.9"))
            st.enter_context(mock.patch.object(disk_ops, "wait_for_vm_ip", return_value="10.0.0.9"))
            st.enter_context(mock.patch.object(disk_ops, "get_disk_devices", guest_disks))
            result = disk_ops.coldplug_disks(
                NS, VM, 4, "1Gi", "sc", self.SSH, False, 60, LOG, parallel=True,
                validation_retries=retries, validation_interval=10, ssh_ready_timeout=ssh_timeout)
        return result

    def test_slow_guest_boot_does_not_consume_disk_check_retries(self):
        # 6 unreachable probes would exhaust --validation-retries 2 if they counted
        r = self.run_with_guest(unreachable_probes=6, retries=2)
        self.assertTrue(r["success"], r["errors"])
        self.assertEqual((r["disks_attached"], r["disks_validated"]), (4, 4))
        self.assertGreater(r["ssh_ready_time"], 0)

    def test_guest_that_never_accepts_ssh_fails_with_a_clear_error(self):
        r = self.run_with_guest(unreachable_probes=10_000, ssh_timeout=20)
        self.assertFalse(r["success"])
        self.assertEqual(r["disks_validated"], 0)
        self.assertTrue(any("did not accept SSH within 20s" in e for e in r["errors"]), r["errors"])

    def test_missing_disks_after_ssh_is_up_logs_what_the_guest_sees(self):
        with self.assertLogs(LOG, level="INFO") as logs:
            r = self.run_with_guest(unreachable_probes=1, visible_after_ssh=1, retries=2)
        self.assertFalse(r["success"])
        text = "\n".join(logs.output)
        self.assertIn("guest disks", text)
        self.assertIn("baseline", text)
        self.assertIn("1 new", text)

    def test_wait_for_ssh_returns_elapsed_or_none(self):
        clock = FakeCluster()
        probes = iter([None, None, set(), {"vda"}])
        with mock.patch.object(disk_ops, "get_disk_devices", lambda *a: next(probes)), \
                mock.patch.object(disk_ops.time, "time", clock.time), \
                mock.patch.object(disk_ops.time, "sleep", clock.sleep):
            self.assertAlmostEqual(disk_ops.wait_for_ssh("ip", {}, 60), 6, delta=1)   # 2 misses x 3s
        with mock.patch.object(disk_ops, "get_disk_devices", lambda *a: None), \
                mock.patch.object(disk_ops.time, "time", clock.time), \
                mock.patch.object(disk_ops.time, "sleep", clock.sleep):
            self.assertIsNone(disk_ops.wait_for_ssh("ip", {}, 10))


class BaselineTimingTests(unittest.TestCase):
    """A slow baseline read (waiting on the guest's SSH) is reported on its own, not in total_time."""
    SSH = GuestValidationTests.SSH

    def run_op(self, op, baseline_cost=25):
        c = FakeCluster()

        def slow_baseline(vm_ip, ssh_config, logger=None, settle_timeout=60):
            c.sleep(baseline_cost)                      # time passes on the shared fake clock
            return {"vda"}

        def guest(vm_ip, ssh_config):
            return {"vda", "sda", "sdb", "sdc", "sdd"}

        with contextlib.ExitStack() as st:
            st.enter_context(mock.patch.object(disk_ops, "run_cmd", c.run_cmd))
            st.enter_context(mock.patch.object(disk_ops, "create_pvc", return_value=True))
            st.enter_context(mock.patch.object(disk_ops.time, "time", c.time))
            st.enter_context(mock.patch.object(disk_ops.time, "sleep", c.sleep))
            st.enter_context(mock.patch.object(disk_ops, "get_vm_ip", return_value="10.0.0.9"))
            st.enter_context(mock.patch.object(disk_ops, "wait_for_vm_ip", return_value="10.0.0.9"))
            st.enter_context(mock.patch.object(disk_ops, "get_baseline_disks", slow_baseline))
            st.enter_context(mock.patch.object(disk_ops, "get_disk_devices", guest))
            if op == "coldplug":
                return disk_ops.coldplug_disks(NS, VM, 4, "1Gi", "sc", self.SSH, False, 60, LOG, parallel=True)
            return disk_ops.hotplug_disks(NS, VM, 4, "1Gi", "sc", "10.0.0.9", self.SSH, False, 60, LOG, parallel=True)

    def test_baseline_is_timed_separately_and_excluded_from_total(self):
        for op in ("hotplug", "coldplug"):
            with self.subTest(op=op):
                r = self.run_op(op, baseline_cost=25)
                self.assertGreaterEqual(r["baseline_time"], 25)
                # total_time must not contain the 25s baseline: compare with a zero-cost baseline run
                fast = self.run_op(op, baseline_cost=0)
                self.assertAlmostEqual(r["total_time"], fast["total_time"], delta=3)
                self.assertEqual(fast["baseline_time"], 0)

    def test_baseline_time_is_aggregated(self):
        rows = [{"namespace": "n", "operation": op, "success": True, "disks_attached": 1, "disks_validated": 1,
                 "api_attach_time": 1, "volume_ready_time": 1, "vm_boot_time": 1, "validation_time": 1,
                 "total_time": 9, "baseline_time": b} for op in ("hotplug", "coldplug") for b in (4, 6)]
        agg = disk_ops.aggregate_results(rows, {})
        for op in ("hotplug", "coldplug"):
            self.assertEqual(agg[op]["avg_baseline_time"], 5)
            self.assertEqual(agg[op]["p50_baseline_time"], 4)


if __name__ == "__main__":
    unittest.main()
