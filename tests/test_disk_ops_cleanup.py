"""disk-ops cleanup: batched/parallel deletion and --cleanup-only."""
import contextlib
import importlib.util
import io
import logging
import pathlib
import sys
import unittest
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

spec = importlib.util.spec_from_file_location(
    "disk_ops_cleanup", ROOT / "disk-ops-benchmark/measure-disk-ops.py")
disk_ops = importlib.util.module_from_spec(spec)
spec.loader.exec_module(disk_ops)

LOG = logging.getLogger("cleanup-test")


class Clock:
    def __init__(self):
        self.now = 0.0

    def time(self):
        return self.now

    def sleep(self, s):
        self.now += s


class FakeCluster:
    """Namespaces with PVCs; deletions complete `delete_delay` seconds later."""

    def __init__(self, n=60, delete_delay=20, pvcs=None, vm_has=None, stuck=()):
        self.clock = Clock()
        self.delay = delete_delay
        self.ns = {f"disk-ops-{i}": None for i in range(1, n + 1)}      # name -> delete_at
        self.pvcs = {k: list(v) for k, v in (pvcs or {}).items()}      # ns -> [pvc]
        self.pvc_delete_at = {}                                          # (ns,pvc) -> t
        self.vm_has = vm_has or {}                                       # ns -> [claims in VM]
        self.stuck = set(stuck)
        self.cmds = []

    def _tick(self):
        t = self.clock.now
        for name in [n for n, at in self.ns.items() if at is not None and t >= at]:
            del self.ns[name]
        for key, at in list(self.pvc_delete_at.items()):
            if t >= at and key not in self.stuck:
                self.pvcs[key[0]].remove(key[1])
                del self.pvc_delete_at[key]

    def run_cmd(self, cmd, timeout=60):
        self._tick()
        self.cmds.append(cmd)
        if cmd.startswith("kubectl get namespaces"):
            return 0, " ".join(self.ns), ""
        if cmd.startswith("kubectl delete namespace"):
            assert "--wait=false" in cmd
            for name in cmd.split()[3:]:
                if name.startswith("--"):
                    break
                if name in self.ns and self.ns[name] is None:
                    self.ns[name] = self.clock.now + self.delay
            return 0, "", ""
        if cmd.startswith("kubectl get pvc -n"):
            ns = cmd.split()[4]
            return 0, " ".join(self.pvcs.get(ns, [])), ""
        if cmd.startswith("kubectl get vm"):
            ns = cmd.split()[5]
            return 0, " ".join(self.vm_has.get(ns, [])), ""
        if cmd.startswith("kubectl delete pvc"):
            parts = cmd.split()
            ns = parts[parts.index("-n") + 1]
            for p in parts[3:parts.index("-n")]:
                self.pvc_delete_at[(ns, p)] = self.clock.now + self.delay
            return 0, "", ""
        if cmd.startswith("virtctl removevolume"):
            return 0, "", ""
        return 0, "", ""

    def patches(self):
        return (mock.patch.object(disk_ops, "run_cmd", self.run_cmd),
                mock.patch.object(disk_ops.time, "time", self.clock.time),
                mock.patch.object(disk_ops.time, "sleep", self.clock.sleep))


def run(cluster, fn, *a, **k):
    with contextlib.ExitStack() as st:
        for p in cluster.patches():
            st.enter_context(p)
        return fn(*a, **k)


class NamespaceCleanupTests(unittest.TestCase):
    def test_60_namespaces_deleted_with_few_batched_calls_and_one_wait(self):
        c = FakeCluster(n=60, delete_delay=40)
        targets = list(c.ns)
        ok = run(c, disk_ops.run_cleanup, targets, "vm", True, 20, 600, LOG)
        self.assertTrue(ok)
        self.assertEqual(c.ns, {})
        deletes = [x for x in c.cmds if x.startswith("kubectl delete namespace")]
        self.assertLessEqual(len(deletes), 2)                         # 60 / chunk of 50
        self.assertFalse([x for x in c.cmds if "delete vm" in x])     # no per-VM serial deletes
        # all deletions overlapped: total time ~ one delay, not 60 x delay
        self.assertLess(c.clock.now, 60)

    def test_only_existing_target_namespaces_are_touched(self):
        c = FakeCluster(n=3)
        targets = ["disk-ops-1", "disk-ops-2", "disk-ops-9"]
        run(c, disk_ops.run_cleanup, targets, "vm", True, 5, 600, LOG)
        self.assertEqual(list(c.ns), ["disk-ops-3"])
        deleted = [x for x in c.cmds if x.startswith("kubectl delete namespace")][0]
        self.assertNotIn("disk-ops-9", deleted)

    def test_nothing_to_do_is_success(self):
        c = FakeCluster(n=0)
        self.assertTrue(run(c, disk_ops.run_cleanup, ["disk-ops-1"], "vm", True, 5, 600, LOG))
        self.assertFalse([x for x in c.cmds if x.startswith("kubectl delete")])

    def test_timeout_reports_failure_and_stuck_namespaces(self):
        c = FakeCluster(n=2, delete_delay=10_000)
        with self.assertLogs(LOG, level="WARNING") as logs:
            ok = run(c, disk_ops.run_cleanup, list(c.ns), "vm", True, 5, 30, LOG)
        self.assertFalse(ok)
        self.assertIn("still terminating", "\n".join(logs.output))

    def test_unreachable_cluster_fails_cleanly(self):
        with mock.patch.object(disk_ops, "run_cmd", return_value=(1, "", "refused")):
            self.assertFalse(disk_ops.run_cleanup(["disk-ops-1"], "vm", True, 5, 10, LOG))


class DiskCleanupTests(unittest.TestCase):
    def make(self, **kw):
        pvcs = {"disk-ops-1": ["hotplug-disk-aaa", "coldplug-disk-bbb", "user-data-pvc", "rootdisk"],
                "disk-ops-2": ["hotplug-disk-ccc"]}
        return FakeCluster(n=2, pvcs=pvcs, vm_has={"disk-ops-1": ["hotplug-disk-aaa", "rootdisk"],
                                                   "disk-ops-2": []}, **kw)

    def test_only_benchmark_pvcs_deleted_in_one_call_per_namespace(self):
        c = self.make()
        ok = run(c, disk_ops.run_cleanup, ["disk-ops-1", "disk-ops-2"], "vm", False, 5, 600, LOG)
        self.assertTrue(ok)
        self.assertEqual(sorted(c.pvcs["disk-ops-1"]), ["rootdisk", "user-data-pvc"])
        self.assertEqual(c.pvcs["disk-ops-2"], [])
        pvc_deletes = [x for x in c.cmds if x.startswith("kubectl delete pvc")]
        self.assertEqual(len(pvc_deletes), 2)                         # one per namespace
        self.assertNotIn("namespace", " ".join(pvc_deletes))

    def test_removevolume_only_for_pvcs_the_vm_references(self):
        c = self.make()
        run(c, disk_ops.run_cleanup, ["disk-ops-1", "disk-ops-2"], "vm", False, 5, 600, LOG)
        removes = [x for x in c.cmds if x.startswith("virtctl removevolume")]
        self.assertEqual(len(removes), 1)
        self.assertIn("hotplug-disk-aaa", removes[0])

    def test_runs_across_namespaces_concurrently(self):
        import threading
        barrier = threading.Barrier(2, timeout=5)    # only passes if 2 run at once

        def fake(ns, vm, timeout, logger):
            barrier.wait()
            return 1, []
        with mock.patch.object(disk_ops, "cleanup_disks_in_namespace", fake):
            ok = disk_ops.run_cleanup(["disk-ops-1", "disk-ops-2"], "vm", False, 2, 60, LOG)
        self.assertTrue(ok)

    def test_concurrency_one_would_be_sequential(self):
        import threading
        barrier = threading.Barrier(2, timeout=0.3)

        def fake(ns, vm, timeout, logger):
            barrier.wait()
            return 1, []
        with mock.patch.object(disk_ops, "cleanup_disks_in_namespace", fake):
            ok = disk_ops.run_cleanup(["disk-ops-1", "disk-ops-2"], "vm", False, 1, 60, LOG)
        self.assertFalse(ok)       # barrier broke: they did not overlap

    def test_stuck_pvc_is_reported(self):
        c = self.make(stuck={("disk-ops-1", "coldplug-disk-bbb")})
        with self.assertLogs(LOG, level="WARNING") as logs:
            ok = run(c, disk_ops.run_cleanup, ["disk-ops-1"], "vm", False, 5, 20, LOG)
        self.assertFalse(ok)
        self.assertIn("disk-ops-1/coldplug-disk-bbb", "\n".join(logs.output))


class ArgsTests(unittest.TestCase):
    def parse(self, *a):
        with mock.patch.object(sys, "argv", ["x", *a]):
            return disk_ops.parse_args()

    def test_cleanup_only_needs_no_storage_class(self):
        a = self.parse("--start", "1", "--end", "5", "--cleanup-only")
        self.assertTrue(a.cleanup_only)
        self.assertFalse(a.delete_vms)
        self.assertEqual(a.cleanup_timeout, 600)

    def test_storage_class_still_required_for_a_normal_run(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            self.parse("--start", "1", "--end", "5")


class MainCleanupOnlyTests(unittest.TestCase):
    def test_cleanup_only_skips_ssh_pod_and_tests(self):
        argv = ["x", "--start", "1", "--end", "3", "--cleanup-only", "--delete-vms"]
        with mock.patch.object(sys, "argv", argv), \
                mock.patch.object(disk_ops, "run_cleanup", return_value=True) as rc, \
                mock.patch.object(disk_ops, "ensure_ssh_pod") as ssh, \
                mock.patch.object(disk_ops, "process_vm") as pv, \
                self.assertRaises(SystemExit) as ex:
            disk_ops.main()
        self.assertEqual(ex.exception.code, 0)
        targets, vm, delete_vms = rc.call_args.args[:3]
        self.assertEqual(targets, ["disk-ops-1", "disk-ops-2", "disk-ops-3"])
        self.assertTrue(delete_vms)
        ssh.assert_not_called()
        pv.assert_not_called()

    def test_cleanup_only_exit_code_reflects_failure(self):
        argv = ["x", "--start", "1", "--end", "2", "--cleanup-only"]
        with mock.patch.object(sys, "argv", argv), \
                mock.patch.object(disk_ops, "run_cleanup", return_value=False), \
                self.assertRaises(SystemExit) as ex:
            disk_ops.main()
        self.assertEqual(ex.exception.code, 1)


if __name__ == "__main__":
    unittest.main()
