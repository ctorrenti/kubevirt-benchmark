"""--validation-retries / --validation-interval for disk-ops in-VM validation."""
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
    "disk_ops_vr", ROOT / "disk-ops-benchmark/measure-disk-ops.py")
disk_ops = importlib.util.module_from_spec(spec)
spec.loader.exec_module(disk_ops)

LOG = logging.getLogger("test")
REQUIRED = ["--start", "1", "--end", "2", "--storage-class", "sc"]


def parse(*extra):
    with mock.patch.object(sys, "argv", ["x"] + REQUIRED + list(extra)):
        return disk_ops.parse_args()


def run_validate(results, retries, interval):
    """Run validate_with_retries with scripted validate_disk_in_vm results."""
    calls = iter(results)
    with mock.patch.object(disk_ops, "validate_disk_in_vm",
                           side_effect=lambda *a, **k: next(calls)) as v, \
            mock.patch.object(disk_ops.time, "sleep") as sleep:
        out = disk_ops.validate_with_retries(
            "ns", "1.2.3.4", 2, {}, set(), retries, interval, LOG)
    return out, v.call_count, [c.args[0] for c in sleep.call_args_list]


class ArgsTests(unittest.TestCase):
    def test_defaults_unchanged(self):
        a = parse()
        self.assertEqual((a.validation_retries, a.validation_interval), (3, 10))

    def test_custom_values(self):
        a = parse("--validation-retries", "7", "--validation-interval", "2")
        self.assertEqual((a.validation_retries, a.validation_interval), (7, 2))

    def test_rejects_zero_retries_and_negative_interval(self):
        for bad in (["--validation-retries", "0"], ["--validation-interval", "-1"]):
            with self.subTest(bad=bad), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    parse(*bad)


class RetryTests(unittest.TestCase):
    def test_uses_configured_attempts_and_interval(self):
        fail = (False, 0, 1.0)
        (ok, n, t), calls, sleeps = run_validate([fail] * 5, 5, 4)
        self.assertFalse(ok)
        self.assertEqual(calls, 5)
        self.assertEqual(sleeps, [4, 4, 4, 4])  # no sleep after last attempt
        self.assertEqual(t, 5.0)

    def test_stops_on_first_success(self):
        (ok, n, t), calls, sleeps = run_validate(
            [(False, 1, 0.5), (True, 2, 0.5), (True, 2, 0.5)], 6, 3)
        self.assertTrue(ok)
        self.assertEqual((n, calls, sleeps), (2, 2, [3]))

    def test_single_attempt_never_sleeps(self):
        (ok, _, _), calls, sleeps = run_validate([(False, 0, 0.1)], 1, 10)
        self.assertFalse(ok)
        self.assertEqual((calls, sleeps), (1, []))


class BaselineTests(unittest.TestCase):
    """An unreadable baseline must not turn every existing disk into a "new" one."""

    def test_baseline_never_read_is_none_not_empty(self):
        with mock.patch.object(disk_ops, "get_disk_devices", return_value=None), \
                mock.patch.object(disk_ops.time, "sleep"), \
                mock.patch.object(disk_ops.time, "time", side_effect=[0, 1, 2, 70]):
            self.assertIsNone(disk_ops.get_baseline_disks("1.2.3.4", {}, LOG, settle_timeout=60))

    def test_baseline_returns_last_read_when_it_never_settles(self):
        reads = iter([{"vda"}, {"vda", "vdb"}, {"vda"}])
        with mock.patch.object(disk_ops, "get_disk_devices", side_effect=lambda *a: next(reads)), \
                mock.patch.object(disk_ops.time, "sleep"), \
                mock.patch.object(disk_ops.time, "time", side_effect=[0, 1, 2, 3, 70]):
            self.assertEqual(disk_ops.get_baseline_disks("1.2.3.4", {}, LOG, settle_timeout=60), {"vda"})

    def test_validation_without_baseline_fails_without_reading_the_guest(self):
        with mock.patch.object(disk_ops, "get_disk_devices") as read:
            ok, n, _ = disk_ops.validate_disk_in_vm("1.2.3.4", 4, {}, baseline_disks=None, logger=LOG)
        self.assertEqual((ok, n), (False, 0))
        read.assert_not_called()

    def test_retries_stop_at_once_without_baseline(self):
        with mock.patch.object(disk_ops, "validate_disk_in_vm") as v, \
                mock.patch.object(disk_ops.time, "sleep") as sleep:
            ok, n, t = disk_ops.validate_with_retries("ns", "1.2.3.4", 4, {}, None, 5, 4, LOG)
        self.assertEqual((ok, n, t), (False, 0, 0.0))
        v.assert_not_called()
        sleep.assert_not_called()

    def test_validated_count_is_capped_at_expected(self):
        guest = {"vda", "vdb", "sda", "sdb", "sdc", "sdd", "sde"}      # one more than attached
        with mock.patch.object(disk_ops, "get_disk_devices", return_value=guest):
            ok, n, _ = disk_ops.validate_disk_in_vm("1.2.3.4", 4, {}, baseline_disks={"vda", "vdb"}, logger=LOG)
        self.assertEqual((ok, n), (True, 4))

    def test_extra_devices_are_logged_at_info(self):
        guest = {"vda", "sda", "sdb", "sdc"}
        with mock.patch.object(disk_ops, "get_disk_devices", return_value=guest), \
                self.assertLogs("test", level="INFO") as logs:
            disk_ops.validate_disk_in_vm("1.2.3.4", 2, {}, baseline_disks={"vda"}, logger=LOG)
        self.assertIn("3 new", logs.output[0])

    def test_missing_disks_still_report_how_many_were_found(self):
        with mock.patch.object(disk_ops, "get_disk_devices", return_value={"vda", "sda"}):
            ok, n, _ = disk_ops.validate_disk_in_vm("1.2.3.4", 4, {}, baseline_disks={"vda"}, logger=LOG)
        self.assertEqual((ok, n), (False, 1))

    def test_baseline_timeout_default_and_option(self):
        self.assertEqual(parse().baseline_timeout, 60)
        self.assertEqual(parse("--baseline-timeout", "180").baseline_timeout, 180)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            parse("--baseline-timeout", "0")

    def test_baseline_timeout_reaches_the_baseline_read(self):
        with mock.patch.object(disk_ops, "get_baseline_disks", return_value=None) as base, \
                mock.patch.object(disk_ops, "get_vm_ip", return_value="1.2.3.4"), \
                mock.patch.object(disk_ops, "stop_vm", return_value=False):
            disk_ops.coldplug_disks("ns", "vm", 1, "1Gi", "sc", {"user": "u"}, False, 10, LOG,
                                    baseline_timeout=240)
        self.assertEqual(base.call_args.args[3], 240)


if __name__ == "__main__":
    unittest.main()
