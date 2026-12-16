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


if __name__ == "__main__":
    unittest.main()
