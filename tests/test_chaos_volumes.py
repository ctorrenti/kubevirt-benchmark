"""Chaos benchmark: template volume sizes are honored unless --min-vol-size overrides them."""
import importlib.util
import json
import os
import pathlib
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
SPEC = importlib.util.spec_from_file_location("measure_chaos", ROOT / "chaos-benchmark" / "measure-chaos.py")
chaos = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(chaos)

TEMPLATE = """apiVersion: kubevirt.io/v1
kind: VirtualMachine
metadata:
  name: {{VM_NAME}}
spec:
  dataVolumeTemplates:
    - metadata:
        name: {{VM_NAME}}-root
      spec:
        source:
          blank: {}
        storage:
          resources:
            requests:
              storage: %s
          storageClassName: x
  template:
    spec:
      domain:
        devices:
          disks:
            - name: rootdisk
              disk: {bus: virtio}
      volumes:
        - name: rootdisk
          dataVolume:
            name: {{VM_NAME}}-root
"""


class FakeProc:
    def __init__(self, sink):
        self.sink, self.returncode = sink, 0

    def communicate(self, input=None):
        self.sink.append(yaml.safe_load(input))
        return "", ""


def create(template_storage, volume_size, data_volumes=1):
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "t.yaml")
        with open(path, "w") as f:
            f.write(TEMPLATE % template_storage)
        args = SimpleNamespace(datasource_name="ds", datasource_namespace="ns", vm_memory="1Gi", vm_cpu_cores=1)
        created = []
        with mock.patch("subprocess.Popen", side_effect=lambda *a, **k: FakeProc(created)):
            assert chaos.create_vm_with_data_volumes("vm", "ns", path, "sc", data_volumes, volume_size, args, mock.Mock(), 1)
    sizes = {t["metadata"]["name"]: t["spec"]["storage"]["resources"]["requests"]["storage"]
             for t in created[0]["spec"]["dataVolumeTemplates"]}
    return sizes


class ChaosVolumeSizeTests(unittest.TestCase):
    def test_template_size_is_honored_without_override(self):
        sizes = create("6Gi", None)
        self.assertEqual(sizes["vm-root"], "6Gi")
        self.assertEqual(sizes["vm-data-1"], "6Gi")  # added volume follows the root volume

    def test_override_applies_to_every_volume(self):
        sizes = create("6Gi", "40Gi", data_volumes=2)
        self.assertEqual(set(sizes.values()), {"40Gi"})

    def test_increment_uses_current_size_and_any_unit(self):
        self.assertEqual(chaos.increment_size("6Gi", "10Gi"), "16Gi")
        self.assertEqual(chaos.increment_size("512Mi", "512Mi"), "1Gi")
        self.assertEqual(chaos.increment_size("1Gi", "256Mi"), "1280Mi")

    def test_sizes_need_units_and_default_is_template(self):
        base = ["measure-chaos.py", "--storage-class", "sc", "--concurrency", "1"]
        with mock.patch.object(sys, "argv", base):
            args = chaos.parse_args()
        self.assertIsNone(args.min_vol_size)
        self.assertEqual(args.min_vol_inc_size, "10Gi")
        for bad in (["--min-vol-inc-size", "10"], ["--min-vol-size", "abc"]):
            with mock.patch.object(sys, "argv", base + bad), mock.patch("sys.stderr"), \
                    self.assertRaises(SystemExit):
                chaos.parse_args()


if __name__ == "__main__":
    unittest.main()
