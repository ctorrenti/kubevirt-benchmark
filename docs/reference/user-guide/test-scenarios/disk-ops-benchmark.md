# Disk Operations Benchmark

Tests disk hotplug and coldplug performance for KubeVirt VMs.

**Use Case**: Measure disk attach/detach times for running and stopped VMs with in-VM validation.

## Operations

| Operation | Description | VM State |
|-----------|-------------|----------|
| `hotplug` | Attach disk to running VM | Running |
| `coldplug` | Attach disk to stopped VM, then start | Stopped |
| `all` | Run both hotplug and coldplug | Both |

## Basic Usage

### virtbench CLI

```bash
# Create VMs and hotplug 3 disks
virtbench disk-ops --start 1 --end 10 --storage-class px-csi --disks 3 \
  --create-vms --save-results

# Coldplug test (creates VMs, stops them, attaches disk, starts them)
virtbench disk-ops --start 1 --end 5 --storage-class px-csi \
  --operation coldplug --create-vms --save-results

# Clean up a previous run: just its disks, or its namespaces and VMs too
virtbench disk-ops --start 1 --end 60 --cleanup-only
virtbench disk-ops --start 1 --end 60 --cleanup-only --delete-vms

# All operations with unplug test and cleanup
virtbench disk-ops --start 1 --end 10 --storage-class px-csi \
  --operation all --create-vms --test-unplug --cleanup
```

### Python Script

```bash
cd disk-ops-benchmark

python3 measure-disk-ops.py \
  --start 1 --end 10 \
  --storage-class px-csi \
  --operation hotplug \
  --disks 3 \
  --create-vms \
  --save-results
```

## Validation Modes

In-VM validation runs `lsblk` over SSH to confirm each disk is visible inside the
guest. SSH goes through a **persistent helper pod** (`--ssh-pod`, default
`ssh-test-pod` in the `default` namespace) that has `sshpass` installed — the pod
is auto-created if it doesn't exist and reused across runs. Authentication is
password-based (`--vm-user` / `--vm-password`).

- **`--create-vms`** — VMs are provisioned with `--vm-password` baked into their
  cloud-init, so validation works out of the box.
- **Pre-existing VMs** — pass `--vm-user` / `--vm-password` matching the password
  those VMs already accept (and ensure their `sshd` allows password auth).
- **`--skip-validation`** — skip the in-VM SSH check entirely and rely only on
  API-level volume status. No helper pod is created.

## Configuration Options

### Operation Settings

| Option | Default | Description |
|--------|---------|-------------|
| `--start` | (required) | Start namespace index |
| `--end` | (required) | End namespace index |
| `--storage-class` | (required) | Storage class for PVCs |
| `--operation` | `all` | Operation: `hotplug`, `coldplug`, `all` |
| `--disks` | `1` | Number of disks per VM |
| `--disk-size` | `10Gi` | Disk size |
| `--test-unplug` | `false` | Also test disk removal |

### VM Settings

| Option | Default | Description |
|--------|---------|-------------|
| `--namespace-prefix` | `disk-ops` | Namespace prefix |
| `--vm-name` | `disk-ops-vm` | VM name |
| `--vm-template` | `disk-ops-benchmark/vm-template.yaml` | VM template file (used with `--create-vms`) |
| `--vm-user` | `cloud-user` | VM SSH user for in-VM validation |
| `--vm-password` | `changeme` | VM SSH password for in-VM validation |
| `--ssh-pod` | `ssh-test-pod` | Persistent SSH helper pod with `sshpass` (auto-created if missing) |
| `--ssh-pod-ns` | `default` | SSH helper pod namespace |
| `--create-vms` | `false` | Create VMs before testing |

### Execution Settings

| Option | Default | Description |
|--------|---------|-------------|
| `--concurrency` | `10` | Max concurrent operations |
| `--attach-timeout` | `300` | Per-VM wait for the new disks (seconds). Hotplug: each volume reaching Ready. Coldplug: disks appearing in the VM template, then in the restarted VMI. A VM that exceeds it fails, so raise it on slow storage |
| `--vm-timeout` | `600` | With `--create-vms`: seconds for created VMs to reach Running, including image import. Does not apply to disk waits (see `--attach-timeout`) |
| `--skip-validation` | `false` | Skip in-VM validation |
| `--validation-retries` | `3` | Attempts to see the new disks inside the VM before failing |
| `--validation-interval` | `10` | Seconds to wait between validation attempts |
| `--baseline-timeout` | `60` | Seconds to wait for the guest to answer SSH and report a stable disk list before the operation (reported as `baseline_time`, not part of Total). If it never does, validation fails for that VM instead of guessing. Raise it when many VMs are probed at once |
| `--power-timeout` | `300` | Coldplug: seconds to wait for the VM to stop, and again for it to start and reach Running. The start wait is the Boot metric and includes attaching every disk on the node. Raise it if Boot fails at exactly this value |
| `--ssh-ready-timeout` | `300` | Coldplug: seconds to wait for the restarted guest to accept SSH before its disks are checked. Not counted against `--validation-retries` |

### Output Settings

| Option | Default | Description |
|--------|---------|-------------|
| `--results-dir` | `results` | Base results directory |
| `--save-results` | `false` | Save results to JSON/CSV |
| `--px-version` | `px-unknown` | Storage driver/version label for the results folder |
| `--disk-type` | `1-disk` | Disk type label for the results folder |
| `--cleanup` | `false` | After the test, remove the disks it added (and the VMs and namespaces too with `--create-vms`) |
| `--cleanup-only` | `false` | Only clean up a previous run in `--start`..`--end`; no VMs created, no tests run. `--storage-class` is not needed |
| `--delete-vms` | `false` | Cleanup deletes whole namespaces, VMs included (implied by `--cleanup` with `--create-vms`) |
| `--cleanup-timeout` | `600` | Seconds to wait for cleanup deletions to finish |

## Metrics

### Hotplug Metrics

| Metric | Description |
|--------|-------------|
| `api_attach_time` | Time for `virtctl addvolume` API call |
| `volume_ready_time` | Time until the VMI reports every new disk ready (volumeStatus phase `Ready`, or a target device when there is no phase). Polled once per second, one `kubectl` call per VM per poll |
| `volume_phases` | Per volume phase (`listed`, `Pending`, `AttachedToNode`, `MountedToPod`, `Ready`, ...): seconds from the `addvolume` request until the VM's slowest disk first reached it. `listed` is when the disk first appeared in the VMI status, which is what `volume_ready_time` measured in earlier versions. Summarised across VMs as `phases` (avg, p50, p90, p95, p99, max) in the results, console and dashboard. Resolution is the 1s poll interval, and a phase is only recorded if a poll lands in it, so short phases are missing for some VMs. Each row shows `n`, the number of VMs it was seen on; compare rows only when `n` is similar |
| `baseline_time` | Time spent reading the guest's disks before the hotplug (it waits on the guest's SSH). Not included in `total_time` |
| `validation_time` | Time to verify disk in VM via SSH |
| `total_time` | End-to-end hotplug time, starting after the baseline read |

### Coldplug Metrics

| Metric | Description |
|--------|-------------|
| `api_attach_time` | Time to attach disk to stopped VM |
| `vm_boot_time` | Time from `virtctl start` until the new VMI is Running (limit: `--power-timeout`) |
| `volume_ready_time` | Time from `virtctl start` until every new disk is Ready in the new VMI (limit: `--attach-timeout`, counted from Running). Measured in the same loop as the boot, so it can finish before or after `vm_boot_time` |
| `volume_phases` | Per volume phase (`listed`, `Pending`, `AttachedToNode`, `MountedToPod`, `Ready`, ...): seconds from the `virtctl start` request until the VM's slowest disk first reached it. Summarised across VMs as `phases` (avg, p50, p90, p95, p99, max) in the results, console and dashboard. Resolution is the 1s poll interval, and a phase is only recorded if a poll lands in it, so short phases are missing for some VMs. Each row shows `n`, the number of VMs it was seen on; compare rows only when `n` is similar. This separates the node staging the volumes (`MountedToPod`) from the rest of the boot |
| `ssh_ready_time` | Time from the VMI reaching Running until the guest accepts SSH |
| `baseline_time` | Time spent reading the guest's disks before the VM is stopped (it waits on the guest's SSH). Not included in `total_time` |
| `validation_time` | Time to verify disk in VM via SSH |
| `total_time` | End-to-end coldplug time, starting after the baseline read |

## Interpreting Results

### Read these first

- **Success rate before timings.** A failed operation still contributes the time it spent, so a timeout appears as roughly the timeout value in the averages, in P90/P95/P99 and in Max. Compare runs only when success is 100%, or use P50.
- **P50 is the typical VM, P95 and P99 are the tail, Max is the single slowest VM.** A wide gap between P50 and P95 means the storage or node is inconsistent under load. Max is one VM, so it is often a timeout or a one-off. P99 needs about 100 VMs to be meaningful: with fewer, P99 and Max are the same value, and with fewer than 20 VMs P95 equals them too.
- **Baseline is separate.** It is the guest disk read taken before the operation and is never part of `Total`.
- **Check the disk counts.** `Disks Attached` (confirmed in the VMI) below `Disks Accepted` (coldplug) means disks were requested but never became ready. `Disks Validated` below `Disks Attached` means the VMI had them but the guest did not show them.

### What each measurement covers

| | Clock covers | Tells you about |
|---|---|---|
| `API` | The `virtctl addvolume` calls | The Kubernetes/KubeVirt control plane. Normally well under a second; if it grows with load, the API server or virt-controller is the limit |
| `Volume Ready` | Hotplug: after the API calls until every new disk is Ready. Coldplug: from `virtctl start` until every new disk is Ready in the new VMI | The storage cost: provisioning, attach and node staging |
| `Volume phases` | When the slowest disk reached each phase | Where `Volume Ready` was spent. `MountedToPod` is the node staging the volume and is usually the largest share |
| `Boot` (coldplug) | `virtctl start` until the new VMI is Running | VM start-up including scheduling and volume staging. A value equal to `--power-timeout` means the start timed out |
| `SSH Ready` (coldplug) | VMI Running until the guest accepts SSH | Guest OS boot, not storage |
| `validation` | Checking the disks inside the guest over SSH | Guest visibility; small unless retries were needed |
| `Total` | After the baseline: everything in the operation | End-to-end time. For coldplug it also includes the stop, PVC creation and the wait for the VM template to update, which are not reported separately |

### Phase Time (whole phase, not per VM)

`Hotplug Phase Time` and `Coldplug Phase Time` (`wall_time` in the results) are the time the whole phase took: from the first VM starting the operation to the last VM finishing it. Every other time in the summary is per VM. The phase time includes each VM's baseline read and is stored as `wall_time` in the `hotplug` and `coldplug` sections of the results JSON.

- With `--operation all`, each worker does a VM's hotplug and then its coldplug. When `--concurrency` is lower than the VM count, a late VM's hotplug can overlap an early VM's coldplug, so the two phase times can overlap and should not be added together.
- It depends on `--concurrency`: the same per-VM times give a longer phase at lower concurrency.
- Results saved before this existed have no phase time, and the dashboard omits the row.

### Comparing hotplug and coldplug

- **Storage cost:** hotplug `Volume Ready` against coldplug `Volume Ready`. Both include the node staging the volumes.
- **Guest cost:** `SSH Ready` exists only in coldplug and is the guest OS boot.
- **Control-plane health:** `API` in both flows.
- **What limits you:** whichever of `Volume Ready`, `Boot` or `SSH Ready` grows as `--concurrency` or the VM count goes up.

### Reading a failure

| Symptom | Likely meaning |
|---|---|
| Hotplug `Volume Ready` at exactly `--attach-timeout` | The volumes never reached Ready on the node. Look at the `hp-volume` pod events for `FailedMapVolume` / `FailedAttachVolume` |
| Coldplug `Boot` at exactly `--power-timeout` | The VM did not reach Running in time, often waiting for its new volumes. Check the virt-launcher and `hp-volume` pods |
| Coldplug `Guest did not accept SSH within Ns` | The VM is Running but the guest never answered. Check the guest console log (`kubectl logs <virt-launcher> -c guest-console-log`); this is a guest or network problem, not storage |
| `0/N` disks attached, never a partial count | The disks of one VM are staged together, so one failing volume blocks them all. Treat it as a node or storage problem |
| Attached but `Disks Validated` is 0 | The VMI has the disks but the guest did not show them. The log lists the disks the guest saw and the baseline |
| Attached, `Disks Validated` is 0, and the error says the guest's disks could not be read before the operation | The guest did not answer SSH for the whole baseline wait (`--baseline-timeout`, default 60s), usually because many VMs were probed at once. Without a baseline, new disks cannot be told apart from the disks the VM already had, so validation fails instead of guessing. The disks may well be fine: check them by hand, or raise `--baseline-timeout` or rerun with lower `--concurrency` |
| Healthy at first, failing everywhere later | Something accumulates per node, such as the number of attached LUNs or paths. See below |

### Sizing the test

Every volume is a device on the node. With block storage over Fibre Channel or iSCSI, a host has limits on the LUNs and paths it can discover. If a run starts healthy and then fails on every node with discovery errors (for example `fc discovery failed ... no devices found`), compare the number of volumes the run creates with what the nodes can attach. Count the VM root disks too: roughly `VMs x (1 + 2 x disks per VM)` volumes, spread over the worker nodes, for `--operation all`. Check the host's LUN and SCSI scan limits before raising the VM count.

## Validation

The benchmark validates disk attachment at two levels:

1. **API Level**: Checks volume appears in `vmi.status.volumeStatus`
2. **VM Level**: SSH into VM and verify disk via `lsblk`

Validation ensures the disk is actually usable inside the VM, not just attached at the API level.

## Results

### Output Structure

```
results/{px-version}/{disk-type}/{timestamp}_disk_ops_benchmark_{start}-{end}/
├── disk_ops_results.json    # Full results with per-VM data
└── disk_ops_summary.csv     # CSV summary
```

The `{px-version}` and `{disk-type}` segments come from `--px-version` and
`--disk-type`, keeping the layout compatible with the results dashboard.

### Sample Output

```
======================================================================
DISK OPERATIONS BENCHMARK RESULTS
======================================================================

HOTPLUG:
  Success Rate:      10/10 (100.0%)
  Disks Attached:    30
  Disks Validated:   30
  Avg API Time:      1.25s
  Avg Volume Ready:  3.50s
  Avg Total Time:    7.20s
  Hotplug Phase Time: 38.40s (first VM start -> last VM done, all 10 VMs)

COLDPLUG:
  Success Rate:      10/10 (100.0%)
  Disks Attached:    30
  Disks Validated:   30
  Avg API Time:      0.80s
  Avg VM Boot Time:  45.00s
  Avg Total Time:    52.30s
  Coldplug Phase Time: 96.10s (first VM start -> last VM done, all 10 VMs)
======================================================================
```

### View in Dashboard

```bash
cd dashboard
python3 generate_dashboard.py --base-dir ../results
open output/dashboard.html
```

The dashboard shows:
- KPI cards (Hotplug/Coldplug avg time, success rate)
- Time breakdown chart (API, Volume Ready/Boot, Validation)
- Per-VM results table with validation status

