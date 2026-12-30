#!/usr/bin/env python3
"""
Disk Operations Benchmark - Hotplug/Coldplug disk performance testing for KubeVirt VMs.

Measures:
- Hotplug: Attach disk to running VM
- Coldplug: Attach disk to stopped VM, then start
- Validation: Verify disk appears inside VM via SSH
"""

import argparse
import json
import logging
import os
import re
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from typing import Dict, List, Optional, Tuple

# Reuse the shared SSH helper that runs `kubectl exec` into a persistent
# sshpass-equipped pod (same approach as the FIO benchmark).
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utils.common import ssh_exec_command, percentile

# Constants
DEFAULT_NAMESPACE_PREFIX = 'disk-ops'
DEFAULT_VM_NAME = 'disk-ops-vm'
DEFAULT_VM_TEMPLATE = 'vm-template.yaml'
DEFAULT_DISK_SIZE = '10Gi'
DEFAULT_CONCURRENCY = 10
DEFAULT_SSH_TIMEOUT = 120
DEFAULT_ATTACH_TIMEOUT = 300
DEFAULT_VM_TIMEOUT = 600
DEFAULT_VALIDATION_RETRIES = 3
DEFAULT_VALIDATION_INTERVAL = 10
DEFAULT_SSH_READY_TIMEOUT = 300
DEFAULT_POWER_TIMEOUT = 300
DEFAULT_BASELINE_TIMEOUT = 60
# Volume phases in the order a disk moves through them; shown in this order everywhere.
# Phases not listed here (e.g. a failure state) come after, by average time.
VOLUME_PHASE_ORDER = ("listed", "Pending", "Bound", "AttachedToNode", "MountedToPod", "Ready")
DEFAULT_CLEANUP_TIMEOUT = 600
# PVC name prefixes this benchmark creates (see hotplug_disks / coldplug_disks)
DISK_PVC_PREFIXES = ('hotplug-disk-', 'coldplug-disk-')
DEFAULT_VM_USER = 'cloud-user'
DEFAULT_VM_PASSWORD = 'changeme'
DEFAULT_SSH_POD = 'ssh-test-pod'
DEFAULT_SSH_POD_NS = 'default'


def parse_args():
    parser = argparse.ArgumentParser(
        description='Disk Operations Benchmark - Test hotplug/coldplug performance',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Hotplug 3 disks to 10 VMs
  python3 measure-disk-ops.py --start 1 --end 10 --operation hotplug --disks 3

  # Coldplug 1 disk to 5 VMs
  python3 measure-disk-ops.py --start 1 --end 5 --operation coldplug --disks 1

  # Both operations with unplug test
  python3 measure-disk-ops.py --start 1 --end 10 --operation all --disks 2 --test-unplug
        """
    )

    # Required arguments
    parser.add_argument('--start', '-s', type=int, required=True, help='Start namespace index')
    parser.add_argument('--end', '-e', type=int, required=True, help='End namespace index')
    parser.add_argument('--storage-class', type=str, default=None,
                        help='Storage class for PVCs (required unless --cleanup-only)')

    # Operation settings
    parser.add_argument('--operation', type=str, default='all',
                        choices=['hotplug', 'coldplug', 'all'],
                        help='Operation type (default: all)')
    parser.add_argument('--disks', type=int, default=1, help='Number of disks per VM (default: 1)')
    parser.add_argument('--disk-size', type=str, default=DEFAULT_DISK_SIZE, help='Disk size (default: 10Gi)')
    parser.add_argument('--parallel-attach', action='store_true',
                        help='Attach all disks in parallel (default: sequential)')
    parser.add_argument('--test-unplug', action='store_true', help='Also test disk removal')

    # VM settings
    parser.add_argument('--namespace-prefix', type=str, default=DEFAULT_NAMESPACE_PREFIX)
    parser.add_argument('--vm-name', type=str, default=DEFAULT_VM_NAME)
    parser.add_argument('--vm-template', type=str, default=DEFAULT_VM_TEMPLATE, help='VM template YAML')
    parser.add_argument('--vm-user', type=str, default=DEFAULT_VM_USER, help='VM SSH user (default: cloud-user)')
    parser.add_argument('--vm-password', type=str, default=DEFAULT_VM_PASSWORD,
                        help='VM SSH password for in-VM validation (default: changeme)')
    parser.add_argument('--ssh-pod', type=str, default=DEFAULT_SSH_POD,
                        help='Persistent SSH helper pod with sshpass (auto-created if missing)')
    parser.add_argument('--ssh-pod-ns', type=str, default=DEFAULT_SSH_POD_NS, help='SSH helper pod namespace')
    parser.add_argument('--create-vms', action='store_true', help='Create VMs before testing')

    # Execution settings
    parser.add_argument('--concurrency', '-c', type=int, default=DEFAULT_CONCURRENCY)
    parser.add_argument('--attach-timeout', type=int, default=DEFAULT_ATTACH_TIMEOUT,
                        help='Per-VM wait for the new disks (default: 300s). Hotplug: each volume reaching Ready. '
                             'Coldplug: disks appearing in the VM template, then in the restarted VMI. '
                             'Raise it on slow storage')
    parser.add_argument('--vm-timeout', type=int, default=DEFAULT_VM_TIMEOUT,
                        help='Timeout for created VMs to reach Running, incl. image import (default: 600s). '
                             'Does not affect disk waits: see --attach-timeout')
    parser.add_argument('--skip-validation', action='store_true', help='Skip in-VM validation')
    parser.add_argument('--validation-retries', type=int, default=DEFAULT_VALIDATION_RETRIES,
                        help='Attempts to see the new disks inside the VM before failing '
                             f'(default: {DEFAULT_VALIDATION_RETRIES})')
    parser.add_argument('--validation-interval', type=int, default=DEFAULT_VALIDATION_INTERVAL,
                        help='Seconds to wait between validation attempts '
                             f'(default: {DEFAULT_VALIDATION_INTERVAL}s)')

    parser.add_argument('--power-timeout', type=int, default=DEFAULT_POWER_TIMEOUT,
                        help='Coldplug: seconds to wait for the VM to stop, and again for it to '
                             f'start and reach Running (default: {DEFAULT_POWER_TIMEOUT}s). The start wait '
                             'is the "Boot" metric: it includes attaching every disk on the node')
    parser.add_argument('--baseline-timeout', type=int, default=DEFAULT_BASELINE_TIMEOUT,
                        help='Seconds to wait for the guest to answer SSH and report a stable disk list '
                             f'before the operation (default: {DEFAULT_BASELINE_TIMEOUT}s). If it never does, '
                             'validation fails for that VM, since new disks cannot be told apart from existing ones')
    parser.add_argument('--ssh-ready-timeout', type=int, default=DEFAULT_SSH_READY_TIMEOUT,
                        help='Coldplug: seconds to wait for the restarted guest to accept SSH before '
                             f'checking its disks (default: {DEFAULT_SSH_READY_TIMEOUT}s). Not counted '
                             'against --validation-retries')

    # Output settings
    parser.add_argument('--results-dir', type=str, default='results')
    parser.add_argument('--save-results', action='store_true')
    parser.add_argument('--px-version', type=str, default='px-unknown', help='Portworx version for results grouping')
    parser.add_argument('--disk-type', type=str, default=None,
                        help='Disk type label for results grouping (default: <disks>-disk)')
    parser.add_argument('--cleanup', action='store_true',
                        help='After the test, remove the disks it added (and the VMs/namespaces '
                             'too when used with --create-vms)')
    parser.add_argument('--cleanup-only', action='store_true',
                        help='Only clean up a previous run in namespaces --start..--end '
                             '(no VMs created, no tests run). Removes the hotplug-disk-*/coldplug-disk-* '
                             'PVCs; add --delete-vms to delete the namespaces (and so the VMs) as well')
    parser.add_argument('--delete-vms', action='store_true',
                        help='Cleanup deletes the whole namespaces, VMs included '
                             '(implied by --cleanup together with --create-vms)')
    parser.add_argument('--cleanup-timeout', type=int, default=DEFAULT_CLEANUP_TIMEOUT,
                        help=f'Seconds to wait for deletions to finish (default: {DEFAULT_CLEANUP_TIMEOUT}s)')

    # Logging
    parser.add_argument('--log-level', type=str, default='INFO',
                        choices=['DEBUG', 'INFO', 'WARNING', 'ERROR'])
    parser.add_argument('--log-file', type=str, default=None,
                        help='Log file path (logs also go to the console)')

    args = parser.parse_args()
    if not args.cleanup_only and not args.storage_class:
        parser.error('--storage-class is required unless --cleanup-only is given')
    if args.validation_retries < 1:
        parser.error('--validation-retries must be at least 1')
    if args.validation_interval < 0:
        parser.error('--validation-interval must not be negative')
    if args.power_timeout < 1:
        parser.error('--power-timeout must be at least 1')
    if args.baseline_timeout < 1:
        parser.error('--baseline-timeout must be at least 1')
    if args.ssh_ready_timeout < 1:
        parser.error('--ssh-ready-timeout must be at least 1')
    return args


def setup_logging(level: str, log_file: Optional[str] = None) -> logging.Logger:
    handlers = [logging.StreamHandler()]
    if log_file:
        handlers.append(logging.FileHandler(log_file))
    logging.basicConfig(
        level=getattr(logging, level),
        format='%(asctime)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S',
        handlers=handlers
    )
    return logging.getLogger(__name__)





def ensure_ssh_pod(ssh_pod: str, ssh_pod_ns: str, logger, timeout: int = 180) -> Tuple[bool, bool]:
    """
    Ensure a persistent SSH helper pod (with sshpass) is running and usable.

    Reuses the pod if it already exists; otherwise creates it and waits until
    sshpass is installed. Returns (ready, created_by_us).
    """
    def sshpass_ready() -> bool:
        rc, _, _ = run_cmd(f"kubectl exec -n {ssh_pod_ns} {ssh_pod} -- which sshpass", timeout=15)
        return rc == 0

    if sshpass_ready():
        logger.info(f"Using existing SSH helper pod {ssh_pod_ns}/{ssh_pod}")
        return True, False

    created = False
    rc, _, _ = run_cmd(f"kubectl get pod {ssh_pod} -n {ssh_pod_ns}", timeout=15)
    if rc != 0:
        logger.info(f"Creating SSH helper pod {ssh_pod_ns}/{ssh_pod}...")
        run_cmd(f"kubectl create namespace {ssh_pod_ns} --dry-run=client -o yaml | kubectl apply -f -", timeout=20)
        manifest = f"""apiVersion: v1
kind: Pod
metadata:
  name: {ssh_pod}
  namespace: {ssh_pod_ns}
  labels:
    app: kubevirt-perf-test
spec:
  containers:
  - name: ssh-client
    image: alpine:latest
    command: ["/bin/sh", "-c", "apk add --no-cache bash openssh-client sshpass iputils && tail -f /dev/null"]
    resources:
      requests:
        memory: "128Mi"
        cpu: "100m"
      limits:
        memory: "256Mi"
        cpu: "200m"
  restartPolicy: Always
"""
        result = subprocess.run(['kubectl', 'apply', '-f', '-'], input=manifest.encode(), capture_output=True)
        if result.returncode != 0:
            logger.error(f"Failed to create SSH helper pod: {result.stderr.decode().strip()}")
            return False, False
        created = True

    # Pod runs `apk add` on startup; wait until sshpass is actually available.
    start = time.time()
    while time.time() - start < timeout:
        if sshpass_ready():
            logger.info(f"SSH helper pod {ssh_pod_ns}/{ssh_pod} is ready")
            return True, created
        time.sleep(5)

    logger.error(f"SSH helper pod {ssh_pod_ns}/{ssh_pod} not ready after {timeout}s")
    return False, created


def prepare_vm_yaml(template_path: str, vm_name: str, storage_class: str, vm_password: str) -> str:
    """Prepare VM YAML with substituted values."""
    with open(template_path) as f:
        content = f.read()

    replacements = {
        '{{VM_NAME}}': vm_name,
        '{{STORAGE_CLASS}}': storage_class,
        '{{STORAGE_CLASS_NAME}}': storage_class,  # alias used by other repo templates
        '{{VM_PASSWORD}}': vm_password,
    }

    for placeholder, value in replacements.items():
        content = content.replace(placeholder, value)

    return content


def create_namespace(namespace: str) -> bool:
    """Create a namespace if it doesn't exist."""
    cmd = f"kubectl create namespace {namespace} --dry-run=client -o yaml | kubectl apply -f -"
    rc, _, _ = run_cmd(cmd)
    return rc == 0


def deploy_vm(namespace: str, vm_yaml: str, logger) -> bool:
    """Deploy a VM to a namespace."""
    result = subprocess.run(
        f"kubectl apply -n {namespace} -f -",
        shell=True, input=vm_yaml.encode(), capture_output=True
    )
    if result.returncode == 0:
        logger.info(f"[{namespace}] VM deployed")
        return True
    else:
        logger.error(f"[{namespace}] VM deploy failed: {result.stderr.decode()}")
        return False


# VM states that indicate a stuck/failed VM unlikely to recover on its own.
_VM_PROBLEM_HINTS = ('err', 'fail', 'crashloop', 'unschedulable', 'backoff', 'pull')


def wait_for_vms_running(namespaces: List[str], vm_name: str, timeout: int, logger,
                         poll_interval: int = 10) -> List[str]:
    """
    Wait for VMs to reach Running state, reporting live progress.

    Emits a per-cycle breakdown of what the not-yet-running VMs are doing (e.g.
    Provisioning while the disk image imports) so the wait never looks hung, and
    flags VMs stuck in error states. Returns the list of running namespaces.
    """
    running = set()
    warned = set()
    start = time.time()

    logger.info(f"Waiting for {len(namespaces)} VMs to be Running (timeout: {timeout}s)...")

    while time.time() - start < timeout and len(running) < len(namespaces):
        state_counts = {}
        for ns in namespaces:
            if ns in running:
                continue
            vm_status, vmi_phase = get_vm_status(ns, vm_name)
            if vmi_phase == "Running":
                running.add(ns)
                logger.info(f"[{ns}] VM is Running ({len(running)}/{len(namespaces)})")
                continue
            # Prefer the VM's printableStatus (e.g. "Provisioning", "Starting",
            # "WaitingForVolumeBinding") — far more telling than the VMI phase.
            state = vm_status if vm_status not in ("", "Unknown") else (vmi_phase or "Pending")
            state_counts[state] = state_counts.get(state, 0) + 1
            # Surface a likely-stuck VM once, so the user isn't blocked blindly.
            if ns not in warned and any(h in state.lower() for h in _VM_PROBLEM_HINTS):
                logger.warning(f"[{ns}] VM in problem state '{state}' — "
                               f"inspect with: kubectl describe vm {vm_name} -n {ns}")
                warned.add(ns)

        if len(running) < len(namespaces):
            elapsed = int(time.time() - start)
            breakdown = ", ".join(f"{s}={n}" for s, n in sorted(state_counts.items())) or "pending"
            logger.info(f"  ... {len(running)}/{len(namespaces)} Running after {elapsed}s "
                        f"(timeout {timeout}s) | remaining: {breakdown}")
            time.sleep(poll_interval)

    not_running = [ns for ns in namespaces if ns not in running]
    if not_running:
        shown = ", ".join(not_running[:10]) + (" ..." if len(not_running) > 10 else "")
        logger.warning(f"{len(not_running)}/{len(namespaces)} VM(s) not Running after {timeout}s: {shown}")
    return list(running)


def run_cmd(cmd: str, timeout: int = 60) -> Tuple[int, str, str]:
    """Run shell command and return (returncode, stdout, stderr)."""
    try:
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
        return result.returncode, result.stdout.strip(), result.stderr.strip()
    except subprocess.TimeoutExpired:
        return -1, '', 'Command timed out'
    except Exception as e:
        return -1, '', str(e)


def get_vm_status(namespace: str, vm_name: str) -> Tuple[str, str]:
    """Get VM and VMI status. Returns (vm_status, vmi_phase)."""
    rc, out, _ = run_cmd(f"kubectl get vm {vm_name} -n {namespace} -o jsonpath='{{.status.printableStatus}}'")
    vm_status = out if rc == 0 else "Unknown"

    rc, out, _ = run_cmd(f"kubectl get vmi {vm_name} -n {namespace} -o jsonpath='{{.status.phase}}'")
    vmi_phase = out if rc == 0 else "Unknown"

    return vm_status, vmi_phase


def discover_vm_name(namespace: str) -> Optional[str]:
    """Return the name of the (first) VirtualMachine in a namespace, if any.

    Templates may hardcode a VM name instead of honoring {{VM_NAME}}, so the
    deployed name can differ from --vm-name. This lets the caller adopt the real
    name rather than waiting for a VM that doesn't exist.
    """
    rc, out, _ = run_cmd(f"kubectl get vm -n {namespace} -o jsonpath='{{.items[0].metadata.name}}'")
    return out if rc == 0 and out else None


def get_vm_ip(namespace: str, vm_name: str) -> Optional[str]:
    """Get VM IP address."""
    cmd = f"kubectl get vmi {vm_name} -n {namespace} -o jsonpath='{{.status.interfaces[0].ipAddress}}'"
    rc, out, _ = run_cmd(cmd)
    return out if rc == 0 and out else None


def run_ssh_command(vm_ip: str, command: str, ssh_config: Dict, timeout: int = 60) -> Optional[str]:
    """
    Run a command on the VM via the persistent SSH helper pod (password auth).

    Uses the shared ssh_exec_command helper (kubectl exec into the sshpass pod),
    which is far more reliable than spawning a throwaway pod per call.
    Returns stripped stdout, or None if the command produced no usable output.
    """
    rc, stdout, stderr = ssh_exec_command(
        vm_ip, command,
        ssh_config['pod'], ssh_config['pod_ns'],
        ssh_config['user'], ssh_config['password'],
        logger=logging.getLogger(__name__),
        timeout=timeout,
    )
    output = (stdout or '').strip()
    if rc != 0 and not output:
        logging.getLogger(__name__).debug(
            f"SSH to {vm_ip} rc={rc}, stderr={(stderr or '').strip()!r}"
        )
        return None
    return output if output else None


def create_pvc(namespace: str, pvc_name: str, size: str, storage_class: str) -> bool:
    """Create a PVC for hotplug/coldplug."""
    script_dir = os.path.dirname(os.path.abspath(__file__))
    template_path = os.path.join(script_dir, 'pvc-template.yaml')

    with open(template_path) as f:
        yaml_content = f.read()

    yaml_content = yaml_content.replace('DISK_NAME', pvc_name)
    yaml_content = yaml_content.replace('NAMESPACE', namespace)
    yaml_content = yaml_content.replace('DISK_SIZE', size)
    yaml_content = yaml_content.replace('STORAGE_CLASS', storage_class)

    result = subprocess.run(
        ['kubectl', 'apply', '-f', '-'],
        input=yaml_content.encode(), capture_output=True
    )
    return result.returncode == 0


def delete_pvc(namespace: str, pvc_name: str) -> bool:
    """Delete a PVC."""
    rc, _, _ = run_cmd(f"kubectl delete pvc {pvc_name} -n {namespace} --ignore-not-found")
    return rc == 0


def add_volume(namespace: str, vm_name: str, volume_name: str, pvc_name: str, logger=None) -> Tuple[bool, float, str]:
    """Add volume to VM using virtctl. Returns (success, time_taken, error_msg)."""
    start = time.time()
    # virtctl addvolume expects --volume-name to be the PVC name
    cmd = f"virtctl addvolume {vm_name} --volume-name={pvc_name} --persist -n {namespace}"
    rc, out, err = run_cmd(cmd, timeout=60)
    elapsed = time.time() - start
    if rc != 0 and logger:
        logger.error(f"[{namespace}] addvolume failed: {err}")
    return rc == 0, elapsed, err


def remove_volume(namespace: str, vm_name: str, pvc_name: str) -> Tuple[bool, float]:
    """Remove volume from VM using virtctl. Returns (success, time_taken)."""
    start = time.time()
    cmd = f"virtctl removevolume {vm_name} --volume-name={pvc_name} --persist -n {namespace}"
    rc, _, _ = run_cmd(cmd, timeout=60)
    elapsed = time.time() - start
    return rc == 0, elapsed


DEFAULT_VOLUME_POLL_INTERVAL = 1.0


def parse_volume_status(out: str) -> Dict[str, Dict[str, str]]:
    """Parse 'name|phase|target' lines (see wait_for_volumes_ready) into {name: entry}."""
    entries: Dict[str, Dict[str, str]] = {}
    for line in out.splitlines():
        parts = line.split('|')
        if len(parts) >= 3 and parts[0]:
            entries[parts[0]] = {'phase': parts[1], 'target': parts[2]}
    return entries


def record_volume_phases(entries: Dict[str, Dict[str, str]], requested_at: Dict[str, float],
                         ready: Dict[str, float], phases: Dict[str, Dict[str, float]],
                         reasons: Dict[str, str], now: float) -> None:
    """Fold one poll of the VMI's volumeStatus into the per-disk timings (in place).

    `entries` maps volume name -> {'phase', 'target'}; times are seconds since each
    disk's requested_at. 'listed' is when the disk first appeared in volumeStatus.
    """
    for pvc, t0 in requested_at.items():
        if pvc in ready:
            continue
        entry = entries.get(pvc)
        if entry is None:
            continue
        seen = phases[pvc]
        seen.setdefault('listed', now - t0)
        if entry['phase']:
            seen.setdefault(entry['phase'], now - t0)
        why = volume_status_problem(entry)
        if why is None:
            ready[pvc] = now - t0
            seen.setdefault('Ready', now - t0)
        else:
            reasons[pvc] = why


def wait_for_volumes_ready(namespace: str, vm_name: str, requested_at: Dict[str, float],
                           timeout: int, poll_interval: float = DEFAULT_VOLUME_POLL_INTERVAL
                           ) -> Tuple[Dict[str, float], Dict[str, Dict[str, float]], Dict[str, str]]:
    """
    Wait until the VMI reports every disk ready, with ONE kubectl call per poll for
    all of the VM's disks (not one per disk).

    `requested_at` maps pvc name -> time.time() when its addvolume request was issued;
    every time below is seconds since that moment. A disk is ready when its
    volumeStatus phase is 'Ready' (or, with no phase, it has a target device).

    Returns (ready, phases, not_ready):
      ready     pvc -> seconds until the disk was ready
      phases    pvc -> {phase: seconds until that phase was first seen}; 'listed' is when the
                disk first appeared in volumeStatus (the older "ready" signal)
      not_ready pvc -> why it was still not ready at the timeout
    Phase times have the resolution of the poll interval.
    """
    cmd = (f"kubectl get vmi {vm_name} -n {namespace} -o "
           "jsonpath='{range .status.volumeStatus[*]}{.name}{\"|\"}{.phase}{\"|\"}{.target}{\"\\n\"}{end}'")
    ready: Dict[str, float] = {}
    phases: Dict[str, Dict[str, float]] = {pvc: {} for pvc in requested_at}
    reasons: Dict[str, str] = {pvc: "no volumeStatus entry" for pvc in requested_at}
    if not requested_at:
        return ready, phases, {}
    deadline = time.time() + timeout
    while True:
        rc, out, _ = run_cmd(cmd)
        now = time.time()
        if rc == 0:
            record_volume_phases(parse_volume_status(out), requested_at, ready, phases, reasons, now)
        if len(ready) == len(requested_at) or now >= deadline:
            break
        time.sleep(poll_interval)
    return ready, phases, {pvc: why for pvc, why in reasons.items() if pvc not in ready}


def slowest_phase_times(per_disk: List[Dict[str, float]]) -> Dict[str, float]:
    """Per phase, how long the VM's slowest disk took to reach it (seconds)."""
    out: Dict[str, float] = {}
    for phases in per_disk:
        for phase, secs in phases.items():
            out[phase] = max(out.get(phase, 0.0), secs)
    return {phase: round(secs, 3) for phase, secs in out.items()}


# Block devices that report TYPE=disk but are not attachable storage
# (e.g. Fedora's zram swap, loopback mounts, optical drives).
_PSEUDO_DISK_PREFIXES = ('zram', 'loop', 'sr', 'fd')


def get_disk_devices(vm_ip: str, ssh_config: Dict) -> Optional[set]:
    """
    Return the set of real disk device names in the VM.

    Excludes pseudo devices (zram/loop/sr/fd) so swap and similar don't get
    miscounted as attached storage. Returns None if the VM couldn't be queried.
    """
    output = run_ssh_command(vm_ip, "lsblk -d -n -o NAME,TYPE", ssh_config)
    if output is None:
        return None
    disks = set()
    for line in output.splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[1] == 'disk' and not parts[0].startswith(_PSEUDO_DISK_PREFIXES):
            disks.add(parts[0])
    return disks


def get_baseline_disks(vm_ip: str, ssh_config: Dict, logger=None,
                       settle_timeout: int = 60) -> Optional[set]:
    """
    Capture the VM's disk set after it has stabilized.

    Device enumeration (cloud-init disk, zram, etc.) can lag early in boot, so we
    wait until two consecutive reads agree before trusting the baseline.

    Returns None when the guest never answered with any disks: an empty set would make
    every disk already in the VM count as a new one and let validation pass wrongly.
    """
    start = time.time()
    previous = None
    while time.time() - start < settle_timeout:
        current = get_disk_devices(vm_ip, ssh_config)
        if current and current == previous:
            return current
        previous = current
        time.sleep(3)
    return previous or None


def validate_disk_in_vm(vm_ip: str, expected_disks: int, ssh_config: Dict,
                        baseline_disks: Optional[set] = None, timeout: int = 120,
                        logger=None) -> Tuple[bool, int, float]:
    """
    Validate that the expected number of newly attached disks are visible in the VM.

    Compares the current disk set against the baseline captured before attaching,
    so only genuinely new devices are counted.
    Returns (success, new_disk_count, time_taken).
    """
    start = time.time()
    if baseline_disks is None:
        if logger:
            logger.error(f"{vm_ip}: no baseline disk list, so new disks cannot be told apart from existing ones")
        return False, 0, 0.0
    baseline = baseline_disks

    current = get_disk_devices(vm_ip, ssh_config)
    if current is None:
        if logger:
            logger.warning(f"SSH command returned no output for {vm_ip}")
        return False, 0, time.time() - start

    new_disks = current - baseline
    success = len(new_disks) >= expected_disks
    if logger:
        # Show the evidence whenever the count is off: disks missing, or more than expected.
        log = logger.debug if len(new_disks) == expected_disks else logger.info
        log(f"{vm_ip}: guest disks {sorted(current)}, baseline {sorted(baseline)}, "
            f"{len(new_disks)} new {sorted(new_disks)} (expected {expected_disks})")
    # Never report more validated disks than were attached: extras are not ours.
    return success, min(len(new_disks), expected_disks) if success else len(new_disks), time.time() - start


def get_vmi(namespace: str, vm_name: str) -> Tuple[str, Optional[Dict]]:
    """Read the VMI. Returns ('present', obj), ('absent', None) or ('error', None).

    Distinguishes "the VMI does not exist" from "kubectl failed", so callers never
    mistake an API hiccup for a deleted VMI.
    """
    rc, out, _ = run_cmd(f"kubectl get vmi {vm_name} -n {namespace} -o json --ignore-not-found")
    if rc != 0:
        return 'error', None
    if not out.strip():
        return 'absent', None
    try:
        return 'present', json.loads(out)
    except ValueError:
        return 'error', None


def get_vmi_uid(namespace: str, vm_name: str) -> Optional[str]:
    """UID of the current VMI, or None if there is none (or it cannot be read)."""
    state, vmi = get_vmi(namespace, vm_name)
    return ((vmi or {}).get('metadata') or {}).get('uid') if state == 'present' else None


def stop_vm(namespace: str, vm_name: str, timeout: int = 300) -> bool:
    """Stop the VM and wait until its VMI is confirmed deleted.

    Only a successful lookup that finds no VMI counts as stopped; a failing
    kubectl call keeps waiting rather than being read as "gone".
    """
    run_cmd(f"virtctl stop {vm_name} -n {namespace}")
    start = time.time()
    while time.time() - start < timeout:
        state, _ = get_vmi(namespace, vm_name)
        if state == 'absent':
            return True
        time.sleep(5)
    return False


def start_vm_tracking_volumes(namespace: str, vm_name: str, pvc_names: List[str],
                              boot_timeout: int, ready_timeout: int,
                              poll_interval: float = DEFAULT_VOLUME_POLL_INTERVAL) -> Dict:
    """Start the VM, timing both the boot and the new volumes' phases from the start request.

    One `kubectl get vmi` per poll gives the VMI phase and every volume's status.
    The wait for Running is bounded by `boot_timeout`; after that the volumes get up to
    `ready_timeout` more to all be Ready (they usually are by then).

    Returns {'started', 'boot_time', 'waited', 'ready', 'phases', 'not_ready'}:
      boot_time  seconds from the start request until the VMI was Running (or the whole
                 wait when it never was)
      waited     seconds from the start request until this function stopped waiting
      ready / phases / not_ready  as for wait_for_volumes_ready, measured from the start request
    """
    t0 = time.time()
    run_cmd(f"virtctl start {vm_name} -n {namespace}")
    requested_at = {pvc: t0 for pvc in pvc_names}
    ready: Dict[str, float] = {}
    phases: Dict[str, Dict[str, float]] = {pvc: {} for pvc in pvc_names}
    reasons: Dict[str, str] = {pvc: "no volumeStatus entry" for pvc in pvc_names}
    running_at: Optional[float] = None
    while True:
        state, vmi = get_vmi(namespace, vm_name)
        now = time.time()
        if state == 'present':
            status = (vmi or {}).get('status') or {}
            entries = {st.get('name'): {'phase': st.get('phase') or '', 'target': st.get('target') or ''}
                       for st in (status.get('volumeStatus') or [])}
            record_volume_phases(entries, requested_at, ready, phases, reasons, now)
            if running_at is None and status.get('phase') == 'Running':
                running_at = now
        if running_at is None:
            if now - t0 >= boot_timeout:
                break
        elif len(ready) == len(pvc_names) or now - running_at >= ready_timeout:
            break
        time.sleep(poll_interval)
    return {"started": running_at is not None,
            "boot_time": (running_at if running_at is not None else now) - t0,
            "waited": now - t0, "ready": ready, "phases": phases,
            "not_ready": {pvc: why for pvc, why in reasons.items() if pvc not in ready}}


def _disk_config(spec: Optional[Dict], pvc_names: List[str]) -> Tuple[Dict[str, str], Dict[str, str]]:
    """Check a VM template / VMI spec wires up each requested PVC.

    For every PVC name, a volume must reference exactly that claim
    (persistentVolumeClaim.claimName) AND a disk entry with that volume's name must
    exist under domain.devices.disks. virtctl names the volume after the PVC, not
    after the generated coldplug-vol-* label, so the claim is the key.

    Returns (problems, volume_names): problems maps pvc -> reason for every PVC
    that is not fully configured; volume_names maps pvc -> its volume name.
    """
    spec = spec or {}
    volumes = spec.get('volumes') or []
    disks = ((spec.get('domain') or {}).get('devices') or {}).get('disks') or []
    disk_names = {d.get('name') for d in disks}
    by_claim: Dict[str, List[str]] = {}
    for vol in volumes:
        claim = (vol.get('persistentVolumeClaim') or {}).get('claimName')
        if claim:
            by_claim.setdefault(claim, []).append(vol.get('name'))
    problems, volume_names = {}, {}
    for pvc in pvc_names:
        vols = by_claim.get(pvc)
        if not vols:
            problems[pvc] = "no volume references this claim"
            continue
        with_disk = [v for v in vols if v in disk_names]
        if not with_disk:
            problems[pvc] = f"volume {vols[0]} has no matching disk entry"
            continue
        volume_names[pvc] = with_disk[0]
    return problems, volume_names


def template_disk_problems(vm_obj: Optional[Dict], pvc_names: List[str]) -> Dict[str, str]:
    """PVCs not (yet) present as volume + disk in the VM template."""
    spec = (((vm_obj or {}).get('spec') or {}).get('template') or {}).get('spec')
    return _disk_config(spec, pvc_names)[0]


def volume_status_problem(entry: Optional[Dict]) -> Optional[str]:
    """Why a VMI volumeStatus entry does not yet show the disk as usable (None = ready).

    Hotplug-style volumes report a phase and are ready only in 'Ready'. Boot-time
    (coldplug) disks may have no phase at all, so for those the signal is that the
    volume has been given a guest target device.
    """
    if not entry:
        return "no volumeStatus entry"
    phase = entry.get('phase')
    if phase:
        return None if phase == 'Ready' else f"volume phase is {phase}, not Ready"
    return None if entry.get('target') else "volume has no phase and no target device yet"


def vmi_disk_problems(vmi: Optional[Dict], pvc_names: List[str], old_uid: Optional[str]) -> Dict[str, str]:
    """PVCs not confirmed in the (new) VMI: spec match plus per-volume readiness."""
    if not vmi:
        return {pvc: "VMI not found" for pvc in pvc_names}
    uid = (vmi.get('metadata') or {}).get('uid')
    if old_uid and uid == old_uid:
        return {pvc: "VMI is the pre-stop instance, not a new one" for pvc in pvc_names}
    problems, volume_names = _disk_config(vmi.get('spec'), pvc_names)
    statuses = {e.get('name'): e for e in ((vmi.get('status') or {}).get('volumeStatus') or [])}
    for pvc, vol_name in volume_names.items():
        why = volume_status_problem(statuses.get(vol_name))
        if why:
            problems[pvc] = why
    return problems


def wait_for_template_disks(namespace: str, vm_name: str, pvc_names: List[str],
                            timeout: int, poll_interval: float = 2) -> Dict[str, str]:
    """Poll until every PVC is in the VM template as volume + disk, or `timeout`.

    Returns {} when complete, otherwise {pvc: reason} for what is still missing.
    """
    deadline = time.time() + timeout
    problems = {pvc: "VM template not read yet" for pvc in pvc_names}
    while True:
        rc, out, _ = run_cmd(f"kubectl get vm {vm_name} -n {namespace} -o json")
        vm_obj = None
        if rc == 0:
            try:
                vm_obj = json.loads(out)
            except ValueError:
                vm_obj = None
        if vm_obj is not None:
            problems = template_disk_problems(vm_obj, pvc_names)
            if not problems:
                return {}
        else:
            problems = {pvc: "could not read the VM" for pvc in pvc_names}
        if time.time() >= deadline:
            return problems
        time.sleep(poll_interval)


def wait_for_vmi_disks(namespace: str, vm_name: str, pvc_names: List[str],
                       old_uid: Optional[str], timeout: int,
                       poll_interval: float = 2) -> Tuple[List[str], Dict[str, str]]:
    """Poll the new VMI until every PVC is configured and ready, or `timeout`.

    Returns (confirmed_pvcs, problems) where problems maps each unconfirmed PVC to
    the reason it was not confirmed.
    """
    deadline = time.time() + timeout
    while True:
        state, vmi = get_vmi(namespace, vm_name)
        problems = (vmi_disk_problems(vmi, pvc_names, old_uid) if state == 'present'
                    else {pvc: ("VMI not found" if state == 'absent' else "could not read the VMI")
                          for pvc in pvc_names})
        if not problems or time.time() >= deadline:
            return [p for p in pvc_names if p not in problems], problems
        time.sleep(poll_interval)


def wait_for_ssh(vm_ip: str, ssh_config: Dict, timeout: int, poll_interval: float = 3) -> Optional[float]:
    """
    Wait until the guest answers over SSH (a freshly booted VM is unreachable for a while).

    Returns the seconds it took, or None if it never answered within `timeout`.
    This is kept apart from the disk-check retries so a slow boot does not use them up.
    """
    start = time.time()
    while True:
        if get_disk_devices(vm_ip, ssh_config) is not None:
            return time.time() - start
        if time.time() - start >= timeout:
            return None
        time.sleep(poll_interval)


def validate_with_retries(namespace: str, vm_ip: str, expected: int, ssh_config: Dict,
                          baseline_disks: Optional[set], retries: int, interval: int,
                          logger) -> Tuple[bool, int, float]:
    """
    Check the new disks are visible in the VM, retrying to let them appear.

    Makes up to `retries` attempts (at least 1), sleeping `interval` seconds between
    them. Returns (success, disks_found_on_last_attempt, total_validation_seconds).
    """
    if baseline_disks is None:
        logger.error(f"[{namespace}] Cannot validate: the guest's disks could not be read before the "
                     f"operation, so new disks cannot be told apart from existing ones")
        return False, 0, 0.0
    retries = max(1, retries)
    interval = max(0, interval)
    total_time = 0.0
    success, disk_count = False, 0
    for attempt in range(1, retries + 1):
        logger.info(f"[{namespace}] Validating {expected} disk(s) inside VM (attempt {attempt}/{retries})...")
        success, disk_count, val_time = validate_disk_in_vm(
            vm_ip, expected, ssh_config, baseline_disks=baseline_disks, logger=logger
        )
        total_time += val_time
        if success:
            break
        if attempt < retries:
            logger.info(f"[{namespace}] Found {disk_count}/{expected} disks, retrying in {interval}s...")
            time.sleep(interval)
    return success, disk_count, total_time


def hotplug_disks(namespace: str, vm_name: str, num_disks: int, disk_size: str,
                  storage_class: str, vm_ip: str, ssh_config: Optional[Dict],
                  skip_validation: bool, attach_timeout: int,
                  logger, parallel: bool = False,
                  validation_retries: int = DEFAULT_VALIDATION_RETRIES,
                  validation_interval: int = DEFAULT_VALIDATION_INTERVAL,
                  baseline_timeout: int = DEFAULT_BASELINE_TIMEOUT) -> Dict:
    """Perform hotplug operation on a single VM. If parallel=True, attach all disks concurrently."""
    result = {
        "namespace": namespace,
        "operation": "hotplug",
        "disks_requested": num_disks,
        "disks_attached": 0,
        "disks_validated": 0,
        "api_attach_time": 0,
        "volume_ready_time": 0,
        "volume_phases": {},     # phase -> seconds until the VM's slowest disk first reached it
        "baseline_time": 0,      # reading the guest's disks beforehand; not part of total_time
        "validation_time": 0,
        "total_time": 0,
        "success": False,
        "errors": []
    }

    # Capture the baseline disk set before hotplug (for set-difference validation).
    # It depends on how soon the guest answers SSH, not on attaching, so it is timed
    # on its own (baseline_time) and the total_time clock starts after it.
    baseline_disks = None
    if not skip_validation and vm_ip and ssh_config:
        baseline_start = time.time()
        baseline_disks = get_baseline_disks(vm_ip, ssh_config, logger, baseline_timeout)
        result["baseline_time"] = time.time() - baseline_start
        if baseline_disks is None:
            logger.warning(f"[{namespace}] Could not read the guest's disks before the hotplug "
                           f"(waited {result['baseline_time']:.0f}s, --baseline-timeout {baseline_timeout}); "
                           f"validation will fail")
        else:
            logger.debug(f"[{namespace}] Baseline disks: {sorted(baseline_disks)}")

    start_total = time.time()
    attached_volumes = []
    disk_phases: List[Dict[str, float]] = []   # per attached disk, for volume_phases

    if parallel:
        # Parallel hotplug - create all PVCs and add all volumes concurrently
        import concurrent.futures

        disk_info = []
        for i in range(num_disks):
            disk_id = f"{uuid.uuid4().hex[:6]}"
            disk_info.append({
                "pvc_name": f"hotplug-disk-{disk_id}",
                "volume_name": f"hotplug-vol-{disk_id}"
            })

        # Step 1: Create all PVCs in parallel
        def create_pvc_task(info):
            return create_pvc(namespace, info["pvc_name"], disk_size, storage_class), info

        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, num_disks)) as executor:
            pvc_futures = [executor.submit(create_pvc_task, info) for info in disk_info]
            valid_disks = []
            for future in concurrent.futures.as_completed(pvc_futures):
                success, info = future.result()
                if success:
                    valid_disks.append(info)
                else:
                    result["errors"].append(f"Failed to create PVC {info['pvc_name']}")

        # Step 2: Add all volumes in parallel
        def add_volume_task(info):
            return add_volume(namespace, vm_name, info["volume_name"], info["pvc_name"], logger), info

        api_start = time.time()
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(valid_disks))) as executor:
            vol_futures = [executor.submit(add_volume_task, info) for info in valid_disks]
            pending_disks = []
            for future in concurrent.futures.as_completed(vol_futures):
                (success, api_time, err), info = future.result()
                if success:
                    pending_disks.append(info)
                else:
                    result["errors"].append(f"Failed to add volume {info['volume_name']}: {err}")
        result["api_attach_time"] = time.time() - api_start

        # Step 3: Wait for all volumes to be ready, polling the VMI once for all disks
        ready_start = time.time()
        ready, phases, not_ready = wait_for_volumes_ready(
            namespace, vm_name, {info["pvc_name"]: api_start for info in pending_disks}, attach_timeout)
        result["volume_ready_time"] = time.time() - ready_start
        for info in pending_disks:
            pvc = info["pvc_name"]
            if pvc in ready:
                result["disks_attached"] += 1
                attached_volumes.append((pvc, info["volume_name"]))
                disk_phases.append(phases[pvc])
            else:
                result["errors"].append(f"Volume {pvc} not ready in time: {not_ready.get(pvc, 'unknown')}")
    else:
        # Sequential hotplug - one disk at a time
        for i in range(num_disks):
            disk_id = f"{uuid.uuid4().hex[:6]}"
            pvc_name = f"hotplug-disk-{disk_id}"
            volume_name = f"hotplug-vol-{disk_id}"

            # Create PVC
            if not create_pvc(namespace, pvc_name, disk_size, storage_class):
                result["errors"].append(f"Failed to create PVC {pvc_name}")
                continue

            # Add volume
            requested_at = time.time()
            success, api_time, err = add_volume(namespace, vm_name, volume_name, pvc_name, logger)
            result["api_attach_time"] += api_time

            if not success:
                result["errors"].append(f"Failed to add volume {volume_name}: {err}")
                continue

            # Wait for the volume to be ready
            wait_start = time.time()
            ready, phases, not_ready = wait_for_volumes_ready(
                namespace, vm_name, {pvc_name: requested_at}, attach_timeout)
            result["volume_ready_time"] += time.time() - wait_start

            if pvc_name in ready:
                result["disks_attached"] += 1
                attached_volumes.append((pvc_name, volume_name))
                disk_phases.append(phases[pvc_name])
            else:
                result["errors"].append(f"Volume {pvc_name} not ready in time: {not_ready.get(pvc_name, 'unknown')}")

    # Validate inside VM (retry to allow disks to appear)
    if not skip_validation and vm_ip and ssh_config and result["disks_attached"] > 0:
        success, disk_count, val_time = validate_with_retries(
            namespace, vm_ip, result["disks_attached"], ssh_config,
            baseline_disks, validation_retries, validation_interval, logger
        )
        result["validation_time"] += val_time
        if success:
            result["disks_validated"] = disk_count

        if not success:
            result["disks_validated"] = 0
            if baseline_disks is None:
                result["errors"].append("Validation failed: the guest's disks could not be read before the "
                                        "hotplug (no baseline; see --baseline-timeout), so new disks could not be identified")
            else:
                result["errors"].append(f"Validation failed: expected {result['disks_attached']}, found {disk_count}")

    result["volume_phases"] = slowest_phase_times(disk_phases)
    result["total_time"] = time.time() - start_total
    result["success"] = (result["disks_attached"] == num_disks and
                         (skip_validation or result["disks_validated"] >= num_disks))
    result["attached_volumes"] = attached_volumes

    return result



def coldplug_disks(namespace: str, vm_name: str, num_disks: int, disk_size: str,
                   storage_class: str, ssh_config: Optional[Dict], skip_validation: bool,
                   attach_timeout: int, logger, baseline_disks: Optional[set] = None,
                   parallel: bool = False,
                   validation_retries: int = DEFAULT_VALIDATION_RETRIES,
                   validation_interval: int = DEFAULT_VALIDATION_INTERVAL,
                   ssh_ready_timeout: int = DEFAULT_SSH_READY_TIMEOUT,
                   power_timeout: int = DEFAULT_POWER_TIMEOUT,
                   baseline_timeout: int = DEFAULT_BASELINE_TIMEOUT) -> Dict:
    """Perform coldplug operation on a single VM. If parallel=True, attach all disks concurrently."""
    result = {
        "namespace": namespace,
        "operation": "coldplug",
        "disks_requested": num_disks,
        "disks_accepted": 0,   # addvolume requests accepted (not yet proof of attachment)
        "disks_attached": 0,   # confirmed in the new VMI
        "disks_validated": 0,
        "api_attach_time": 0,
        "vm_boot_time": 0,
        "volume_ready_time": 0,  # start request -> every new disk Ready in the new VMI
        "ssh_ready_time": 0,   # VMI Running -> guest accepts SSH
        "baseline_time": 0,    # reading the guest's disks beforehand; not part of total_time
        "validation_time": 0,
        "total_time": 0,
        "success": False,
        "errors": []
    }

    # Capture the baseline disk set before stopping (if not already provided). It waits
    # on the guest's SSH, not on coldplug itself, so it is timed separately
    # (baseline_time) and the total_time clock starts after it.
    if not skip_validation and ssh_config and baseline_disks is None:
        vm_ip = get_vm_ip(namespace, vm_name)
        if vm_ip:
            baseline_start = time.time()
            baseline_disks = get_baseline_disks(vm_ip, ssh_config, logger, baseline_timeout)
            result["baseline_time"] = time.time() - baseline_start
            if baseline_disks is None:
                logger.warning(f"[{namespace}] Could not read the guest's disks before the coldplug "
                               f"(waited {result['baseline_time']:.0f}s, --baseline-timeout {baseline_timeout}); "
                               f"validation will fail")
            else:
                logger.debug(f"[{namespace}] Baseline disks before coldplug: {sorted(baseline_disks)}")

    start_total = time.time()
    # Accepted addvolume requests as (pvc_name, volume_name). Exposed on the result
    # from the start (same list object) so cleanup still sees them if a later
    # verification fails and we return early.
    attached_volumes: List[Tuple[str, str]] = []
    result["attached_volumes"] = attached_volumes
    failed_requests: List[str] = []   # PVC create / addvolume failures

    def finish() -> Dict:
        result["total_time"] = time.time() - start_total
        return result

    # Remember the running VMI so we can tell the restarted one apart from it
    old_uid = get_vmi_uid(namespace, vm_name)

    # Stop VM first; stop_vm returns only once the old VMI is confirmed deleted
    logger.info(f"[{namespace}] Stopping VM for coldplug...")
    if not stop_vm(namespace, vm_name, power_timeout):
        result["errors"].append(f"Failed to stop VM within {power_timeout}s (old VMI still present)")
        return finish()

    # Attach disks while VM is stopped
    if parallel:
        import concurrent.futures

        disk_info = []
        for i in range(num_disks):
            disk_id = f"{uuid.uuid4().hex[:6]}"
            disk_info.append({
                "pvc_name": f"coldplug-disk-{disk_id}",
                "volume_name": f"coldplug-vol-{disk_id}"
            })

        # Create all PVCs in parallel
        def create_pvc_task(info):
            return create_pvc(namespace, info["pvc_name"], disk_size, storage_class), info

        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, num_disks)) as executor:
            pvc_futures = [executor.submit(create_pvc_task, info) for info in disk_info]
            valid_disks = []
            for future in concurrent.futures.as_completed(pvc_futures):
                success, info = future.result()
                if success:
                    valid_disks.append(info)
                else:
                    failed_requests.append(info['pvc_name'])
                    result["errors"].append(f"Failed to create PVC {info['pvc_name']}")

        # Add all volumes in parallel
        def add_volume_task(info):
            return add_volume(namespace, vm_name, info["volume_name"], info["pvc_name"], logger), info

        api_start = time.time()
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(valid_disks))) as executor:
            vol_futures = [executor.submit(add_volume_task, info) for info in valid_disks]
            for future in concurrent.futures.as_completed(vol_futures):
                (success, api_time, err), info = future.result()
                if success:
                    result["disks_accepted"] += 1
                    attached_volumes.append((info["pvc_name"], info["volume_name"]))
                else:
                    failed_requests.append(info['pvc_name'])
                    result["errors"].append(f"Failed to add volume {info['pvc_name']}: {err}")
        result["api_attach_time"] = time.time() - api_start
    else:
        # Sequential
        for i in range(num_disks):
            disk_id = f"{uuid.uuid4().hex[:6]}"
            pvc_name = f"coldplug-disk-{disk_id}"
            volume_name = f"coldplug-vol-{disk_id}"

            if not create_pvc(namespace, pvc_name, disk_size, storage_class):
                failed_requests.append(pvc_name)
                result["errors"].append(f"Failed to create PVC {pvc_name}")
                continue

            success, api_time, err = add_volume(namespace, vm_name, volume_name, pvc_name, logger)
            result["api_attach_time"] += api_time

            if success:
                result["disks_accepted"] += 1
                attached_volumes.append((pvc_name, volume_name))
            else:
                failed_requests.append(pvc_name)
                result["errors"].append(f"Failed to add volume {pvc_name}: {err}")

    pvc_names = [pvc for pvc, _ in attached_volumes]

    # Do not start the VM as if every disk were configured when a request failed
    if failed_requests:
        msg = f"VM not started: request failed for {', '.join(sorted(failed_requests))}"
        logger.error(f"[{namespace}] {msg}")
        result["errors"].append(msg)
        return finish()

    # addvolume returning 0 only means the request was accepted; wait for the VM
    # template to actually reference every claim and carry its disk entry
    if pvc_names:
        missing = wait_for_template_disks(namespace, vm_name, pvc_names, attach_timeout)
        if missing:
            for pvc, why in sorted(missing.items()):
                logger.error(f"[{namespace}] Not in VM template: {pvc} ({why})")
            msg = f"VM not started: template missing {', '.join(sorted(missing))}"
            result["errors"].append(msg)
            return finish()

    # Start VM
    logger.info(f"[{namespace}] Starting VM with {len(pvc_names)} new disks (template verified)...")
    started = start_vm_tracking_volumes(namespace, vm_name, pvc_names, power_timeout, attach_timeout)
    result["vm_boot_time"] = started["boot_time"]
    result["volume_ready_time"] = started["waited"]
    result["volume_phases"] = slowest_phase_times(list(started["phases"].values()))

    if not started["started"]:
        result["errors"].append(f"VM not Running within {power_timeout}s of start")
        return finish()
    running_at = time.time()

    # Confirm the new VMI carries the same volume/disk pairs and reports each ready.
    # This is independent of --skip-validation (which only skips the guest SSH check).
    if pvc_names:
        # readiness was already waited for (and timed) above, so this is one final check
        confirmed, problems = wait_for_vmi_disks(namespace, vm_name, pvc_names, old_uid, 0)
        result["disks_attached"] = len(confirmed)
        for pvc, why in sorted(problems.items()):
            logger.error(f"[{namespace}] Not confirmed in new VMI: {pvc} ({why})")
            result["errors"].append(f"Disk {pvc} not confirmed in new VMI: {why}")

    # Validate inside VM (retry to allow disks to appear); separate from the VMI check
    if not skip_validation and ssh_config and result["disks_attached"] > 0:
        vm_ip = wait_for_vm_ip(namespace, vm_name, timeout=120, logger=logger)
        if not vm_ip:
            result["errors"].append("Validation skipped: VM has no IP address")
        else:
            logger.info(f"[{namespace}] Waiting for the guest to accept SSH (up to {ssh_ready_timeout}s)...")
            ssh_wait = wait_for_ssh(vm_ip, ssh_config, ssh_ready_timeout)
            if ssh_wait is None:
                result["errors"].append(f"Guest did not accept SSH within {ssh_ready_timeout}s")
            else:
                result["ssh_ready_time"] = time.time() - running_at
                logger.info(f"[{namespace}] Guest accepting SSH {result['ssh_ready_time']:.1f}s after Running")
                success, disk_count, val_time = validate_with_retries(
                    namespace, vm_ip, result["disks_attached"], ssh_config,
                    baseline_disks, validation_retries, validation_interval, logger
                )
                result["validation_time"] += val_time
                result["disks_validated"] = disk_count if success else 0
                if not success and baseline_disks is None:
                    result["errors"].append("Validation failed: the guest's disks could not be read before the "
                                            "coldplug (no baseline; see --baseline-timeout), so new disks could not be identified")

    result["success"] = (result["disks_attached"] == num_disks and
                         (skip_validation or result["disks_validated"] >= num_disks))
    return finish()


def list_existing_namespaces(namespaces: List[str]) -> Optional[List[str]]:
    """Which of `namespaces` exist, in one kubectl call. None if the lookup failed."""
    rc, out, _ = run_cmd("kubectl get namespaces -o jsonpath='{.items[*].metadata.name}'", timeout=120)
    if rc != 0:
        return None
    present = set(out.split())
    return [ns for ns in namespaces if ns in present]


def delete_namespaces(namespaces: List[str], timeout: int, logger,
                      poll_interval: float = 5, chunk: int = 50) -> List[str]:
    """Delete namespaces (and so their VMs, VMIs and PVCs) all at once.

    Deletions are submitted in a few batched kubectl calls with --wait=false, then a
    single poll waits for all of them together, instead of one blocking delete after
    another. Returns the namespaces still present after `timeout` seconds.
    """
    for i in range(0, len(namespaces), chunk):
        names = " ".join(namespaces[i:i + chunk])
        rc, _, err = run_cmd(f"kubectl delete namespace {names} --wait=false --ignore-not-found", timeout=180)
        if rc != 0:
            logger.warning(f"kubectl delete namespace reported an error: {err}")

    deadline = time.time() + timeout
    remaining = list(namespaces)
    last_logged = None
    while remaining:
        existing = list_existing_namespaces(remaining)
        if existing is not None:
            remaining = existing
            if not remaining:
                break
            if last_logged != len(remaining):
                logger.info(f"Waiting for {len(remaining)} namespace(s) to finish terminating...")
                last_logged = len(remaining)
        if time.time() >= deadline:
            break
        time.sleep(poll_interval)
    return remaining


def cleanup_disks_in_namespace(namespace: str, vm_name: str, timeout: int, logger,
                               poll_interval: float = 3) -> Tuple[int, List[str]]:
    """Detach and delete this benchmark's disks in one namespace.

    Finds them by PVC name prefix (so disks left by failed or interrupted runs are
    included, not just those a result recorded). Returns (pvcs_found, pvcs_still_present).
    """
    rc, out, _ = run_cmd(f"kubectl get pvc -n {namespace} -o jsonpath='{{.items[*].metadata.name}}'")
    pvcs = [n for n in out.split() if n.startswith(DISK_PVC_PREFIXES)] if rc == 0 else []
    if not pvcs:
        return 0, []

    # Only ask the VM to drop volumes it actually references
    rc, out, _ = run_cmd(f"kubectl get vm {vm_name} -n {namespace} "
                         f"-o jsonpath='{{.spec.template.spec.volumes[*].persistentVolumeClaim.claimName}}'")
    in_vm = set(out.split()) if rc == 0 else set()
    for pvc in pvcs:
        if pvc in in_vm:
            remove_volume(namespace, vm_name, pvc)

    run_cmd(f"kubectl delete pvc {' '.join(pvcs)} -n {namespace} --wait=false --ignore-not-found")

    deadline = time.time() + timeout
    remaining = pvcs
    while True:
        rc, out, _ = run_cmd(f"kubectl get pvc -n {namespace} -o jsonpath='{{.items[*].metadata.name}}'")
        if rc == 0:
            present = set(out.split())
            remaining = [p for p in pvcs if p in present]
            if not remaining:
                return len(pvcs), []
        if time.time() >= deadline:
            return len(pvcs), remaining
        time.sleep(poll_interval)


def run_cleanup(namespaces: List[str], vm_name: str, delete_vms: bool, concurrency: int,
                timeout: int, logger) -> bool:
    """Clean up a benchmark run across `namespaces`. Returns True if everything is gone."""
    started = time.time()
    ok = True
    if delete_vms:
        existing = list_existing_namespaces(namespaces)
        if existing is None:
            logger.error("Could not list namespaces; is the cluster reachable?")
            return False
        if not existing:
            logger.info("None of the target namespaces exist; nothing to clean up.")
            return True
        logger.info(f"Deleting {len(existing)}/{len(namespaces)} namespace(s) (VMs, disks and all)...")
        left = delete_namespaces(existing, timeout, logger)
        if left:
            ok = False
            shown = ", ".join(left[:10]) + (" ..." if len(left) > 10 else "")
            logger.warning(f"{len(left)} namespace(s) still terminating after {timeout}s: {shown}")
    else:
        logger.info(f"Removing disk-ops disks in {len(namespaces)} namespace(s)...")
        found = 0
        stuck: List[str] = []
        with ThreadPoolExecutor(max_workers=max(1, concurrency)) as executor:
            futures = {executor.submit(cleanup_disks_in_namespace, ns, vm_name, timeout, logger): ns
                       for ns in namespaces}
            for future in as_completed(futures):
                ns = futures[future]
                try:
                    n, left = future.result()
                except Exception as e:
                    logger.error(f"[{ns}] Cleanup error: {e}")
                    ok = False
                    continue
                found += n
                stuck.extend(f"{ns}/{p}" for p in left)
        logger.info(f"Removed {found - len(stuck)}/{found} disk PVC(s)")
        if stuck:
            ok = False
            shown = ", ".join(stuck[:10]) + (" ..." if len(stuck) > 10 else "")
            logger.warning(f"{len(stuck)} PVC(s) still present after {timeout}s "
                           f"(still attached to a running VM?): {shown}")
    logger.info(f"Cleanup finished in {time.time() - started:.1f}s")
    return ok


def unplug_disks(namespace: str, vm_name: str, volumes: List[Tuple[str, str]],
                 logger) -> Dict:
    """Remove hotplugged disks. volumes is list of (pvc_name, volume_name)."""
    result = {
        "namespace": namespace,
        "operation": "unplug",
        "disks_removed": 0,
        "total_time": 0,
        "success": False,
        "errors": []
    }

    start = time.time()

    for pvc_name, volume_name in volumes:
        success, _ = remove_volume(namespace, vm_name, pvc_name)
        if success:
            result["disks_removed"] += 1
            # Delete PVC
            delete_pvc(namespace, pvc_name)
        else:
            result["errors"].append(f"Failed to remove {volume_name}")

    result["total_time"] = time.time() - start
    result["success"] = result["disks_removed"] == len(volumes)

    return result


def wait_for_vm_ip(namespace: str, vm_name: str, timeout: int = 120, logger=None) -> Optional[str]:
    """Wait for VM to get an IP address."""
    start = time.time()
    while time.time() - start < timeout:
        vm_ip = get_vm_ip(namespace, vm_name)
        if vm_ip:
            return vm_ip
        time.sleep(5)
    return None


def process_vm(namespace: str, vm_name: str, args, logger) -> List[Dict]:
    """Process a single VM for all requested operations."""
    results = []

    # Get VM status
    vm_status, vmi_phase = get_vm_status(namespace, vm_name)

    # Wait for VM IP (may take a moment after VM reports Running)
    vm_ip = None
    if vmi_phase == "Running":
        vm_ip = wait_for_vm_ip(namespace, vm_name, timeout=120, logger=logger)
        if not vm_ip:
            logger.warning(f"[{namespace}] Could not get VM IP after 120s")

    ssh_config = getattr(args, 'ssh_config', None)
    logger.info(f"[{namespace}] VM status: {vm_status}, VMI phase: {vmi_phase}, IP: {vm_ip}, validation: {ssh_config is not None}")

    # Hotplug
    if args.operation in ['hotplug', 'all']:
        if vmi_phase != "Running":
            logger.warning(f"[{namespace}] VM not running, skipping hotplug")
        else:
            mode = "parallel" if args.parallel_attach else "sequential"
            logger.info(f"[{namespace}] Starting hotplug of {args.disks} disk(s) ({mode})...")
            started_at = time.time()
            result = hotplug_disks(
                namespace, vm_name, args.disks, args.disk_size,
                args.storage_class, vm_ip, ssh_config,
                args.skip_validation, args.attach_timeout, logger,
                parallel=args.parallel_attach,
                validation_retries=args.validation_retries,
                validation_interval=args.validation_interval,
                baseline_timeout=args.baseline_timeout
            )
            result["started_at"], result["ended_at"] = started_at, time.time()
            results.append(result)

            status = "✓" if result["success"] else "✗"
            logger.info(f"[{namespace}] Hotplug {status}: {result['disks_attached']}/{args.disks} attached, "
                       f"time={result['total_time']:.2f}s")

            # Unplug if requested
            if args.test_unplug and result.get("attached_volumes"):
                logger.info(f"[{namespace}] Testing unplug...")
                unplug_result = unplug_disks(namespace, vm_name, result["attached_volumes"], logger)
                results.append(unplug_result)

    # Coldplug
    if args.operation in ['coldplug', 'all']:
        mode = "parallel" if args.parallel_attach else "sequential"
        logger.info(f"[{namespace}] Starting coldplug of {args.disks} disk(s) ({mode})...")
        started_at = time.time()
        result = coldplug_disks(
            namespace, vm_name, args.disks, args.disk_size,
            args.storage_class, ssh_config,
            args.skip_validation, args.attach_timeout, logger,
            parallel=args.parallel_attach,
            validation_retries=args.validation_retries,
            validation_interval=args.validation_interval,
            ssh_ready_timeout=args.ssh_ready_timeout,
            power_timeout=args.power_timeout,
            baseline_timeout=args.baseline_timeout
        )
        result["started_at"], result["ended_at"] = started_at, time.time()
        results.append(result)

        status = "✓" if result["success"] else "✗"
        logger.info(f"[{namespace}] Coldplug {status}: {result['disks_attached']}/{args.disks} attached "
                   f"({result.get('disks_accepted', 0)} requests accepted), "
                   f"boot={result['vm_boot_time']:.2f}s, total={result['total_time']:.2f}s")

        # Unplug if requested
        if args.test_unplug and result.get("attached_volumes"):
            logger.info(f"[{namespace}] Testing unplug...")
            unplug_result = unplug_disks(namespace, vm_name, result["attached_volumes"], logger)
            results.append(unplug_result)

    return results



def aggregate_results(all_results: List[Dict], config: Dict) -> Dict:
    """Aggregate results from all VMs."""
    hotplug_results = [r for r in all_results if r.get("operation") == "hotplug"]
    coldplug_results = [r for r in all_results if r.get("operation") == "coldplug"]
    unplug_results = [r for r in all_results if r.get("operation") == "unplug"]

    def avg(lst, key):
        vals = [r.get(key, 0) for r in lst if r.get(key)]
        return round(sum(vals) / len(vals), 3) if vals else 0

    def pct(lst, *keys):
        """p50/p90/p95/p99/max per timing key, over the same values avg() uses."""
        out = {}
        for key in keys:
            vals = [r.get(key, 0) for r in lst if r.get(key)]
            for p in (50, 90, 95, 99):
                out[f"p{p}_{key}"] = percentile(vals, p) or 0
            out[f"max_{key}"] = percentile(vals, 100) or 0
        return out

    def wall_time(lst):
        """Seconds from the first VM starting the operation to the last VM finishing it.

        This is the time the whole phase took (VMs run in parallel), not a per-VM
        figure. It includes each VM's baseline read. None when the rows carry no
        timestamps.
        """
        starts = [r["started_at"] for r in lst if r.get("started_at")]
        ends = [r["ended_at"] for r in lst if r.get("ended_at")]
        return round(max(ends) - min(starts), 3) if starts and ends else None

    def phase_stats(lst):
        """Per volume phase: avg/p50/p90/p95/p99/max of the time to reach it, across VMs."""
        by_phase: Dict[str, List[float]] = {}
        for r in lst:
            for phase, secs in (r.get("volume_phases") or {}).items():
                by_phase.setdefault(phase, []).append(secs)
        stats = {}
        for phase, vals in by_phase.items():
            stats[phase] = {"count": len(vals), "avg": round(sum(vals) / len(vals), 3),
                            "p50": percentile(vals, 50), "p90": percentile(vals, 90),
                            "p95": percentile(vals, 95),
                            "p99": percentile(vals, 99),
                            "max": percentile(vals, 100)}
        def position(item):
            phase, st = item
            known = VOLUME_PHASE_ORDER.index(phase) if phase in VOLUME_PHASE_ORDER else len(VOLUME_PHASE_ORDER)
            return known, st["avg"]
        return dict(sorted(stats.items(), key=position))

    summary = {
        "test_name": "Disk Operations Benchmark",
        "timestamp": datetime.now().isoformat(),
        "config": config,
        "summary": {
            "total_vms": len(set(r["namespace"] for r in all_results)),
            "total_operations": len(all_results),
        },
        "hotplug": {
            "count": len(hotplug_results),
            "success_count": sum(1 for r in hotplug_results if r["success"]),
            "total_disks_attached": sum(r.get("disks_attached", 0) for r in hotplug_results),
            "total_disks_validated": sum(r.get("disks_validated", 0) for r in hotplug_results),
            "avg_api_attach_time": avg(hotplug_results, "api_attach_time"),
            "avg_volume_ready_time": avg(hotplug_results, "volume_ready_time"),
            "avg_baseline_time": avg(hotplug_results, "baseline_time"),
            "avg_validation_time": avg(hotplug_results, "validation_time"),
            "avg_total_time": avg(hotplug_results, "total_time"),
            "wall_time": wall_time(hotplug_results),
            **pct(hotplug_results, "api_attach_time", "volume_ready_time", "baseline_time", "validation_time", "total_time"),
            "phases": phase_stats(hotplug_results),
        } if hotplug_results else None,
        "coldplug": {
            "count": len(coldplug_results),
            "success_count": sum(1 for r in coldplug_results if r["success"]),
            "total_disks_accepted": sum(r.get("disks_accepted", 0) for r in coldplug_results),
            "total_disks_attached": sum(r.get("disks_attached", 0) for r in coldplug_results),
            "total_disks_validated": sum(r.get("disks_validated", 0) for r in coldplug_results),
            "avg_api_attach_time": avg(coldplug_results, "api_attach_time"),
            "avg_vm_boot_time": avg(coldplug_results, "vm_boot_time"),
            "avg_volume_ready_time": avg(coldplug_results, "volume_ready_time"),
            "avg_ssh_ready_time": avg(coldplug_results, "ssh_ready_time"),
            "avg_baseline_time": avg(coldplug_results, "baseline_time"),
            "avg_validation_time": avg(coldplug_results, "validation_time"),
            "avg_total_time": avg(coldplug_results, "total_time"),
            "wall_time": wall_time(coldplug_results),
            **pct(coldplug_results, "api_attach_time", "vm_boot_time", "volume_ready_time", "ssh_ready_time",
                  "baseline_time", "validation_time", "total_time"),
            "phases": phase_stats(coldplug_results),
        } if coldplug_results else None,
        "unplug": {
            "count": len(unplug_results),
            "success_count": sum(1 for r in unplug_results if r["success"]),
            "total_disks_removed": sum(r.get("disks_removed", 0) for r in unplug_results),
            "avg_total_time": avg(unplug_results, "total_time"),
            **pct(unplug_results, "total_time"),
        } if unplug_results else None,
        "per_vm_results": all_results
    }

    return summary


def save_results(results: Dict, results_dir: str, px_version: str, disk_type: str,
                 vm_start: int, vm_end: int, logger):
    """Save results to JSON and CSV in the dashboard-compatible folder structure."""
    timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    run_name = f"{timestamp}_disk_ops_benchmark_{vm_start}-{vm_end}"
    folder = os.path.join(results_dir, px_version, disk_type, run_name)
    os.makedirs(folder, exist_ok=True)

    # Save JSON
    json_path = os.path.join(folder, "disk_ops_results.json")
    with open(json_path, 'w') as f:
        json.dump(results, f, indent=2, default=str)
    logger.info(f"Results saved to: {json_path}")

    # Save CSV summary
    csv_path = os.path.join(folder, "disk_ops_summary.csv")
    with open(csv_path, 'w') as f:
        f.write("namespace,operation,disks_requested,disks_attached,disks_validated,total_time,success\n")
        for r in results.get("per_vm_results", []):
            f.write(f"{r.get('namespace')},{r.get('operation')},{r.get('disks_requested', 0)},"
                   f"{r.get('disks_attached', 0)},{r.get('disks_validated', 0)},"
                   f"{r.get('total_time', 0):.2f},{r.get('success')}\n")
    logger.info(f"CSV saved to: {csv_path}")

    return folder


def fmt_pct(stats: Dict, key: str) -> str:
    """'p50 / p90 / p95 / p99 / maxs' for one timing key of an aggregated section."""
    return " / ".join(f"{stats.get(f'{p}_{key}', 0):.2f}" for p in ("p50", "p90", "p95", "p99", "max")) + "s"


def print_summary(results: Dict, logger):
    """Print summary table."""
    print("\n" + "=" * 70)
    print("DISK OPERATIONS BENCHMARK RESULTS")
    print("=" * 70)

    if results.get("hotplug"):
        hp = results["hotplug"]
        print(f"\nHOTPLUG:")
        print(f"  Success Rate:      {hp['success_count']}/{hp['count']} ({100*hp['success_count']/hp['count']:.1f}%)")
        print(f"  Disks Attached:    {hp['total_disks_attached']}")
        print(f"  Disks Validated:   {hp['total_disks_validated']}")
        print(f"  Avg API Time:      {hp['avg_api_attach_time']:.2f}s")
        print(f"  Avg Volume Ready:  {hp['avg_volume_ready_time']:.2f}s")
        print(f"  Avg Baseline:      {hp['avg_baseline_time']:.2f}s (guest disk read before; not in Total)")
        print(f"  Avg Total Time:    {hp['avg_total_time']:.2f}s")
        if hp.get("wall_time") is not None:
            print(f"  Hotplug Phase Time: {hp['wall_time']:.2f}s (first VM start -> last VM done, all {hp['count']} VMs)")
        print(f"  P50/P90/P95/P99/Max API:           {fmt_pct(hp, 'api_attach_time')}")
        print(f"  P50/P90/P95/P99/Max Volume Ready:  {fmt_pct(hp, 'volume_ready_time')}")
        print(f"  P50/P90/P95/P99/Max Total:         {fmt_pct(hp, 'total_time')}")
        if hp.get("phases"):
            print("  Volume phases (slowest disk per VM, since the addvolume request; avg / P50 / P90 / P95 / P99 / Max, n = VMs where it was seen):")
            for phase, st in hp["phases"].items():
                print(f"    {phase:<18} {st['avg']:.2f} / {st['p50']:.2f} / {st['p90']:.2f} / {st['p95']:.2f} / {st['p99']:.2f} / {st['max']:.2f}s"
                      f"  (n={st['count']}/{hp['count']})")

    if results.get("coldplug"):
        cp = results["coldplug"]
        print(f"\nCOLDPLUG:")
        print(f"  Success Rate:      {cp['success_count']}/{cp['count']} ({100*cp['success_count']/cp['count']:.1f}%)")
        print(f"  Disks Accepted:    {cp['total_disks_accepted']} (addvolume requests)")
        print(f"  Disks Attached:    {cp['total_disks_attached']} (confirmed in VMI)")
        print(f"  Disks Validated:   {cp['total_disks_validated']}")
        print(f"  Avg API Time:      {cp['avg_api_attach_time']:.2f}s")
        print(f"  Avg VM Boot Time:  {cp['avg_vm_boot_time']:.2f}s (virtctl start -> VMI Running)")
        print(f"  Avg Volume Ready:  {cp['avg_volume_ready_time']:.2f}s (virtctl start -> every new disk Ready)")
        print(f"  Avg SSH Ready:     {cp['avg_ssh_ready_time']:.2f}s (VMI Running -> guest accepts SSH)")
        print(f"  Avg Baseline:      {cp['avg_baseline_time']:.2f}s (guest disk read before; not in Total)")
        print(f"  Avg Total Time:    {cp['avg_total_time']:.2f}s")
        if cp.get("wall_time") is not None:
            print(f"  Coldplug Phase Time: {cp['wall_time']:.2f}s (first VM start -> last VM done, all {cp['count']} VMs)")
        print(f"  P50/P90/P95/P99/Max API:           {fmt_pct(cp, 'api_attach_time')}")
        print(f"  P50/P90/P95/P99/Max Boot:          {fmt_pct(cp, 'vm_boot_time')}")
        print(f"  P50/P90/P95/P99/Max Volume Ready:  {fmt_pct(cp, 'volume_ready_time')}")
        print(f"  P50/P90/P95/P99/Max Total:         {fmt_pct(cp, 'total_time')}")
        if cp.get("phases"):
            print("  Volume phases (slowest disk per VM, since virtctl start; avg / P50 / P90 / P95 / P99 / Max, n = VMs where it was seen):")
            for phase, st in cp["phases"].items():
                print(f"    {phase:<18} {st['avg']:.2f} / {st['p50']:.2f} / {st['p90']:.2f} / {st['p95']:.2f} / {st['p99']:.2f} / {st['max']:.2f}s"
                      f"  (n={st['count']}/{cp['count']})")

    if results.get("unplug"):
        up = results["unplug"]
        print(f"\nUNPLUG:")
        print(f"  Success Rate:      {up['success_count']}/{up['count']} ({100*up['success_count']/up['count']:.1f}%)")
        print(f"  Disks Removed:     {up['total_disks_removed']}")
        print(f"  Avg Total Time:    {up['avg_total_time']:.2f}s")
        print(f"  P50/P90/P95/P99/Max Total: {fmt_pct(up, 'total_time')}")

    print("=" * 70)


def main():
    args = parse_args()
    logger = setup_logging(args.log_level, args.log_file)

    if args.cleanup_only:
        targets = [f"{args.namespace_prefix}-{i}" for i in range(args.start, args.end + 1)]
        what = "namespaces (VMs included)" if args.delete_vms else "benchmark disks"
        logger.info(f"Cleanup only: {what} in {targets[0]} .. {targets[-1]} ({len(targets)} namespaces)")
        sys.exit(0 if run_cleanup(targets, args.vm_name, args.delete_vms, args.concurrency,
                                  args.cleanup_timeout, logger) else 1)

    created_ssh_pod = False
    validate = not args.skip_validation
    # SSH config for the persistent helper pod (only used when validating).
    ssh_config = {
        'pod': args.ssh_pod,
        'pod_ns': args.ssh_pod_ns,
        'user': args.vm_user,
        'password': args.vm_password,
    } if validate else None
    args.ssh_config = ssh_config

    print("\n" + "=" * 70)
    print("  DISK OPERATIONS BENCHMARK")
    print("=" * 70)
    print(f"  Operation:      {args.operation}")
    print(f"  Namespaces:     {args.namespace_prefix}-{args.start} to {args.namespace_prefix}-{args.end}")
    print(f"  Disks per VM:   {args.disks}")
    print(f"  Disk Size:      {args.disk_size}")
    print(f"  Storage Class:  {args.storage_class}")
    print(f"  Create VMs:     {args.create_vms}")
    print(f"  Concurrency:    {args.concurrency}")
    print(f"  VM User:        {args.vm_user}")
    print(f"  Validation:     {'Enabled (SSH via ' + args.ssh_pod_ns + '/' + args.ssh_pod + ')' if validate else 'Skip'}")
    print(f"  Test Unplug:    {'Yes' if args.test_unplug else 'No'}")
    print("=" * 70 + "\n")

    # Generate namespace list
    namespaces = [f"{args.namespace_prefix}-{i}" for i in range(args.start, args.end + 1)]
    all_namespaces = list(namespaces)   # cleanup covers these, even if some VMs never ran

    try:
        # Ensure the persistent SSH helper pod exists when validation is enabled.
        if validate:
            ready, created_ssh_pod = ensure_ssh_pod(args.ssh_pod, args.ssh_pod_ns, logger)
            if not ready:
                logger.error("SSH helper pod unavailable; re-run with --skip-validation "
                             "to proceed without in-VM checks")
                sys.exit(1)

        if args.create_vms:
            # Step 1: Create namespaces
            print("[1/3] Creating namespaces...")
            for ns in namespaces:
                create_namespace(ns)

            # Step 2: Deploy VMs
            print("[2/3] Deploying VMs...")
            template_path = args.vm_template
            if not os.path.isabs(template_path):
                script_dir = os.path.dirname(os.path.abspath(__file__))
                template_path = os.path.join(script_dir, template_path)
            if not os.path.exists(template_path):
                logger.error(f"VM template not found: {template_path}")
                sys.exit(1)
            vm_yaml = prepare_vm_yaml(template_path, args.vm_name, args.storage_class, args.vm_password)

            # Fail fast on placeholders we couldn't fill, instead of shipping broken
            # YAML to every namespace and then waiting for VMs that never deploy.
            leftover = sorted(set(re.findall(r'\{\{[^}]+\}\}', vm_yaml)))
            if leftover:
                logger.error(f"VM template '{template_path}' has unsubstituted placeholders: {', '.join(leftover)}")
                logger.error("Supported: {{VM_NAME}}, {{STORAGE_CLASS}} (or {{STORAGE_CLASS_NAME}}), {{VM_PASSWORD}}. "
                             "Use a disk-ops-compatible template (see disk-ops-benchmark/vm-template.yaml).")
                sys.exit(1)

            deployed = []
            with ThreadPoolExecutor(max_workers=max(1, args.concurrency)) as executor:
                futures = {executor.submit(deploy_vm, ns, vm_yaml, logger): ns for ns in namespaces}
                for future in as_completed(futures):
                    ns = futures[future]
                    if future.result():
                        deployed.append(ns)

            # Don't proceed to the wait/operations if deploys failed.
            if not deployed:
                logger.error(f"All {len(namespaces)} VM deploy(s) failed; aborting. "
                             "Check the template, storage class, and cluster state above.")
                sys.exit(1)
            if len(deployed) < len(namespaces):
                logger.warning(f"{len(namespaces) - len(deployed)}/{len(namespaces)} VM deploy(s) failed; "
                               f"continuing with the {len(deployed)} that deployed.")
            namespaces = deployed

            # A template may hardcode a VM name instead of honoring {{VM_NAME}}
            # (e.g. rhel9-vm-datasource.yaml names its VM 'rhel-9-vm'). Adopt the
            # actual deployed name so we don't wait for a VM that was never created.
            actual_vm = discover_vm_name(deployed[0])
            if not actual_vm:
                logger.error(f"No VirtualMachine found in '{deployed[0]}' after deploy; aborting.")
                sys.exit(1)
            if actual_vm != args.vm_name:
                logger.warning(f"Template created VM named '{actual_vm}', not --vm-name '{args.vm_name}'. "
                               f"Using '{actual_vm}' (tip: give the template a {{{{VM_NAME}}}} "
                               f"placeholder to honor --vm-name).")
                args.vm_name = actual_vm

            # Step 3: Wait for VMs to be Running
            print("[3/3] Waiting for VMs to be Running...")
            running_namespaces = wait_for_vms_running(namespaces, args.vm_name, args.vm_timeout, logger)

            if len(running_namespaces) < len(namespaces):
                logger.warning(f"Only {len(running_namespaces)}/{len(namespaces)} VMs are running")

            namespaces = running_namespaces

        # Process VMs in parallel
        print("\nRunning disk operations...")
        all_results = []

        with ThreadPoolExecutor(max_workers=args.concurrency) as executor:
            futures = {
                executor.submit(process_vm, ns, args.vm_name, args, logger): ns
                for ns in namespaces
            }

            for future in as_completed(futures):
                ns = futures[future]
                try:
                    results = future.result()
                    all_results.extend(results)
                except Exception as e:
                    logger.error(f"[{ns}] Error processing VM: {e}")

        # Aggregate results
        config = {
            "operation": args.operation,
            "disks_per_vm": args.disks,
            "disk_size": args.disk_size,
            "storage_class": args.storage_class,
            "test_unplug": args.test_unplug,
            "skip_validation": args.skip_validation,
            "create_vms": args.create_vms
        }

        aggregated = aggregate_results(all_results, config)

        # Print summary
        print_summary(aggregated, logger)

        # Save results
        if args.save_results:
            disk_type = args.disk_type or f"{args.disks}-disk"
            save_results(aggregated, args.results_dir, args.px_version, disk_type,
                        args.start, args.end, logger)

        # Cleanup if requested
        if args.cleanup:
            run_cleanup(all_namespaces, args.vm_name, args.delete_vms or args.create_vms,
                        args.concurrency, args.cleanup_timeout, logger)

    finally:
        # Remove the SSH helper pod only if we created it and cleanup was requested.
        if created_ssh_pod and args.cleanup:
            logger.info(f"Removing SSH helper pod {args.ssh_pod_ns}/{args.ssh_pod}")
            run_cmd(f"kubectl delete pod {args.ssh_pod} -n {args.ssh_pod_ns} --ignore-not-found")


if __name__ == "__main__":
    main()
