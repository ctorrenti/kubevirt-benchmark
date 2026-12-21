#!/usr/bin/env python3
"""
Disk Operations Benchmark command - Hotplug/Coldplug disk performance testing
"""
import click
import subprocess
import sys
from pathlib import Path
from rich.console import Console

from virtbench.common import print_banner, build_python_command, generate_log_filename

console = Console()


@click.command('disk-ops')
@click.option('--start', '-s', required=True, type=int, help='Start namespace index')
@click.option('--end', '-e', required=True, type=int, help='End namespace index')
@click.option('--storage-class', default=None, help='Storage class for PVCs (required unless --cleanup-only)')
@click.option('--operation', default='all', type=click.Choice(['hotplug', 'coldplug', 'all']),
              help='Operation type (default: all)')
@click.option('--disks', default=1, type=int, help='Number of disks per VM')
@click.option('--disk-size', default='10Gi', help='Disk size')
@click.option('--parallel-attach', is_flag=True,
              help='Attach all disks in parallel (default: sequential)')
@click.option('--namespace-prefix', default='disk-ops', help='Namespace prefix')
@click.option('--vm-name', default='disk-ops-vm', help='VM name')
@click.option('--vm-template', default='disk-ops-benchmark/vm-template.yaml',
              help='Path to VM template YAML (used with --create-vms)')
@click.option('--vm-user', default='cloud-user', help='VM SSH user for in-VM validation')
@click.option('--vm-password', default='changeme', help='VM SSH password for in-VM validation')
@click.option('--ssh-pod', default='ssh-test-pod',
              help='Persistent SSH helper pod with sshpass (auto-created if missing)')
@click.option('--ssh-pod-ns', default='default', help='SSH helper pod namespace')
@click.option('--create-vms', is_flag=True, help='Create VMs before testing')
@click.option('--concurrency', '-c', default=10, type=int, help='Max concurrent operations')
@click.option('--attach-timeout', default=300, type=int, show_default=True,
              help='Per-VM wait for the new disks, in seconds. Hotplug: each volume reaching Ready. '
                   'Coldplug: disks appearing in the VM template, then in the restarted VMI. '
                   'Raise it on slow storage, or VMs fail after this long')
@click.option('--vm-timeout', default=600, type=int,
              help='Timeout for created VMs to reach Running, incl. image import (seconds). '
                   'Does not affect disk waits: see --attach-timeout')
@click.option('--test-unplug', is_flag=True, help='Also test disk removal')
@click.option('--skip-validation', is_flag=True, help='Skip in-VM validation')
@click.option('--validation-retries', default=3, type=click.IntRange(min=1), show_default=True,
              help='Attempts to see the new disks inside the VM before failing')
@click.option('--validation-interval', default=10, type=click.IntRange(min=0), show_default=True,
              help='Seconds to wait between validation attempts')
@click.option('--power-timeout', default=300, type=click.IntRange(min=1), show_default=True,
              help='Coldplug: seconds to wait for the VM to stop, and again for it to start and reach '
                   'Running (the Boot metric, which includes attaching every disk). Raise it if Boot '
                   'fails at exactly this value')
@click.option('--baseline-timeout', default=60, type=click.IntRange(min=1), show_default=True,
              help="Seconds to wait for the guest to answer SSH and report a stable disk list before the "
                   "operation. If it never does, validation fails for that VM (raise it when many VMs "
                   "are probed at once)")
@click.option('--ssh-ready-timeout', default=300, type=click.IntRange(min=1), show_default=True,
              help='Coldplug: seconds to wait for the restarted guest to accept SSH before checking '
                   'its disks (not counted against --validation-retries)')
@click.option('--cleanup-only', is_flag=True,
              help='Only clean up a previous run in --start..--end (no tests); disks by default, '
                   'add --delete-vms to delete the namespaces too')
@click.option('--delete-vms', is_flag=True,
              help='Cleanup deletes whole namespaces, VMs included (implied by --cleanup with --create-vms)')
@click.option('--cleanup-timeout', default=600, type=int, show_default=True,
              help='Seconds to wait for cleanup deletions to finish')
@click.option('--results-dir', default='results', help='Base directory for results')
@click.option('--save-results', is_flag=True, help='Save results to JSON/CSV files')
@click.option('--px-version', default='px-unknown', help='Storage driver/version label for results folder')
@click.option('--disk-type', default=None, help='Disk type label for results folder (default: <disks>-disk)')
@click.option('--cleanup', is_flag=True, help='Remove hotplugged disks (and created VMs) after test')
@click.option('--log-file', type=click.Path(), help='Log file path (auto-generated if not specified)')
@click.option('--log-level', default='INFO',
              type=click.Choice(['DEBUG', 'INFO', 'WARNING', 'ERROR']),
              help='Logging level')
@click.pass_context
def disk_ops(ctx, **kwargs):
    """
    Run disk operations benchmark (hotplug/coldplug)

    Measures the time to attach disks to running VMs (hotplug) or stopped VMs
    (coldplug), with optional in-VM validation to verify disks appear correctly.

    \b
    Operations:
      hotplug  - Attach disk to running VM
      coldplug - Attach disk to stopped VM, then start
      all      - Run both hotplug and coldplug tests (default)

    \b
    Validation:
      In-VM validation runs lsblk over SSH through a persistent helper pod
      (--ssh-pod, auto-created with sshpass if missing) using password auth
      (--vm-user/--vm-password). With --create-vms the VMs are provisioned with
      that password baked in. Use --skip-validation to skip the SSH checks.

    \b
    Examples:
      # Create VMs and hotplug 3 disks to each
      virtbench disk-ops --start 1 --end 10 --storage-class px-csi --disks 3 \\
          --create-vms --save-results
    \b
      # Coldplug against existing VMs (must already trust --vm-password)
      virtbench disk-ops --start 1 --end 5 --storage-class px-csi \\
          --operation coldplug --vm-password mypass --save-results
    \b
      # Clean up a previous run: delete its disks, or its namespaces/VMs too
      virtbench disk-ops --start 1 --end 60 --cleanup-only
      virtbench disk-ops --start 1 --end 60 --cleanup-only --delete-vms
    \b
      # All operations with unplug test and cleanup
      virtbench disk-ops --start 1 --end 10 --storage-class px-csi \\
          --operation all --create-vms --test-unplug --cleanup
    """
    print_banner("Disk Operations Benchmark")

    if not kwargs['cleanup_only'] and not kwargs['storage_class']:
        raise click.UsageError('--storage-class is required unless --cleanup-only is given')

    repo_root = ctx.obj.repo_root
    script_path = repo_root / 'disk-ops-benchmark' / 'measure-disk-ops.py'

    if not script_path.exists():
        console.print(f"[red]Error:[/red] Script not found: {script_path}")
        sys.exit(1)

    # Resolve VM template path relative to repo root (only needed for --create-vms)
    vm_template_path = Path(kwargs['vm_template']).expanduser()
    if not vm_template_path.is_absolute():
        vm_template_path = repo_root / vm_template_path

    if kwargs['create_vms'] and not vm_template_path.exists():
        console.print(f"[red]Error:[/red] VM template not found: {vm_template_path}")
        sys.exit(1)

    console.print(f"[cyan]Operation:[/cyan] {kwargs['operation']}  "
                  f"[cyan]Storage class:[/cyan] {kwargs['storage_class']}  "
                  f"[cyan]Disks/VM:[/cyan] {kwargs['disks']}")

    # Map CLI args to the benchmark script's arguments
    python_args = {
        'start': kwargs['start'],
        'end': kwargs['end'],
        'storage-class': kwargs['storage_class'],
        'operation': kwargs['operation'],
        'disks': kwargs['disks'],
        'disk-size': kwargs['disk_size'],
        'namespace-prefix': kwargs['namespace_prefix'],
        'vm-name': kwargs['vm_name'],
        'vm-template': str(vm_template_path),
        'vm-user': kwargs['vm_user'],
        'vm-password': kwargs['vm_password'],
        'ssh-pod': kwargs['ssh_pod'],
        'ssh-pod-ns': kwargs['ssh_pod_ns'],
        'concurrency': kwargs['concurrency'],
        'attach-timeout': kwargs['attach_timeout'],
        'vm-timeout': kwargs['vm_timeout'],
        'cleanup-timeout': kwargs['cleanup_timeout'],
        'power-timeout': kwargs['power_timeout'],
        'baseline-timeout': kwargs['baseline_timeout'],
        'ssh-ready-timeout': kwargs['ssh_ready_timeout'],
        'validation-retries': kwargs['validation_retries'],
        'validation-interval': kwargs['validation_interval'],
        'results-dir': kwargs['results_dir'],
        'px-version': kwargs['px_version'],
        'disk-type': kwargs['disk_type'],
        'log-level': kwargs['log_level'],
    }

    # Log file: explicit > global context > auto-generated timestamped file
    if kwargs.get('log_file'):
        python_args['log-file'] = kwargs['log_file']
    elif ctx.obj.log_file:
        python_args['log-file'] = ctx.obj.log_file
    else:
        python_args['log-file'] = generate_log_filename('disk-ops-benchmark')

    # Flags
    if kwargs['parallel_attach']:
        python_args['parallel-attach'] = True
    if kwargs['create_vms']:
        python_args['create-vms'] = True
    if kwargs['test_unplug']:
        python_args['test-unplug'] = True
    if kwargs['skip_validation']:
        python_args['skip-validation'] = True
    if kwargs['save_results']:
        python_args['save-results'] = True
    if kwargs['cleanup']:
        python_args['cleanup'] = True
    if kwargs['cleanup_only']:
        python_args['cleanup-only'] = True
    if kwargs['delete_vms']:
        python_args['delete-vms'] = True

    cmd = build_python_command(script_path, python_args)

    console.print(f"[dim]Running: {' '.join(cmd[:2])} ...[/dim]")
    console.print()

    try:
        result = subprocess.run(cmd, cwd=repo_root)
        sys.exit(result.returncode)
    except KeyboardInterrupt:
        console.print("\n[yellow]Interrupted by user[/yellow]")
        sys.exit(130)
    except Exception as e:
        console.print(f"[red]Error:[/red] {e}")
        sys.exit(1)
