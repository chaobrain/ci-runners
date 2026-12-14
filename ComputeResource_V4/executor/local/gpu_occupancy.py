"""Read-only detection of external compute processes on configured GPUs.

Return states in Slurm GRES index order, never process identifiers or user
information. Missing or ambiguous observations are not evidence of an idle GPU.
"""
import csv
import json
import os
import re
import subprocess
import time
from pathlib import Path

from compute_launcher import Launcher_Request


PROBE_TIMEOUT = 2.0
GPU_STATUS_INTERVAL = 3.0
PCI_ADDRESS = re.compile(r"([0-9a-f]{4,8}):([0-9a-f]{2}):([0-9a-f]{2})\.([0-7])", re.I)
GPU_UUID = re.compile(r"GPU-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.I)


def _query(fields, deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("GPU probe deadline expired")
    return subprocess.run(
        ["nvidia-smi", fields, "--format=csv,noheader,nounits"],
        env={**os.environ, "LC_ALL": "C"}, check=True, capture_output=True, text=True,
        timeout=remaining,
    ).stdout


def _rows(output):
    for row in csv.reader(output.splitlines(), skipinitialspace=True, strict=True):
        if not row or (len(row) == 1 and not row[0].strip()):
            continue
        if len(row) != 2:
            raise ValueError("invalid GPU query output")
        yield tuple(value.strip() for value in row)


def _gpu_uuids(output):
    """CUDA ordinals use PCI bus order, not nvidia-smi's enumeration order."""
    devices = {}
    uuids = set()
    for gpu_uuid, pci in _rows(output):
        match = PCI_ADDRESS.fullmatch(pci)
        gpu_uuid = gpu_uuid.lower()
        if not match or not GPU_UUID.fullmatch(gpu_uuid) or gpu_uuid in uuids:
            raise ValueError("ambiguous GPU identity")
        address = tuple(int(part, 16) for part in match.groups())
        if address in devices:
            raise ValueError("duplicate GPU PCI address")
        devices[address] = gpu_uuid
        uuids.add(gpu_uuid)
    if not devices:
        raise ValueError("empty GPU inventory")
    return [devices[address] for address in sorted(devices)]


def GPU_ConfiguredIndices(mapping, uuids):
    """Resolve the existing Slurm -> CUDA map without guessing missing devices."""
    if (not isinstance(uuids, list) or not uuids
            or any(not isinstance(uuid, str) or not GPU_UUID.fullmatch(uuid) for uuid in uuids)
            or len({uuid.lower() for uuid in uuids}) != len(uuids)):
        raise ValueError("invalid GPU UUID inventory")
    indices = {}
    for index, ordinal in mapping.items():
        # The existing mapper accepts a list as well as a scalar. A GPU IDX
        # must identify one physical GPU for per-device availability updates.
        if isinstance(ordinal, list) and len(ordinal) == 1:
            ordinal = ordinal[0]
        if type(ordinal) is not int or not 0 <= ordinal < len(uuids):
            raise ValueError("invalid CUDA ordinal")
        gpu_uuid = uuids[ordinal].lower()
        if gpu_uuid in indices:
            raise ValueError("duplicate configured GPU")
        indices[gpu_uuid] = index
    return indices


def _process_scopes(pid):
    """Find complete cgroup path components; a substring is not a CI scope."""
    lines = Path("/proc", str(pid), "cgroup").read_text().splitlines()
    scopes = set()
    if not lines:
        raise ValueError("missing process cgroups")
    for line in lines:
        fields = line.split(":", 2)
        if len(fields) != 3 or not fields[2].startswith("/"):
            raise ValueError("invalid process cgroups")
        scopes.update(fields[2].split("/"))
    return scopes


def _process_state(pid, index, active_scopes):
    if not pid.isdecimal() or int(pid) <= 0:
        return "unknown"
    try:
        matches = _process_scopes(int(pid)).intersection(active_scopes)
    except (OSError, ValueError, UnicodeError):
        return "unknown"
    if len(matches) > 1:
        return "unknown"
    if len(matches) == 1 and index in active_scopes[next(iter(matches))]:
        return "free"
    return "busy"


def check_gpu_occupancy(mapping, active_scopes, *, isolated=False):
    """Return a complete IDX -> state snapshot with a bounded NVIDIA probe.

    active_scopes maps exact live CI scope names to their Slurm GPU indices.
    A process on a card outside its CI allocation is still external occupancy.
    """
    unknown = {str(index): "unknown" for index in mapping}
    if not unknown:
        return unknown
    deadline = time.monotonic() + PROBE_TIMEOUT
    try:
        if isolated:
            status = json.loads(Launcher_Request({"operation": "gpu_status"}, timeout=PROBE_TIMEOUT, isolated=True))
            uuids = status["uuids"]
            output = status["processes"]
        else:
            uuids = _gpu_uuids(_query("--query-gpu=uuid,pci.bus_id", deadline))
            output = _query("--query-compute-apps=gpu_uuid,pid", deadline)
        indices = GPU_ConfiguredIndices(mapping, uuids)
        inventory = {uuid.lower() for uuid in uuids}
        processes = _rows(output)
        states = {str(index): "free" for index in mapping}
        priority = {"free": 0, "unknown": 1, "busy": 2}
        for gpu_uuid, pid in processes:
            if time.monotonic() >= deadline:
                raise TimeoutError("GPU probe deadline expired")
            gpu_uuid = gpu_uuid.lower()
            if gpu_uuid not in inventory:
                raise ValueError("unrecognized process GPU")
            if gpu_uuid not in indices:
                continue  # Physical GPU not allocated to this executor.
            index = indices[gpu_uuid]
            state = _process_state(pid, index, active_scopes)
            key = str(index)
            if priority[state] > priority[states[key]]:
                states[key] = state
        if time.monotonic() >= deadline:
            raise TimeoutError("GPU probe deadline expired")
        return states
    except (OSError, subprocess.SubprocessError, RuntimeError, KeyError, TypeError, ValueError, csv.Error):
        # A partial or failed query is never reported as free.
        return unknown
