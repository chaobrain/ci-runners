"""Read-only detection of external compute processes on configured GPUs.

Return states in Slurm GRES index order, never process identifiers or user
information. Missing or ambiguous observations are not evidence of an idle GPU.
"""
import csv
import json
import os
import pwd
import re
import subprocess
import time
from pathlib import Path

from compute_launcher import Launcher_Request


PROBE_TIMEOUT = 2.0
GPU_STATUS_INTERVAL = 3.0
GPU_EXEMPTIONS_FILENAME = "gpu-occupancy-exemptions.json"
GPU_NAMED_PROCESS_QUERY = "--query-compute-apps=gpu_uuid,pid,process_name"
PCI_ADDRESS = re.compile(r"([0-9a-f]{4,8}):([0-9a-f]{2}):([0-9a-f]{2})\.([0-7])", re.I)
GPU_UUID = re.compile(r"GPU-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.I)


def GPU_LoadExemptions(path, node):
    """Load the exact process and account pairs for this executor."""
    try:
        rules = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return frozenset()
    except ValueError as error:
        raise ValueError(f"{path}: invalid JSON ({error})") from error
    if not isinstance(rules, dict) or set(rules) - {"ignored_process_types", "process_exemptions"}:
        raise ValueError(f"{path}: expected GPU occupancy exemption rules")
    # NVIDIA's compute-process query already omits pure Graphics ("G").
    if rules.get("ignored_process_types", ["G"]) != ["G"]:
        raise ValueError(f"{path}: ignored_process_types must be [\"G\"]")
    entries = rules.get("process_exemptions", [])
    if not isinstance(entries, list):
        raise ValueError(f"{path}: process_exemptions must be a list")
    exemptions = set()
    for entry in entries:
        if (not isinstance(entry, dict) or set(entry) != {"node", "process_name", "user"}
                or any(not isinstance(value, str) or not value.strip() for value in entry.values())):
            raise ValueError(f"{path}: each exemption requires node, process_name and user")
        if entry["node"] == node:
            exemptions.add((entry["process_name"], entry["user"]))
    return frozenset(exemptions)


def _query(fields, deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("GPU probe deadline expired")
    return subprocess.run(
        ["nvidia-smi", fields, "--format=csv,noheader,nounits"],
        env={**os.environ, "LC_ALL": "C"}, check=True, capture_output=True, text=True,
        timeout=remaining,
    ).stdout


def _rows(output, columns=2):
    for row in csv.reader(output.splitlines(), skipinitialspace=True, strict=True):
        if not row or (len(row) == 1 and not row[0].strip()):
            continue
        if len(row) != columns:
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


def _process_state(pid, index, active_scopes, process_name, exemptions):
    if not pid.isdecimal() or int(pid) <= 0:
        return "unknown"
    try:
        matches = _process_scopes(int(pid)).intersection(active_scopes)
    except (OSError, ValueError, UnicodeError):
        return "unknown"
    if len(matches) > 1:
        return "unknown"
    if matches:
        return "free" if index in active_scopes[next(iter(matches))] else "busy"
    if any(name == process_name for name, _ in exemptions):
        try:
            status = Path("/proc", pid, "status").read_text()
            # The second Uid field is the process's effective Linux user.
            uid = re.search(r"^Uid:[ \t]+\d+[ \t]+(\d+)", status, re.MULTILINE)
            if uid and (process_name, pwd.getpwuid(int(uid[1])).pw_name) in exemptions:
                return "free"
        except (OSError, ValueError, KeyError):
            pass  # Keep treating the process as busy when its account cannot be verified.
    return "busy"


def check_gpu_occupancy(mapping, active_scopes, *, isolated=False, exemptions=frozenset()):
    """Return a complete IDX -> state snapshot with a bounded NVIDIA probe.

    active_scopes maps exact live CI scope names to their Slurm GPU indices.
    Exemptions apply only to matching external processes. Pure graphics do not
    appear in the compute-process query.
    """
    unknown = {str(index): "unknown" for index in mapping}
    if not unknown:
        return unknown
    deadline = time.monotonic() + PROBE_TIMEOUT
    try:
        named_processes = bool(exemptions)
        if isolated:
            request = {"operation": "gpu_status"}
            if named_processes:
                request["include_process_names"] = True
            status = json.loads(Launcher_Request(request, timeout=PROBE_TIMEOUT, isolated=True))
            uuids = status["uuids"]
            output = status["processes"]
            # Older installed launchers return the original two columns.
            named_processes = status.get("process_names_included") is True
        else:
            uuids = _gpu_uuids(_query("--query-gpu=uuid,pci.bus_id", deadline))
            query = GPU_NAMED_PROCESS_QUERY if named_processes else "--query-compute-apps=gpu_uuid,pid"
            output = _query(query, deadline)
        supplemental_names = {}
        if isolated and exemptions and not named_processes and output.strip():
            # Older launchers still determine which GPU/PID pairs exist. On
            # nodes permitting direct NVIDIA queries, fill in names only.
            now = time.monotonic()
            names_deadline = now + min(0.5, (deadline - now) / 2)
            try:
                supplemental_names = {
                    (uuid.lower(), pid): Path(name).name
                    for uuid, pid, name in _rows(_query(GPU_NAMED_PROCESS_QUERY, names_deadline), 3)
                }
            except (OSError, subprocess.SubprocessError, TimeoutError, ValueError, csv.Error):
                pass  # An unavailable name cannot authorize an exemption.
        indices = GPU_ConfiguredIndices(mapping, uuids)
        inventory = {uuid.lower() for uuid in uuids}
        processes = _rows(output, 3 if named_processes else 2)
        states = {str(index): "free" for index in mapping}
        priority = {"free": 0, "unknown": 1, "busy": 2}
        for gpu_uuid, pid, *details in processes:
            if time.monotonic() >= deadline:
                raise TimeoutError("GPU probe deadline expired")
            gpu_uuid = gpu_uuid.lower()
            if gpu_uuid not in inventory:
                raise ValueError("unrecognized process GPU")
            if gpu_uuid not in indices:
                continue  # Physical GPU not allocated to this executor.
            index = indices[gpu_uuid]
            process_name = Path(details[0]).name if details else supplemental_names.get((gpu_uuid, pid), "")
            state = _process_state(pid, index, active_scopes, process_name, exemptions)
            key = str(index)
            if priority[state] > priority[states[key]]:
                states[key] = state
        if time.monotonic() >= deadline:
            raise TimeoutError("GPU probe deadline expired")
        return states
    except (OSError, subprocess.SubprocessError, RuntimeError, KeyError, TypeError, ValueError, csv.Error):
        # A partial or failed query is never reported as free.
        return unknown
