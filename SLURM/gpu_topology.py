"""只读核对 GPU 子组并解析真实 /dev/nvidiaN 设备编号。

可选的本机只读检查工具，不由 External Slurm 部署程序远程调用。
输入为 gpu_groups JSON；只依赖 Python 标准库和已有的 nvidia-smi。
"""

import argparse
import csv
import json
import re
import subprocess
import xml.etree.ElementTree as ET
from itertools import combinations


def _query(*args: str) -> str:
    return subprocess.run(
        ["nvidia-smi", *args], check=True, capture_output=True, text=True, timeout=30,
    ).stdout


def parse_device_minors(query_csv: str, query_xml: str) -> dict[int, int]:
    """通过 PCI 地址将 nvidia-smi GPU 序号映射到 Linux device minor。"""
    xml_devices = {}
    for gpu in ET.fromstring(query_xml).findall("gpu"):
        pci_id = gpu.attrib["id"].strip().lower()
        if pci_id in xml_devices:
            raise ValueError(f"重复的 GPU PCI 地址：{pci_id}")
        xml_devices[pci_id] = int(gpu.findtext("minor_number", "-1"))
    minors = {}
    for index_text, pci_text in csv.reader(query_csv.splitlines(), skipinitialspace=True):
        index = int(index_text)
        minor = xml_devices.get(pci_text.strip().lower(), -1)
        if index < 0 or minor < 0 or index in minors or minor in minors.values():
            raise ValueError(f"GPU{index} 的设备编号缺失或重复")
        minors[index] = minor
    if not minors or len(minors) != len(xml_devices):
        raise ValueError("GPU 查询结果与 XML 设备清单不一致")
    return minors


def parse_topology(output: str) -> dict[int, dict]:
    """解析 topo -m 的 GPU 链路与 CPU NUMA Affinity，允许额外 NIC 列。"""
    lines = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", output).splitlines()
    header_index = next(
        (i for i, line in enumerate(lines) if "CPU Affinity" in line and "NUMA Affinity" in line),
        None,
    )
    if header_index is None:
        raise ValueError("nvidia-smi topo -m 缺少 CPU/NUMA Affinity 列")
    columns = lines[header_index].split("CPU Affinity", 1)[0].split()
    gpu_columns = {
        int(label[3:]): i for i, label in enumerate(columns)
        if re.fullmatch(r"GPU[0-9]+", label)
    }
    rows = {}
    for line in lines[header_index + 1:]:
        cells = line.split()
        if not cells or not re.fullmatch(r"GPU[0-9]+", cells[0]):
            continue
        index = int(cells[0][3:])
        # GPU 行依次为行名、GPU/NIC 链路列、CPU Affinity、NUMA Affinity。
        if len(cells) < len(columns) + 3 or index in rows:
            raise ValueError(f"GPU{index} 的拓扑矩阵行不完整或重复")
        rows[index] = {
            "numa_node": int(cells[len(columns) + 2]),
            "links": {peer: cells[position + 1] for peer, position in gpu_columns.items()},
        }
    if not gpu_columns or set(rows) != set(gpu_columns):
        raise ValueError("GPU 拓扑矩阵的行列不一致")
    return rows


def resolve_groups(groups: list[dict], minors: dict[int, int], topology: dict[int, dict]) -> dict:
    """校验完整、不重叠的 GPU 分组，按 device minor 排序输出设备定义。"""
    if set(minors) != set(topology):
        raise ValueError("GPU 设备清单与拓扑矩阵的 GPU 序号不一致")
    devices = []
    assigned = set()
    gres_types = set()
    pci_links = {"PIX", "PXB", "PHB", "NODE", "SYS"}
    for group in groups:
        gres_type = group["gres_type"]
        members = group["gpu_indices"]
        numa_node = group["numa_node"]
        interconnect = group["interconnect"]
        if not gres_type or gres_type in gres_types or not members:
            raise ValueError(f"空 GPU 子组或重复 GRES 类型：{gres_type}")
        gres_types.add(gres_type)
        if interconnect not in ("nvlink", "pcie"):
            raise ValueError(f"未知 GPU 互联类型：{interconnect}")
        for index in members:
            if index in assigned or index not in minors:
                raise ValueError(f"GPU{index} 不存在或被重复分组")
            actual_numa = topology[index]["numa_node"]
            if actual_numa != numa_node:
                raise ValueError(f"GPU{index} 位于 NUMA{actual_numa}，清单预期 NUMA{numa_node}")
            assigned.add(index)
            devices.append({
                "gpu_index": index,
                "minor": minors[index],
                "file": f"/dev/nvidia{minors[index]}",
                "gres_type": gres_type,
                "slurm_cores": group.get("slurm_cores", ""),
            })
        for a, b in combinations(members, 2):
            links = (topology[a]["links"][b], topology[b]["links"][a])
            expected = (
                all(re.fullmatch(r"NV[0-9]+", link) for link in links)
                if interconnect == "nvlink"
                else all(link in pci_links for link in links)
            )
            if not expected:
                raise ValueError(
                    f"GPU{a}/GPU{b} 实测链路为 {links}，清单预期 {interconnect}"
                )
    if assigned != set(minors):
        raise ValueError(f"以下实际 GPU 未分组：{sorted(set(minors) - assigned)}")
    return {"devices": sorted(devices, key=lambda device: device["minor"])}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gpu_groups", help="该节点 gpu_groups 的 JSON")
    args = parser.parse_args()
    try:
        groups = json.loads(args.gpu_groups)
        minors = parse_device_minors(
            _query("--query-gpu=index,pci.bus_id", "--format=csv,noheader"),
            _query("-q", "-x"),
        )
        topology = parse_topology(_query("topo", "-m"))
        print(json.dumps(resolve_groups(groups, minors, topology), ensure_ascii=False))
    except (ValueError, KeyError, TypeError, ET.ParseError, OSError, subprocess.SubprocessError) as error:
        parser.exit(1, f"GPU 拓扑核对失败：{error}\n")


if __name__ == "__main__":
    main()
