"""What a cloud deployment costs while it runs: billed inventory sampled from Kubernetes, priced from a catalog.

A cloud bill lags by a day and is per month, so a one-hour benchmark cannot read its cost from the invoice. Instead,
every `interval` seconds the sampler reads what the provider bills for — the nodes and their instance types, the
PersistentVolumes and their storage classes, node root disks that are block volumes, the LoadBalancer Services —
and node CPU and memory from metrics-server (`kubectl top nodes`). Pricing that inventory with
`prices/<provider>.yaml` (list prices, VAT excluded, each with its source page and the date it was read) gives the
cost of any window, prorated to the second.
Object storage is priced from byte counts the scenario knows (the dropped files, then Silver's Iceberg files).

The invoice is still the reference: the runbook reconciles these numbers with the provider's billing the next day.
An instance type or storage class missing from the catalog is reported as `unpriced`, never priced at zero.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from olf_bench._record import BenchError
from olf_bench._resources import Sample

PRICES_DIR = Path(__file__).resolve().parent.parent / "prices"
INSTANCE_TYPE_LABELS = ("node.kubernetes.io/instance-type", "beta.kubernetes.io/instance-type")
_QUANTITY = re.compile(r"^([0-9.]+)([KMGTPE]i?|[kmgtpe]|)$")
_QUANTITY_UNITS = {
    "": 1,
    "k": 1e3,
    "K": 1e3,
    "M": 1e6,
    "G": 1e9,
    "T": 1e12,
    "P": 1e15,
    "Ki": 2**10,
    "Mi": 2**20,
    "Gi": 2**30,
    "Ti": 2**40,
    "Pi": 2**50,
    "m": 1e-3,
}
ITEMS = ("nodes", "control_plane", "block_storage", "load_balancers", "object_storage")

Kubectl = Callable[[Sequence[str]], str]


@dataclass(frozen=True)
class CloudSample(Sample):
    """One reading: node usage (the `Sample` fields) plus what the provider bills for at that moment."""

    nodes: dict[str, int] = field(default_factory=dict)
    volumes_gb: dict[str, float] = field(default_factory=dict)
    # Root filesystem of the nodes by instance type (ephemeral-storage capacity), GB. A little under the disk size.
    node_disk_gb: dict[str, float] = field(default_factory=dict)
    load_balancers: int = 0
    allocatable_cpu_cores: float = 0.0
    # False when `kubectl top` failed (no metrics-server): cpu_cores and memory_bytes are then 0, not a reading.
    usage_available: bool = True


@dataclass(frozen=True)
class PriceCatalog:
    provider: str
    region: str
    currency: str
    read_on: str
    hours_per_month: float
    control_plane_per_hour: float
    instances_per_hour: dict[str, float]
    block_storage_per_gb_month: dict[str, float]
    # Instance types whose root disk is a block volume billed apart (Scaleway PRO2, POP2), by price per GB-month.
    root_disk_per_gb_month: dict[str, float]
    load_balancer_per_hour: float
    object_storage_per_gb_month: float
    raw: dict[str, Any]

    @classmethod
    def load(cls, path: Path) -> PriceCatalog:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        try:
            return cls(
                provider=data["provider"],
                region=data["region"],
                currency=data["currency"],
                read_on=str(data["read_on"]),
                hours_per_month=float(data.get("hours_per_month", 730)),
                control_plane_per_hour=float(data["control_plane"]["per_hour"]),
                # Node labels spell instance types in either case (DEV1-XL, dev1-xl): match without it. A node's
                # local disk, where the provider bills it apart (OVHcloud), is part of its hourly price.
                instances_per_hour={
                    name.lower(): float(item["per_hour"])
                    + float(item.get("local_disk_gib", 0)) * float(data.get("local_disk", {}).get("per_gib_hour", 0))
                    for name, item in data["instances"].items()
                },
                block_storage_per_gb_month={
                    name: float(item["per_gb_month"]) for name, item in data["block_storage"].items()
                },
                root_disk_per_gb_month={
                    name.lower(): float(data["block_storage"][item["root_disk"]]["per_gb_month"])
                    for name, item in data["instances"].items()
                    if "root_disk" in item
                },
                load_balancer_per_hour=float(data["load_balancer"]["per_hour"]),
                object_storage_per_gb_month=float(data["object_storage"]["per_gb_month"]),
                raw=data,
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise BenchError(f"{path}: not a price catalog ({exc})") from exc

    def describe(self) -> dict[str, Any]:
        return {"provider": self.provider, "region": self.region, "currency": self.currency, "read_on": self.read_on}


def catalog_for(provider: str, prices_dir: Path = PRICES_DIR) -> PriceCatalog:
    path = prices_dir / f"{provider}.yaml"
    if not path.is_file():
        raise BenchError(f"no price catalog for {provider!r}: expected {path}")
    return PriceCatalog.load(path)


def quantity(value: str) -> float:
    """A Kubernetes quantity (`10Gi`, `500m`, `2`) as a plain number."""
    match = _QUANTITY.match(value.strip())
    if not match:
        raise BenchError(f"unparseable Kubernetes quantity {value!r}")
    return float(match.group(1)) * _QUANTITY_UNITS[match.group(2)]


def read_inventory(kubectl: Kubectl, *, now: Callable[[], float]) -> CloudSample:
    """Nodes by instance type, PersistentVolumes by storage class, LoadBalancers, and node usage."""
    nodes_json = json.loads(kubectl(["get", "nodes", "-o", "json"]))
    nodes: dict[str, int] = {}
    disks: dict[str, float] = {}
    allocatable = 0.0
    for node in nodes_json.get("items", []):
        labels = node.get("metadata", {}).get("labels", {})
        kind = next((labels[label] for label in INSTANCE_TYPE_LABELS if label in labels), "unknown").lower()
        nodes[kind] = nodes.get(kind, 0) + 1
        allocatable += quantity(node.get("status", {}).get("allocatable", {}).get("cpu", "0"))
        disk = node.get("status", {}).get("capacity", {}).get("ephemeral-storage", "0")
        disks[kind] = disks.get(kind, 0.0) + quantity(disk) / 1e9
    volumes: dict[str, float] = {}
    for volume in json.loads(kubectl(["get", "pv", "-o", "json"])).get("items", []):
        spec = volume.get("spec", {})
        storage_class = spec.get("storageClassName") or "none"
        volumes[storage_class] = (
            volumes.get(storage_class, 0.0) + quantity(spec.get("capacity", {}).get("storage", "0")) / 1e9
        )
    services = json.loads(kubectl(["get", "services", "-A", "-o", "json"])).get("items", [])
    balancers = sum(1 for item in services if item.get("spec", {}).get("type") == "LoadBalancer")
    # Usage needs metrics-server, which olf does not install; the bill does not, so a sample without it still counts.
    try:
        cpu, memory = node_top(kubectl(["top", "nodes", "--no-headers"]))
        usage = True
    except BenchError:
        cpu, memory, usage = 0.0, 0, False
    return CloudSample(
        at=now(),
        cpu_cores=cpu,
        memory_bytes=memory,
        nodes=dict(sorted(nodes.items())),
        volumes_gb={name: round(gb, 3) for name, gb in sorted(volumes.items())},
        node_disk_gb={name: round(gb, 3) for name, gb in sorted(disks.items())},
        load_balancers=balancers,
        allocatable_cpu_cores=round(allocatable, 3),
        usage_available=usage,
    )


def node_top(output: str) -> tuple[float, int]:
    """Summed CPU cores and memory bytes from `kubectl top nodes --no-headers`."""
    cpu = 0.0
    memory = 0
    for line in output.splitlines():
        fields = line.split()
        if len(fields) < 4:
            continue
        cpu += quantity(fields[1])
        memory += int(quantity(fields[3]))
    return round(cpu, 3), memory


@dataclass(frozen=True)
class StorageTimeline:
    """Bytes held in object storage from each moment on: (at, bytes) steps, sorted by time."""

    steps: tuple[tuple[float, int], ...] = ()

    def bytes_at(self, moment: float) -> int:
        held = 0
        for at, size in self.steps:
            if at <= moment:
                held = size
        return held


def hourly_rate(sample: CloudSample, catalog: PriceCatalog, object_bytes: int = 0) -> dict[str, Any]:
    """The cost per hour of what one sample shows, by item, and anything the catalog has no price for."""
    unpriced = [kind for kind in sample.nodes if kind not in catalog.instances_per_hour]
    unpriced += [
        f"storage class {name}" for name in sample.volumes_gb if name not in catalog.block_storage_per_gb_month
    ]
    per_hour = {
        "nodes": sum(count * catalog.instances_per_hour.get(kind, 0.0) for kind, count in sample.nodes.items()),
        "control_plane": catalog.control_plane_per_hour,
        "block_storage": (
            sum(gb * catalog.block_storage_per_gb_month.get(name, 0.0) for name, gb in sample.volumes_gb.items())
            + sum(gb * catalog.root_disk_per_gb_month.get(kind, 0.0) for kind, gb in sample.node_disk_gb.items())
        )
        / catalog.hours_per_month,
        "load_balancers": sample.load_balancers * catalog.load_balancer_per_hour,
        "object_storage": object_bytes / 1e9 * catalog.object_storage_per_gb_month / catalog.hours_per_month,
    }
    return {"per_hour": per_hour, "unpriced": unpriced}


def window_cost(
    samples: Sequence[CloudSample],
    catalog: PriceCatalog,
    start: float,
    end: float,
    storage: StorageTimeline | None = None,
) -> dict[str, Any]:
    """Cost of [start, end]: each sample's hourly rate held until the next sample, prorated to the second.

    The window is cut at `start` and `end`; the sample in force at `start` is the last one taken at or before it.
    """
    storage = storage or StorageTimeline()
    ordered = sorted(samples, key=lambda sample: sample.at)
    in_force = [sample for sample in ordered if sample.at <= start][-1:] + [
        sample for sample in ordered if start < sample.at < end
    ]
    if not in_force or end <= start:
        return {"seconds": max(0.0, round(end - start, 3)), "samples": 0, "total": None}
    totals = dict.fromkeys(ITEMS, 0.0)
    unpriced: set[str] = set()
    peak_nodes: dict[str, int] = {}
    utilisation = []
    for index, sample in enumerate(in_force):
        begin = max(sample.at, start)
        until = in_force[index + 1].at if index + 1 < len(in_force) else end
        hours = max(0.0, until - begin) / 3600
        rate = hourly_rate(sample, catalog, storage.bytes_at(begin))
        unpriced.update(rate["unpriced"])
        for item, value in rate["per_hour"].items():
            totals[item] += value * hours
        for kind, count in sample.nodes.items():
            peak_nodes[kind] = max(peak_nodes.get(kind, 0), count)
        if sample.allocatable_cpu_cores and sample.usage_available:
            utilisation.append(sample.cpu_cores / sample.allocatable_cpu_cores)
    seconds = end - start
    total = sum(totals.values())
    return {
        "seconds": round(seconds, 3),
        "samples": len(in_force),
        "currency": catalog.currency,
        "total": round(total, 6),
        "by_item": {item: round(value, 6) for item, value in totals.items()},
        "mean_per_hour": round(total / (seconds / 3600), 6),
        "peak_nodes": dict(sorted(peak_nodes.items())),
        "cpu_utilisation_mean": round(sum(utilisation) / len(utilisation), 4) if utilisation else None,
        "unpriced": sorted(unpriced),
    }


def etl_cost(run: Mapping[str, Any], idle: Mapping[str, Any], *, corpus_bytes: int) -> dict[str, Any]:
    """The ETL's cost three ways: the platform while it ran, the part above idle, and per TB loaded."""
    total = run.get("total")
    if total is None:
        return {"total": None}
    idle_rate = idle.get("mean_per_hour") or 0.0
    above_idle = total - idle_rate * run["seconds"] / 3600
    terabytes = corpus_bytes / 1e12
    return {
        "currency": run["currency"],
        "seconds": run["seconds"],
        "total": round(total, 6),
        "above_idle": round(above_idle, 6),
        "per_tb": round(total / terabytes, 6) if terabytes else None,
        "corpus_tb": round(terabytes, 6),
    }
