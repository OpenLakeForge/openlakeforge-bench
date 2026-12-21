from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from olf_bench import BenchError
from olf_bench._cost import (
    PRICES_DIR,
    CloudSample,
    PriceCatalog,
    StorageTimeline,
    catalog_for,
    etl_cost,
    hourly_rate,
    node_top,
    quantity,
    read_inventory,
    window_cost,
)

CATALOG = """\
provider: testcloud
region: r1
currency: EUR
read_on: 2026-12-09
hours_per_month: 730
control_plane: {per_hour: 0.1}
instances:
  small: {per_hour: 1.0, vcpu: 4, memory_gib: 16}
  big: {per_hour: 3.0, vcpu: 16, memory_gib: 64}
block_storage:
  fast: {per_gb_month: 0.73}
load_balancer: {per_hour: 0.5}
object_storage: {per_gb_month: 7.3}
"""


@pytest.fixture
def catalog(tmp_path: Path) -> PriceCatalog:
    path = tmp_path / "testcloud.yaml"
    path.write_text(CATALOG, encoding="utf-8")
    return PriceCatalog.load(path)


def _sample(at: float, nodes: dict[str, int], **extra: Any) -> CloudSample:
    return CloudSample(at=at, cpu_cores=2.0, memory_bytes=0, nodes=nodes, allocatable_cpu_cores=8.0, **extra)


def test_quantity_reads_kubernetes_units() -> None:
    assert quantity("10Gi") == 10 * 2**30
    assert quantity("500m") == 0.5
    assert quantity("100G") == 100e9
    assert quantity("4") == 4
    with pytest.raises(BenchError):
        quantity("ten")


def test_node_top_sums_every_node() -> None:
    output = "n1   1250m   31%   3000Mi   20%\nn2   2   50%   1Gi   10%\n"
    assert node_top(output) == (3.25, 3000 * 2**20 + 2**30)


def test_read_inventory_counts_billed_resources() -> None:
    answers = {
        "nodes": {
            "items": [
                {
                    "metadata": {"labels": {"node.kubernetes.io/instance-type": "small"}},
                    "status": {"allocatable": {"cpu": "3920m"}, "capacity": {"ephemeral-storage": "100G"}},
                },
                {
                    "metadata": {"labels": {"node.kubernetes.io/instance-type": "small"}},
                    "status": {"allocatable": {"cpu": "3920m"}, "capacity": {"ephemeral-storage": "50G"}},
                },
                {"metadata": {"labels": {}}, "status": {"allocatable": {"cpu": "2"}}},
            ]
        },
        "pv": {
            "items": [
                {"spec": {"storageClassName": "fast", "capacity": {"storage": "10G"}}},
                {"spec": {"storageClassName": "fast", "capacity": {"storage": "5G"}}},
            ]
        },
        "services": {"items": [{"spec": {"type": "LoadBalancer"}}, {"spec": {"type": "ClusterIP"}}]},
    }

    def kubectl(args: Sequence[str]) -> str:
        if args[0] == "top":
            return "n1 1000m 10% 1Gi 5%\n"
        return json.dumps(answers[args[1]])

    sample = read_inventory(kubectl, now=lambda: 5.0)

    assert sample.nodes == {"small": 2, "unknown": 1}
    assert sample.volumes_gb == {"fast": 15.0}
    assert sample.node_disk_gb == {"small": 150.0, "unknown": 0.0}
    assert sample.load_balancers == 1
    assert sample.allocatable_cpu_cores == 9.84
    assert (sample.at, sample.cpu_cores, sample.memory_bytes) == (5.0, 1.0, 2**30)


def test_window_cost_prorates_each_sample_until_the_next(catalog: PriceCatalog) -> None:
    # One small node for the first half hour, then a big one joins (autoscaling) for the second.
    samples = [_sample(0.0, {"small": 1}), _sample(1800.0, {"small": 1, "big": 1})]

    cost = window_cost(samples, catalog, 0.0, 3600.0)

    assert cost["by_item"]["nodes"] == pytest.approx(0.5 * 1.0 + 0.5 * 4.0)
    assert cost["by_item"]["control_plane"] == pytest.approx(0.1)
    assert cost["total"] == pytest.approx(2.6)
    assert cost["mean_per_hour"] == pytest.approx(2.6)
    assert cost["peak_nodes"] == {"big": 1, "small": 1}
    assert cost["cpu_utilisation_mean"] == 0.25
    assert cost["unpriced"] == []


def test_window_cost_starts_from_the_sample_in_force(catalog: PriceCatalog) -> None:
    samples = [_sample(0.0, {"small": 1}), _sample(100.0, {"big": 1})]

    cost = window_cost(samples, catalog, 50.0, 3650.0)

    assert cost["by_item"]["nodes"] == pytest.approx(50 / 3600 * 1.0 + 3550 / 3600 * 3.0)


def test_window_cost_prices_storage_and_names_what_it_cannot_price(catalog: PriceCatalog) -> None:
    samples = [_sample(0.0, {"small": 1, "mystery": 2}, volumes_gb={"fast": 100.0, "slow": 1.0}, load_balancers=1)]
    storage = StorageTimeline(((0.0, 1_000_000_000_000),))

    cost = window_cost(samples, catalog, 0.0, 3600.0, storage)

    assert cost["by_item"]["block_storage"] == pytest.approx(100 * 0.73 / 730)
    assert cost["by_item"]["load_balancers"] == pytest.approx(0.5)
    assert cost["by_item"]["object_storage"] == pytest.approx(1000 * 7.3 / 730)
    assert cost["unpriced"] == ["mystery", "storage class slow"]


def test_storage_timeline_holds_the_last_step() -> None:
    timeline = StorageTimeline(((10.0, 5), (20.0, 9)))
    assert [timeline.bytes_at(moment) for moment in (0.0, 10.0, 15.0, 25.0)] == [0, 5, 5, 9]


def test_etl_cost_separates_the_part_above_idle() -> None:
    run = {"total": 3.0, "seconds": 1800.0, "currency": "EUR"}
    idle = {"mean_per_hour": 2.0}

    cost = etl_cost(run, idle, corpus_bytes=2 * 10**12)

    assert cost["above_idle"] == pytest.approx(2.0)
    assert cost["per_tb"] == pytest.approx(1.5)
    assert etl_cost({"total": None}, idle, corpus_bytes=1) == {"total": None}


@pytest.mark.parametrize("provider", ["scaleway", "ovhcloud"])
def test_shipped_catalogs_load(provider: str) -> None:
    catalog = catalog_for(provider)
    assert catalog.provider == provider
    assert catalog.instances_per_hour
    assert all(price > 0 for price in catalog.instances_per_hour.values())
    assert (PRICES_DIR / f"{provider}.yaml").is_file()


def test_catalog_adds_a_billed_local_disk_to_the_node_price(tmp_path: Path) -> None:
    path = tmp_path / "diskcloud.yaml"
    path.write_text(
        "provider: diskcloud\nregion: r\ncurrency: EUR\nread_on: 2026-12-21\n"
        "control_plane: {per_hour: 0}\n"
        "instances: {big: {per_hour: 0.2, local_disk_gib: 200}, plain: {per_hour: 0.1}}\n"
        "local_disk: {per_gib_hour: 0.0001}\n"
        "block_storage: {}\nload_balancer: {per_hour: 0}\nobject_storage: {per_gb_month: 0}\n",
        encoding="utf-8",
    )
    catalog = PriceCatalog.load(path)
    assert catalog.instances_per_hour["big"] == pytest.approx(0.22)
    assert catalog.instances_per_hour["plain"] == pytest.approx(0.1)


def test_shipped_ovhcloud_catalog_prices_the_node_disk() -> None:
    assert catalog_for("ovhcloud").instances_per_hour["b3-32"] == pytest.approx(0.2046 + 200 * 0.000146)


def test_hourly_rate_prices_a_root_disk_billed_as_block_storage(tmp_path: Path) -> None:
    path = tmp_path / "rootcloud.yaml"
    path.write_text(
        "provider: rootcloud\nregion: r\ncurrency: EUR\nread_on: 2026-12-21\nhours_per_month: 100\n"
        "control_plane: {per_hour: 0}\n"
        "instances: {blockroot: {per_hour: 1, root_disk: ssd}, localroot: {per_hour: 1}}\n"
        "block_storage: {ssd: {per_gb_month: 2}}\nload_balancer: {per_hour: 0}\nobject_storage: {per_gb_month: 0}\n",
        encoding="utf-8",
    )
    catalog = PriceCatalog.load(path)
    sample = CloudSample(
        at=0.0,
        cpu_cores=0.0,
        memory_bytes=0,
        nodes={"blockroot": 3, "localroot": 1},
        node_disk_gb={"blockroot": 450.0, "localroot": 100.0},
    )
    # Only the block-backed root disks: 450 GB x 2 per GB-month / 100 hours.
    assert hourly_rate(sample, catalog)["per_hour"]["block_storage"] == pytest.approx(9.0)


def test_shipped_scaleway_catalog_bills_the_pro2_root_disk() -> None:
    assert catalog_for("scaleway").root_disk_per_gb_month["pro2-s"] == pytest.approx(0.0949)


def test_catalog_for_names_the_missing_file(tmp_path: Path) -> None:
    with pytest.raises(BenchError, match="no price catalog"):
        catalog_for("nowhere", tmp_path)
