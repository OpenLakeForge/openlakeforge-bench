"""Scenario F: the project over a dropped corpus, the corpus layout, and the priced window."""

from __future__ import annotations

import importlib.util
import subprocess
from pathlib import Path
from typing import Any

import pytest

from olf_bench._cloud_cost import cost_summary
from olf_bench._cost import CloudSample, PriceCatalog, StorageTimeline
from olf_bench._many_tables import _PROFILE
from olf_bench._parquet_project import GOLD_SCHEMA, generate_dropped

COLUMNS = {"vendor_id": "int64", "payment_type": "int64", "trip_distance": "double", "total_amount": "double"}
CORPUS: dict[str, Any] = {
    "source": "NYC TLC yellow taxi trip records",
    "columns": COLUMNS,
    "bucket": "olf-dev-bronze",
    "files": 4,
    "file_bytes": 250,
    "corpus_bytes": 1000,
    "entities": {
        "trips_00": {"prefix": "taxi/trips_00/", "files": 2, "rows": 20},
        "trips_01": {"prefix": "taxi/trips_01/", "files": 2, "rows": 20},
    },
    "aggregates": {
        "rows": 40,
        "total_amount_sum": 400.0,
        "trip_distance_sum": 80.0,
        "by_payment_type": {"1": {"rows": 40, "total_amount_sum": 400.0}},
    },
}


def _project(tmp_path: Path, corpus: dict[str, Any] = CORPUS) -> Path:
    profile = tmp_path / "openlakeforge.yaml"
    profile.write_text(_PROFILE, encoding="utf-8")
    project = tmp_path / "project"
    generate_dropped(project, corpus=corpus, profile=profile)
    return project


def test_each_entity_gets_a_contract_and_gold_reads_them_all(tmp_path: Path) -> None:
    project = _project(tmp_path)
    code = project / "lakehouse_code"

    totals = (code / "gold/trip_summary/dbt/models/gold/mart_trip_totals.sql").read_text()
    pipeline = (code / "pipelines/dagster/trip_summary.py").read_text()

    assert sorted(path.name for path in (code / "silver/mobility/contracts/floe").glob("trips_*.yml")) == [
        "trips_00.yml",
        "trips_01.yml",
    ]
    assert "source('silver', 'trips_00')" in totals and "source('silver', 'trips_01')" in totals
    assert 'SILVER_INPUTS = ("trips_00", "trips_01",)' in pipeline
    assert not (code / "bronze/taxi/examples").exists()


def test_expected_json_holds_each_table_and_the_corpus_totals(tmp_path: Path) -> None:
    import json

    expected = json.loads((_project(tmp_path) / "expected.json").read_text())

    assert expected["silver"] == {"mobility_silver.trips_00": {"rows": 20}, "mobility_silver.trips_01": {"rows": 20}}
    assert expected["gold"][f"{GOLD_SCHEMA}.mart_trip_totals"]["trips"] == 40
    assert expected["corpus_bytes"] == 1000


def test_the_profile_is_the_operators_own(tmp_path: Path) -> None:
    assert (_project(tmp_path) / "openlakeforge.yaml").read_text() == _PROFILE


def test_an_entity_outside_its_source_path_is_refused(tmp_path: Path) -> None:
    corpus = {**CORPUS, "entities": {"trips_00": {"prefix": "elsewhere/", "files": 1, "rows": 1}}}
    with pytest.raises(ValueError, match="must sit under taxi/trips_00/"):
        _project(tmp_path, corpus)


@pytest.mark.parametrize(
    "command",
    [
        ["olf", "project", "validate", "--project"],
        ["olf", "check", "contracts", "--repo-root"],
    ],
)
def test_the_platform_accepts_the_generated_project(tmp_path: Path, command: list[str]) -> None:
    project = _project(tmp_path)

    result = subprocess.run([*command, str(project)], capture_output=True, text=True, check=False)

    assert result.returncode == 0, result.stdout + result.stderr


def test_the_corpus_is_dealt_round_robin_over_the_entities() -> None:
    pytest.importorskip("boto3")
    path = Path(__file__).parent.parent / "scripts" / "stage_parquet_corpus.py"
    spec = importlib.util.spec_from_file_location("stage_parquet_corpus", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    keys = module.layout(5, 2)

    assert keys == {
        "trips_00": [f"taxi/trips_00/part-{index:05d}.parquet" for index in (0, 2, 4)],
        "trips_01": [f"taxi/trips_01/part-{index:05d}.parquet" for index in (1, 3)],
    }
    assert module.scaled(CORPUS["aggregates"], 3)["by_payment_type"]["1"] == {"rows": 120, "total_amount_sum": 1200.0}


def _catalog(tmp_path: Path) -> PriceCatalog:
    path = tmp_path / "c.yaml"
    path.write_text(
        "provider: c\nregion: r\ncurrency: EUR\nread_on: 2026-12-09\ncontrol_plane: {per_hour: 0}\n"
        "instances: {DEV1-XL: {per_hour: 1.0}}\nblock_storage: {}\nload_balancer: {per_hour: 0}\n"
        "object_storage: {per_gb_month: 0.73}\n",
        encoding="utf-8",
    )
    return PriceCatalog.load(path)


def test_cost_summary_prices_idle_window_and_etl(tmp_path: Path) -> None:
    # Two nodes (2/h) and 1 TB stored (1/h) the whole hour; the ETL runs from minute 10 to minute 40.
    samples = [
        CloudSample(at=float(t), cpu_cores=1.0, memory_bytes=0, nodes={"dev1-xl": 2}) for t in range(0, 3600, 60)
    ]

    summary = cost_summary(
        samples,
        _catalog(tmp_path),
        window=(0.0, 3600.0),
        idle=(0.0, 600.0),
        etl=(600.0, 2400.0),
        storage=StorageTimeline(((0.0, 10**12),)),
        corpus_bytes=10**12,
        window_seconds_requested=3600,
    )

    assert summary["hourly_idle"]["mean_per_hour"] == pytest.approx(3.0)
    assert summary["window"]["total"] == pytest.approx(3.0)
    assert summary["etl"]["total"] == pytest.approx(1.5)
    assert summary["etl"]["above_idle"] == pytest.approx(0.0, abs=1e-9)
    assert summary["etl"]["per_tb"] == pytest.approx(1.5)
    assert summary["window_overrun_seconds"] == 0.0
    assert summary["unpriced"] == []


def test_cost_summary_without_samples_says_so(tmp_path: Path) -> None:
    summary = cost_summary(
        [],
        _catalog(tmp_path),
        window=(0.0, 1.0),
        idle=(0.0, 1.0),
        etl=(1.0, 1.0),
        storage=StorageTimeline(),
        corpus_bytes=1,
        window_seconds_requested=1,
    )
    assert summary["error"] == "no inventory sample was taken"
