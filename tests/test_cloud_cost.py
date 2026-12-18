"""Scenario F: the project over a dropped corpus, the corpus layout, and the priced window."""

from __future__ import annotations

import argparse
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

    totals = (code / "gold/models/trip_summary/mart_trip_totals.sql").read_text()
    products = (code / "pipelines/products.py").read_text()

    assert sorted(path.name for path in (code / "silver/mobility/contracts").glob("trips_*.yml")) == [
        "trips_00.yml",
        "trips_01.yml",
    ]
    assert "source('mobility', 'trips_00')" in totals and "source('mobility', 'trips_01')" in totals
    # The harness launches every run of scenarios F and G: no schedule.
    assert '"trip_summary": ProductOverrides(cadence=ProductCadence(cron=None))' in products
    assert not (code / "bronze/taxi/examples").exists()


def test_the_code_holds_no_stage_bound_value(tmp_path: Path) -> None:
    # `olf infra deploy --phase artifacts` refuses a revision whose files contain `s3://` or `http://`.
    code = _project(tmp_path) / "lakehouse_code"

    for path in code.rglob("*"):
        if path.is_file():
            text = path.read_text(encoding="utf-8")
            assert "s3://" not in text.lower() and "http://" not in text, path


def test_the_daily_variant_is_loaded_by_its_prod_schedule(tmp_path: Path) -> None:
    profile = tmp_path / "openlakeforge.yaml"
    profile.write_text(_PROFILE, encoding="utf-8")
    generate_dropped(tmp_path / "p", corpus=CORPUS, profile=profile, daily=True, prod_cron="30 0 * * *")

    products = (tmp_path / "p/lakehouse_code/pipelines/products.py").read_text()

    assert 'ProductCadence(cron="30 0 * * *", enabled_in_prod=True)' in products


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


class _Listing:
    """An S3 client that lists `keys` (key -> size) and serves one delivery manifest."""

    def __init__(self, keys: dict[str, int], manifest: dict[str, Any] | None = None) -> None:
        self.keys, self.manifest = keys, manifest
        self.deleted: list[str] = []

    def get_paginator(self, name: str) -> Any:
        keys = self.keys

        class _Pages:
            def paginate(self, *, Bucket: str, Prefix: str) -> list[dict[str, Any]]:
                return [{"Contents": [{"Key": k, "Size": v} for k, v in keys.items() if k.startswith(Prefix)]}]

        return _Pages()

    def delete_objects(self, *, Bucket: str, Delete: dict[str, Any]) -> None:
        self.deleted += [item["Key"] for item in Delete["Objects"]]

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        import io
        import json

        return {"Body": io.BytesIO(json.dumps(self.manifest).encode())}


FLOE_STATE = "taxi/trips_00/.floe/state/mobility/trips_00/state.json"


def _stage_module() -> Any:
    path = Path(__file__).parent.parent / "scripts" / "stage_parquet_corpus.py"
    spec = importlib.util.spec_from_file_location("stage_parquet_corpus", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_a_later_drop_does_not_count_floe_state_as_delivered() -> None:
    # Once Silver has read an entity, Floe keeps its state under the entity's prefix in the same bucket.
    pytest.importorskip("boto3")
    client = _Listing({"taxi/trips_00/part-00000.parquet": 250, FLOE_STATE: 90})

    assert _stage_module().listed(client, "b", "taxi/trips_") == {"taxi/trips_00/part-00000.parquet": 250}


def test_delete_still_removes_floe_state(monkeypatch: pytest.MonkeyPatch) -> None:
    # Teardown needs an empty bucket, Floe's state included.
    pytest.importorskip("boto3")
    module = _stage_module()
    client = _Listing({"taxi/trips_00/part-00000.parquet": 250, FLOE_STATE: 90})
    monkeypatch.setattr(module, "client", lambda args: client)

    module.delete(argparse.Namespace(bucket="b"))

    assert sorted(client.deleted) == [FLOE_STATE, "taxi/trips_00/part-00000.parquet"]


def _drop_loader(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, keys: dict[str, int]) -> Any:
    pytest.importorskip("boto3")
    pytest.importorskip("openlakeforge_runtime.bronze_csv")
    path = _project(tmp_path) / "lakehouse_code/bronze/taxi/dlt/taxi.py"
    spec = importlib.util.spec_from_file_location("drop_loader", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    manifest = {"prefix": "taxi/trips_00/", "keys": ["taxi/trips_00/part-00000.parquet"], "file_bytes": 250, "rows": 10}
    monkeypatch.setattr(module.boto3, "client", lambda *args, **kwargs: _Listing(keys, manifest))
    monkeypatch.setenv("OPENLAKEFORGE_STORAGE_BRONZE_BUCKET", "olf-dev-bronze")
    return module


def test_the_bronze_check_ignores_floe_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    loader = _drop_loader(tmp_path, monkeypatch, {"taxi/trips_00/part-00000.parquet": 250, FLOE_STATE: 90})

    assert loader.load_taxi_entities_to_bronze(("trips_00",))["trips_00"].rows == 10


def test_the_bronze_check_still_refuses_a_stray_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    keys = {"taxi/trips_00/part-00000.parquet": 250, "taxi/trips_00/stray.parquet": 250}
    loader = _drop_loader(tmp_path, monkeypatch, keys)

    with pytest.raises(RuntimeError, match="1 unexpected"):
        loader.load_taxi_entities_to_bronze(("trips_00",))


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


def test_the_daily_variant_appends_new_files_and_reads_silver_once(tmp_path: Path) -> None:
    profile = tmp_path / "openlakeforge.yaml"
    profile.write_text(_PROFILE, encoding="utf-8")
    project = tmp_path / "daily"
    generate_dropped(project, corpus=CORPUS, profile=profile, daily=True)
    code = project / "lakehouse_code"
    models = code / "gold/models/trip_summary"

    source = (code / "bronze/taxi/source.yaml").read_text()
    domain = (code / "silver/mobility/domain.yml").read_text()

    assert source.count("load: { mode: incremental, cursor: pickup_at") == 2
    assert 'incremental_mode: "file"' in domain and 'write_mode: "append"' in domain
    assert "source('mobility', 'trips_00')" in (models / "fct_trips_by_day_zone.sql").read_text()
    for mart in ("mart_trip_totals", "mart_trips_by_payment", "mart_trips_by_day", "mart_trips_by_zone"):
        sql = (models / f"{mart}.sql").read_text()
        assert "ref('fct_trips_by_day_zone')" in sql and "source(" not in sql


def test_the_default_variant_reloads_everything(tmp_path: Path) -> None:
    code = _project(tmp_path) / "lakehouse_code"

    assert "load:" not in (code / "bronze/taxi/source.yaml").read_text()
    assert 'write_mode: "overwrite"' in (code / "silver/mobility/domain.yml").read_text()
    assert sorted(path.name for path in (code / "gold/models/trip_summary").glob("*.sql")) == [
        "mart_trip_totals.sql",
        "mart_trips_by_payment.sql",
    ]


def test_the_project_has_openlakeforges_current_layout(tmp_path: Path) -> None:
    code = _project(tmp_path) / "lakehouse_code"

    assert 'entities: "contracts/*.yml"' in (code / "silver/mobility/domain.yml").read_text()
    assert '- "*/domain.yml"' in (code / "silver/floe.yml").read_text()
    assert "+group: trip_summary" in (code / "gold/dbt_project.yml").read_text()
    assert (code / "gold/macros/generate_schema_name.sql").is_file()
    assert "- name: mobility" in (code / "gold/models/_sources/mobility.yml").read_text()
