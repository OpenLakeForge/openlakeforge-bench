"""Scenario H: the day's events run in order, a failure does not end the day, and the month is priced from it."""

from __future__ import annotations

import datetime as dt
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import olf_bench._cloud_day as day
from olf_bench._cost import CloudSample, PriceCatalog
from olf_bench._record import BenchError, BenchRecord
from olf_bench._scenarios import Target

FILE_BYTES = 10**10


def _catalog(tmp_path: Path) -> PriceCatalog:
    path = tmp_path / "c.yaml"
    path.write_text(
        "provider: c\nregion: r\ncurrency: EUR\nread_on: 2026-12-12\ncontrol_plane: {per_hour: 0}\n"
        "instances: {DEV1-XL: {per_hour: 1.0}}\nblock_storage: {}\nload_balancer: {per_hour: 0}\n"
        "object_storage: {per_gb_month: 0.02}\n",
        encoding="utf-8",
    )
    return PriceCatalog.load(path)


def _corpus(copies: int) -> dict[str, Any]:
    return {"files": copies, "corpus_bytes": copies * FILE_BYTES, "file_bytes": FILE_BYTES}


def _day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, fail: str = "", revision: str = ""
) -> tuple[dict[str, Any], list[tuple[str, Any]]]:
    """Run a 3-second day with every cluster call faked; return the record's measurements and what ran, in order."""
    sample = CloudSample(at=time.time(), cpu_cores=1.0, memory_bytes=0, nodes={"dev1-xl": 2})
    monkeypatch.setattr(day, "_inventory_reader", lambda cfg: lambda: replace(sample, at=time.time()))
    ran: list[tuple[str, Any]] = []

    def load(cfg: Any, product: Any, corpus: Any, detail: dict, *args: Any, tags: Any = None) -> None:
        stage = args[-1]
        ran.append((f"load_{stage}", tags))
        if stage == fail:
            raise RuntimeError(f"{stage} run failed")  # not a BenchError, as a Dagster client error is not
        args[2][f"{stage}_bronze"] = corpus["corpus_bytes"]
        args[2][f"{stage}_silver"] = corpus["corpus_bytes"] // 2

    @contextmanager
    def client(_cfg: Any) -> Iterator[Any]:
        yield SimpleNamespace(launch=lambda job: ran.append(("launch", job)) or "run-1")

    def record_tables(cfg: Any, corpus: Any, detail: dict, storage: dict, stage: str) -> None:
        storage[f"{stage}_bronze"] = corpus["corpus_bytes"]
        storage[f"{stage}_silver"] = corpus["corpus_bytes"] // 2

    monkeypatch.setattr(day, "_load", load)
    monkeypatch.setattr(day, "dagster_client", client)
    monkeypatch.setattr(day, "_record_run", lambda *args: None)
    monkeypatch.setattr(day, "_record_tables", record_tables)
    monkeypatch.setattr(day, "stage_catalog_name", lambda cfg: "olf_prod")
    monkeypatch.setattr(day, "trino_query", lambda cfg, sql: ran.append(("bi", sql)) or "1")
    monkeypatch.setattr(day._pipeline, "follow_run", lambda *args, **kwargs: ran.append(("follow", args[2])))
    monkeypatch.setattr(day, "_promote", lambda target, rev, detail: ran.append(("promote", rev)))

    @contextmanager
    def session(_root: Path) -> Iterator[Any]:
        yield SimpleNamespace(
            inventory=SimpleNamespace(default_product=SimpleNamespace(job_name="trip_summary_pipeline"))
        )

    record = BenchRecord("cloud-day-c", environment={})
    target = Target(project_root=tmp_path, cluster_name="", kubeconfig_path=tmp_path / "k", output_dir=tmp_path)
    plan = day.DayPlan(window_seconds=3, dev_iterations=2, launch_prod=True, revision=revision)
    day.cloud_day(
        record,
        target,
        prod_session=session,
        dev_session=session,
        stage_prod=_corpus,
        stage_dev=_corpus,
        catalog=_catalog(tmp_path),
        plan=plan,
        sample_interval=0.05,
    )
    return {item.name: item for item in record.measurements}, ran


def test_the_day_runs_its_events_in_order(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    measured, ran = _day(tmp_path, monkeypatch, revision="sha256:abc")

    work = [name for name, _ in ran if name != "bi"]
    assert work == ["load_prod", "load_dev", "launch", "follow", "load_dev", "load_dev", "promote"]
    assert [tags for name, tags in ran if name == "load_dev"][1:] == [day.FULL_REFRESH_TAGS] * 2
    assert measured["prod_delivery"].detail["files"] == 105
    assert measured["prod_nightly_run"].status == "ok"
    bi = measured["bi"].detail
    assert bi["rounds"] == 1 and bi["queries"] == len(day.BI_QUERIES) and bi["failures"] == 0
    assert all("olf_prod.trip_summary" in sql for name, sql in ran if name == "bi")
    assert measured["month"].detail["total"] > 0
    assert measured["day_cost"].detail["by_item"]["object_storage"] > 0


def test_a_failed_event_is_recorded_and_the_day_goes_on(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    measured, ran = _day(tmp_path, monkeypatch, fail="dev", revision="sha256:abc")

    assert measured["dev_iteration_1"].status == "failed"
    assert measured["dev_iteration_2"].status == "failed"
    assert ("promote", "sha256:abc") in ran
    assert "day_cost" in measured and "month" in measured


def test_a_window_shorter_than_a_day_needs_the_harness_to_launch_the_night(tmp_path: Path) -> None:
    target = Target(project_root=tmp_path, cluster_name="", kubeconfig_path=tmp_path / "k", output_dir=tmp_path)

    with pytest.raises(BenchError, match="--launch-prod"):
        day.cloud_day(
            BenchRecord("cloud-day-c", environment={}),
            target,
            prod_session=None,  # type: ignore[arg-type]
            dev_session=None,  # type: ignore[arg-type]
            stage_prod=_corpus,
            stage_dev=_corpus,
            catalog=_catalog(tmp_path),
            plan=day.DayPlan(window_seconds=3600),
            sample_interval=1.0,
        )


def test_the_next_fire_of_a_daily_cron() -> None:
    noon = dt.datetime(2026, 12, 12, 12, 0, tzinfo=dt.UTC).timestamp()

    assert day.next_fire("0 1 * * *", noon) == dt.datetime(2026, 12, 13, 1, 0, tzinfo=dt.UTC).timestamp()
    assert day.next_fire("30 13 * * *", noon) == dt.datetime(2026, 12, 12, 13, 30, tzinfo=dt.UTC).timestamp()
    with pytest.raises(BenchError, match="daily cron"):
        day.next_fire("0 */2 * * *", noon)


def test_the_month_holds_the_days_compute_and_a_growing_store(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    priced_day = {"seconds": 86400, "total": 30.0, "by_item": {"nodes": 24.0, "object_storage": 6.0}}
    storage = {"prod_bronze": 10**12, "prod_silver": 5 * 10**11, "dev_bronze": 4 * 10**10, "dev_silver": 2 * 10**10}

    month = day.month_estimate(priced_day, catalog, storage=storage, delta_bytes=5 * 10**10, dev_iterations=6)

    # 1 EUR an hour of compute, for the catalog's 730 hours.
    assert month["compute"] == 730.0
    # 1,560 GB held, 75 GB a day for 30 days averaged as 1,125 GB, and 30 kept DEV Silver copies of 20 GB.
    assert month["storage_bytes"]["month_mean"] == 1_560 * 10**9 + 1_125 * 10**9 + 600 * 10**9
    assert month["object_storage"] == round(3_285 * 0.02, 2)
    assert month["total"] == round(730.0 + 3_285 * 0.02, 2)


def test_an_unpriced_day_gives_no_month(tmp_path: Path) -> None:
    month = day.month_estimate(
        {"seconds": 10, "total": None}, _catalog(tmp_path), storage={}, delta_bytes=0, dev_iterations=1
    )

    assert month["total"] is None


def test_a_day_with_an_unpriced_resource_gives_no_month(tmp_path: Path) -> None:
    priced_day = {"seconds": 10, "total": 1.0, "by_item": {}, "unpriced": ["gp1-xs"]}

    month = day.month_estimate(priced_day, _catalog(tmp_path), storage={}, delta_bytes=0, dev_iterations=1)

    assert month["total"] is None and "gp1-xs" in month["error"]


def test_the_summary_shows_the_day_and_the_month(tmp_path: Path) -> None:
    import json

    from typer.testing import CliRunner

    from olf_bench.cli import app

    facts = {
        "day_cost": {"currency": "EUR", "total": 21.0, "seconds": 86400, "cpu_utilisation_mean": 0.12},
        "bi": {"queries": 1200, "failures": 0, "all": {"p50": 1.4, "p95": 3.2}},
        "month": {
            "currency": "EUR",
            "compute": 590.0,
            "object_storage": 40.5,
            "total": 630.5,
            "storage_bytes": {"month_mean": 2.5e12, "daily_growth": 75e9},
            "assumptions": {"hours_per_month": 730},
        },
    }
    path = tmp_path / "result.json"
    path.write_text(
        json.dumps(
            {
                "scenario": "cloud-day-scaleway",
                "status": "ok",
                "measurements": [{"name": name, "status": "ok", "detail": detail} for name, detail in facts.items()],
            }
        ),
        encoding="utf-8",
    )

    output = CliRunner().invoke(app, ["summarize", str(path)]).output

    assert (
        "| 21.00 EUR | 86400.0 s | 12.0% | 1200 | 0 | 1.4 s | 3.2 s | 590.00 EUR | 40.50 EUR | 630.50 EUR |" in output
    )
    assert "averaging 2.50 TB as PROD grows 75 GB a day" in output
