"""Scenario G: the ladder stops at the first failed step, or before a step it predicts would pass the limit."""

from __future__ import annotations

import json
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from typer.testing import CliRunner

import olf_bench._cloud_ladder as ladder
from olf_bench._cost import CloudSample, PriceCatalog
from olf_bench._record import BenchError, BenchRecord
from olf_bench._scenarios import Target
from olf_bench.cli import app

FILE_BYTES = 10**10


def _catalog(tmp_path: Path) -> PriceCatalog:
    path = tmp_path / "c.yaml"
    path.write_text(
        "provider: c\nregion: r\ncurrency: EUR\nread_on: 2026-12-12\ncontrol_plane: {per_hour: 0}\n"
        "instances: {DEV1-XL: {per_hour: 1.0}}\nblock_storage: {}\nload_balancer: {per_hour: 0}\n"
        "object_storage: {per_gb_month: 0.73}\n",
        encoding="utf-8",
    )
    return PriceCatalog.load(path)


def _climb(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    steps: tuple[int, ...] = (4, 20, 100),
    fail_at: int | None = None,
    seconds_per_file: float = 60.0,
    entities: tuple[str, ...] = ("trips_00",),
) -> tuple[dict[str, Any], list[int]]:
    sample = CloudSample(at=time.time(), cpu_cores=1.0, memory_bytes=0, nodes={"dev1-xl": 2})
    monkeypatch.setattr(ladder, "_inventory_reader", lambda cfg: lambda: replace(sample, at=time.time()))
    staged: list[int] = []

    def stage(copies: int) -> dict[str, Any]:
        staged.append(copies)
        names = dict.fromkeys(entities, {})
        return {"entities": names, "corpus_bytes": copies * FILE_BYTES, "file_bytes": FILE_BYTES}

    def load(*args: Any) -> dict[str, Any]:
        copies, corpus = args[-2], args[-1]
        if copies == fail_at:
            raise BenchError("step silver: Floe Job OOMKilled")
        return {"files": copies, "corpus_bytes": corpus["corpus_bytes"], "etl_seconds": copies * seconds_per_file}

    monkeypatch.setattr(ladder, "_load", load)

    @contextmanager
    def session(_root: Path) -> Iterator[Any]:
        yield SimpleNamespace(inventory=SimpleNamespace(default_product=SimpleNamespace(id="trip_summary")))

    record = BenchRecord("cloud-ladder-c", environment={})
    target = Target(project_root=tmp_path, cluster_name="", kubeconfig_path=tmp_path / "k", output_dir=tmp_path)
    ladder.cloud_ladder(
        record,
        target,
        session=session,
        steps=steps,
        entities=["trips_00"],
        stage=stage,
        catalog=_catalog(tmp_path),
        idle_seconds=0,
        sample_interval=0.01,
        max_step_hours=18.0,
    )
    return {item.name: item.detail for item in record.measurements}["ladder"], staged


def test_the_first_failed_step_is_the_measured_ceiling(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    result, staged = _climb(tmp_path, monkeypatch, fail_at=20)

    assert [step["files"] for step in result["steps"]] == [4]
    assert result["ceiling"]["kind"] == "failed"
    assert result["ceiling"]["files"] == 20
    assert "OOMKilled" in result["ceiling"]["error"]
    assert staged == [4, 20]


def test_a_step_extrapolated_past_the_limit_is_not_paid_for(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # 1,000 s a file: 20 files is 5.6 h, 100 files would be 27.8 h, past 18 h.
    result, staged = _climb(tmp_path, monkeypatch, seconds_per_file=1000.0)

    assert [step["files"] for step in result["steps"]] == [4, 20]
    assert result["ceiling"] == {"kind": "predicted", "files": 100, "predicted_etl_seconds": 100000}
    assert staged == [4, 20]


def test_a_ladder_that_loads_every_step_has_no_ceiling(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    result, staged = _climb(tmp_path, monkeypatch)

    assert result["ceiling"] == {"kind": "not_reached"}
    assert staged == [4, 20, 100]


def test_a_corpus_staged_for_other_entities_stops_the_ladder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(BenchError, match="stage with --entities 1"):
        _climb(tmp_path, monkeypatch, entities=("trips_00", "trips_01"))


def test_steps_must_ascend(tmp_path: Path) -> None:
    result = CliRunner().invoke(
        app,
        ["cloud-ladder", "--provider", "scaleway", "--steps", "20 4", "--seed", "s.parquet", "--bucket", "b"]
        + ["--endpoint-url", "https://s3", "--region", "r", "--project-root", str(tmp_path)],
    )

    assert result.exit_code != 0
    assert "ascending" in result.output


def test_the_summary_shows_each_size_and_the_ceiling(tmp_path: Path) -> None:
    step = {
        "files": 4,
        "corpus_bytes": 4 * FILE_BYTES,
        "etl_seconds": 600.0,
        "tb_per_hour": 0.24,
        "cost": {"currency": "EUR", "total": 0.15, "per_tb": 3.75},
    }
    ladder_fact = {"steps": [step], "ceiling": {"kind": "failed", "files": 20, "error": "OOMKilled"}}
    path = tmp_path / "result.json"
    path.write_text(
        json.dumps(
            {
                "scenario": "cloud-ladder-scaleway",
                "status": "failed",
                "measurements": [{"name": "ladder", "status": "ok", "detail": ladder_fact}],
            }
        ),
        encoding="utf-8",
    )

    output = CliRunner().invoke(app, ["summarize", str(path)]).output

    assert "| 4 | 0.04 | 600.0 s | 0.24 | 0.15 EUR | 3.75 EUR |" in output
    assert "Ceiling, measured: 20 files failed: OOMKilled" in output


def test_a_load_that_fails_outside_the_harness_is_still_the_ceiling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unreachable(*args: Any) -> dict[str, Any]:
        raise RuntimeError("Dagster endpoint did not become reachable.")

    sample = CloudSample(at=time.time(), cpu_cores=1.0, memory_bytes=0, nodes={"dev1-xl": 2})
    monkeypatch.setattr(ladder, "_inventory_reader", lambda cfg: lambda: replace(sample, at=time.time()))
    monkeypatch.setattr(ladder, "_load", unreachable)

    @contextmanager
    def session(_root: Path) -> Iterator[Any]:
        yield SimpleNamespace(inventory=SimpleNamespace(default_product=SimpleNamespace(id="trip_summary")))

    def stage(copies: int) -> dict[str, Any]:
        if copies == 20:
            raise BenchError("the drop does not match: 0 missing or wrong-sized, 80 unexpected")
        return {"entities": {"trips_00": {}}, "corpus_bytes": copies * FILE_BYTES, "file_bytes": FILE_BYTES}

    record = BenchRecord("cloud-ladder-c", environment={})
    target = Target(project_root=tmp_path, cluster_name="", kubeconfig_path=tmp_path / "k", output_dir=tmp_path)
    arguments: dict[str, Any] = dict(
        session=session, entities=["trips_00"], stage=stage, catalog=_catalog(tmp_path), idle_seconds=0
    )
    ladder.cloud_ladder(record, target, steps=(4,), sample_interval=0.01, max_step_hours=18.0, **arguments)
    failed = {item.name: item.detail for item in record.measurements}["ladder"]["ceiling"]

    assert failed["kind"] == "failed" and "reachable" in failed["error"]

    # A staging failure stops the ladder, and the fact is still written.
    record = BenchRecord("cloud-ladder-c", environment={})
    monkeypatch.setattr(ladder, "_load", lambda *args: {"files": 4, "corpus_bytes": 4 * FILE_BYTES, "etl_seconds": 1.0})
    with pytest.raises(BenchError, match="unexpected"):
        ladder.cloud_ladder(record, target, steps=(4, 20), sample_interval=0.01, max_step_hours=18.0, **arguments)
    stopped = {item.name: item.detail for item in record.measurements}["ladder"]

    assert [step["files"] for step in stopped["steps"]] == [4]
    assert stopped["ceiling"]["kind"] == "interrupted" and stopped["ceiling"]["files"] == 20


def test_a_step_with_an_unpriced_resource_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    @contextmanager
    def client(_cfg: Any) -> Iterator[Any]:
        yield None

    monkeypatch.setattr(ladder, "dagster_client", client)
    monkeypatch.setattr(ladder._pipeline, "run_job", lambda *args, **kwargs: None)
    monkeypatch.setattr(ladder, "postgres_snapshot", lambda cfg: None)
    monkeypatch.setattr(ladder, "record_postgres", lambda *args: None)
    monkeypatch.setattr(ladder, "_record_run", lambda *args: None)
    monkeypatch.setattr(ladder, "_check_tables", lambda *args, **kwargs: {})
    monkeypatch.setattr(ladder, "dropped_expected", lambda corpus: {})
    # A node type the catalog has no price for appears during the run.
    sampler = SimpleNamespace(
        samples=[CloudSample(at=time.time() - 10, cpu_cores=1.0, memory_bytes=0, nodes={"gp1-xs": 1})]
    )
    target = Target(project_root=tmp_path, cluster_name="", kubeconfig_path=tmp_path / "k", output_dir=tmp_path)
    corpus = {"corpus_bytes": 4 * FILE_BYTES, "file_bytes": FILE_BYTES}
    product = SimpleNamespace(id="trip_summary", job_name="trip_summary_pipeline")

    with pytest.raises(BenchError, match="no catalog price for gp1-xs"):
        ladder._load(
            BenchRecord("cloud-ladder-c", environment={}),
            target,
            None,
            sampler,
            _catalog(tmp_path),
            {},
            product,
            4,
            corpus,  # type: ignore[arg-type]
        )
