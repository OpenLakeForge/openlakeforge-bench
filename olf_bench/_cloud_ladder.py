"""Scenario G: how far one cloud stage scales. Scenario F's ETL at growing corpus sizes, until a step fails.

The operator deploys the stage and its project once, as for scenario F. Then, for each step of `steps` (file
counts, ascending), this:

1. re-stages the Bronze bucket at that many files with `stage` (the staging script adds files, never re-copies);
2. runs the product job once over the whole corpus, with each layer's time, cluster CPU/RAM and Floe Jobs;
3. checks Silver's rows and Gold's totals against the corpus, as F does;
4. prices the ETL window at list prices: in total, above idle and per TB.

Silver writes `overwrite` and Gold is materialized as tables, so every step reloads the whole corpus at its size.
The project, and its image, are the same at every step: only the expected totals change.

The first step that fails (an OOM kill, a Floe or Dagster deadline, a Trino memory limit, a wrong total) is the
ceiling: the result names it, its cause, and the largest size that loaded. Before each step the harness
extrapolates the ETL time from the previous step's throughput. When it would pass `max_step_hours`, the ladder
stops without paying for the step and records a predicted ceiling, not a measured one.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from olf.infra.e2e._shell import E2EConfig

from olf_bench import _cost, _pipeline, _resources
from olf_bench._cloud_cost import CORPUS_SUM_TOLERANCE, _describe, _inventory_reader
from olf_bench._dagster import dagster_client
from olf_bench._many_tables_scenario import _record_run
from olf_bench._parquet_project import dropped_expected
from olf_bench._parquet_scenario import _check_tables
from olf_bench._postgres_stats import record_postgres
from olf_bench._postgres_stats import snapshot as postgres_snapshot
from olf_bench._record import BenchError, BenchRecord
from olf_bench._scenarios import Session, Target

Stage = Callable[[int], Mapping[str, Any]]


def cloud_ladder(
    record: BenchRecord,
    target: Target,
    *,
    session: Session,
    steps: Sequence[int],
    entities: Sequence[str],
    stage: Stage,
    catalog: _cost.PriceCatalog,
    idle_seconds: int,
    sample_interval: float,
    max_step_hours: float,
) -> None:
    record.fact("price_catalog", catalog.describe())
    with session(target.project_root) as cfg:
        product = cfg.inventory.default_product
        reader = _inventory_reader(cfg)
        with _resources.Sampler([], interval=sample_interval, read=reader) as sampler:
            first = reader()
            record.fact("inventory_at_start", _describe(first))
            gaps = _cost.hourly_rate(first, catalog)["unpriced"]
            if gaps:
                raise BenchError(f"no catalog price for {', '.join(gaps)}; add it to the price catalog first")
            idle_start = time.time()
            with record.timed("idle", seconds_requested=idle_seconds):
                time.sleep(idle_seconds)
            idle = _cost.window_cost(_priced(sampler), catalog, idle_start, time.time())
            record.fact("hourly_idle", idle)

            loaded: list[dict[str, Any]] = []
            ceiling: dict[str, Any] = {"kind": "not_reached"}
            try:
                for copies in steps:
                    if loaded:
                        last = loaded[-1]
                        predicted = last["etl_seconds"] * copies / last["files"]
                        if predicted > max_step_hours * 3600:
                            ceiling = {"kind": "predicted", "files": copies, "predicted_etl_seconds": round(predicted)}
                            break
                    try:
                        with record.timed(f"step_{copies}_stage", files=copies) as detail:
                            corpus = stage(copies)
                            detail.update(corpus_bytes=corpus["corpus_bytes"], file_bytes=corpus["file_bytes"])
                        if sorted(corpus["entities"]) != sorted(entities):
                            raise BenchError(
                                f"the corpus has entities {sorted(corpus['entities'])}, the deployed project "
                                f"{sorted(entities)}: stage with --entities {len(entities)}"
                            )
                    except BaseException as exc:
                        # An operator error, not a ceiling: the ladder stops, and says it did not finish.
                        ceiling = {"kind": "interrupted", "files": copies, "error": str(exc) or type(exc).__name__}
                        raise
                    try:
                        loaded.append(_load(record, target, cfg, sampler, catalog, idle, product, copies, corpus))
                    # Any failed load is the ceiling: an OOM kill, a deadline, a Dagster endpoint that did not answer.
                    except Exception as exc:  # noqa: BLE001
                        ceiling = {"kind": "failed", "files": copies, "corpus_bytes": corpus["corpus_bytes"]}
                        ceiling["error"] = str(exc) or type(exc).__name__
                        break
            finally:
                # Written even when staging stops the ladder, so the summary still shows the sizes that loaded.
                record.fact("ladder", {"steps": loaded, "ceiling": ceiling, "max_step_hours": max_step_hours})


def _load(
    record: BenchRecord,
    target: Target,
    cfg: E2EConfig,
    sampler: _resources.Sampler,
    catalog: _cost.PriceCatalog,
    idle: Mapping[str, Any],
    product: Any,
    copies: int,
    corpus: Mapping[str, Any],
) -> dict[str, Any]:
    """One full load of the corpus at `copies` files: its run, its tables and its cost."""
    expected = dropped_expected(dict(corpus))
    corpus_bytes = int(corpus["corpus_bytes"])
    with record.timed(f"step_{copies}_etl", product=product.id, files=copies, corpus_bytes=corpus_bytes) as detail:
        start = time.time()
        postgres_before = postgres_snapshot(cfg)
        try:
            with dagster_client(cfg) as client:
                _pipeline.run_job(client, product.job_name, detail, timeout_seconds=target.job_timeout_seconds)
        finally:
            end = time.time()
            record_postgres(cfg, detail, postgres_before)
            _record_run(cfg, sampler, detail)
            storage = _cost.StorageTimeline(((start, corpus_bytes),))
            run = _cost.window_cost(_priced(sampler), catalog, start, end, storage)
            detail["cost"] = _cost.etl_cost(run, idle, corpus_bytes=corpus_bytes)
    if run.get("unpriced"):
        # A resource that appeared during the run has no price: the step's total is partial, so the step fails.
        raise BenchError(f"no catalog price for {', '.join(run['unpriced'])}; add it to the price catalog")
    with record.timed(f"step_{copies}_tables") as checked:
        checked.update(_check_tables(cfg, expected, tolerance=CORPUS_SUM_TOLERANCE))
    seconds = end - start
    return {
        "files": copies,
        "corpus_bytes": corpus_bytes,
        "etl_seconds": round(seconds, 3),
        "tb_per_hour": round(corpus_bytes / 1e12 / (seconds / 3600), 6) if seconds else None,
        "cost": detail["cost"],
    }


def _priced(sampler: _resources.Sampler) -> list[_cost.CloudSample]:
    return [sample for sample in list(sampler.samples) if isinstance(sample, _cost.CloudSample)]
