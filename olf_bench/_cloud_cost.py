"""Scenario F: what one hour of a cloud deployment and one ~1 TB Parquet ETL cost, on Scaleway or OVHcloud.

The operator deploys the stage (`cloud-cost-project` writes the project around their own cloud profile) and drops
the corpus into its Bronze bucket with `scripts/stage_parquet_corpus.py`. This then holds a window of
`window_seconds` (one hour by default) on the running platform:

1. `idle_before_seconds` of nothing: the platform's hourly rate when no work runs;
2. the product job once, over the whole corpus: Bronze checks the delivery, Silver (Floe) writes it to Iceberg,
   Gold (dbt on Trino) aggregates it, each layer with its time and cluster CPU/RAM;
3. Silver's rows against the delivery manifest and Gold's totals against the corpus aggregates;
4. idle again until the window ends. An ETL longer than the window extends it, and the result says so.

Throughout, `_cost` samples the billed inventory (nodes by instance type, volumes, load balancers) and node usage,
and prices it with the provider's catalog: the result carries the hourly rate idle, the window's cost, and the
ETL's cost in total, above idle and per TB. Numbers are list prices, VAT excluded; the invoice is reconciled after.
"""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from typing import Any

from olf.infra.e2e._shell import E2EConfig, kubectl

from olf_bench import _cost, _pipeline, _resources
from olf_bench._dagster import dagster_client
from olf_bench._many_tables_scenario import _record_run
from olf_bench._parquet_scenario import _check_tables
from olf_bench._postgres_stats import record_postgres
from olf_bench._postgres_stats import snapshot as postgres_snapshot
from olf_bench._record import BenchError, BenchRecord
from olf_bench._scenarios import Session, Target

# Trino sums ~10^10 doubles in parallel; the expected sums are the seed's multiplied by the file count.
CORPUS_SUM_TOLERANCE = 1e-6


def cloud_cost(
    record: BenchRecord,
    target: Target,
    *,
    session: Session,
    expected: Mapping[str, Any],
    catalog: _cost.PriceCatalog,
    window_seconds: int,
    idle_before_seconds: int,
    sample_interval: float,
) -> None:
    corpus_bytes = int(expected["corpus_bytes"])
    record.fact(
        "corpus",
        {
            "files": expected["files"],
            "file_bytes": expected["file_bytes"],
            "corpus_bytes": corpus_bytes,
            "rows": sum(table["rows"] for table in expected["silver"].values()),
            "silver_tables": len(expected["silver"]),
            "bucket": expected["bucket"],
        },
    )
    record.fact("price_catalog", catalog.describe())
    with session(target.project_root) as cfg:
        product = cfg.inventory.default_product
        reader = _inventory_reader(cfg)
        with _resources.Sampler([], interval=sample_interval, read=reader) as sampler:
            window_start = time.time()
            # Moments the cost windows are cut at; a step that fails leaves the later ones at "now".
            marks: dict[str, float] = {}
            storage = [(window_start, corpus_bytes)]
            try:
                first = reader()
                record.fact("inventory_at_start", _describe(first))
                gaps = _cost.hourly_rate(first, catalog)["unpriced"]
                if gaps:
                    # Stop before the hour and the ETL are paid for: a cost with a gap cannot be quoted.
                    raise BenchError(f"no catalog price for {', '.join(gaps)}; add it to the price catalog first")
                with record.timed("idle_before", seconds_requested=idle_before_seconds):
                    time.sleep(idle_before_seconds)
                marks["idle_end"] = time.time()

                with record.timed("etl", product=product.id) as detail:
                    postgres_before = postgres_snapshot(cfg)
                    try:
                        with dagster_client(cfg) as client:
                            _pipeline.run_job(
                                client, product.job_name, detail, timeout_seconds=target.job_timeout_seconds
                            )
                    finally:
                        marks["etl_end"] = time.time()
                        record_postgres(cfg, detail, postgres_before)
                        _record_run(cfg, sampler, detail)

                with record.timed("etl_tables") as detail:
                    detail.update(_check_tables(cfg, expected, tolerance=CORPUS_SUM_TOLERANCE))
                    silver_bytes = sum(table["data_file_bytes"] for table in detail["silver"].values())
                    storage.append((marks["etl_end"], corpus_bytes + silver_bytes))

                remaining = window_start + window_seconds - time.time()
                with record.timed("idle_after", seconds_requested=max(0, round(remaining))):
                    if remaining > 0:
                        time.sleep(remaining)
                record.fact("inventory_at_end", _describe(reader()))
            finally:
                # A failed or stopped run still cost money: price whatever was sampled.
                now = time.time()
                idle_end = marks.get("idle_end", now)
                summary = cost_summary(
                    sampler.samples,
                    catalog,
                    window=(window_start, now),
                    idle=(window_start, idle_end),
                    etl=(idle_end, marks.get("etl_end", now)),
                    storage=_cost.StorageTimeline(tuple(storage)),
                    corpus_bytes=corpus_bytes,
                    window_seconds_requested=window_seconds,
                    sampler_errors=sampler.errors,
                )
                record.fact("cost", summary)
        if summary["unpriced"]:
            # Every number is kept; the run fails so a partial price is never read as the price.
            raise BenchError(
                f"no catalog price for {', '.join(summary['unpriced'])}; add it to prices/{catalog.provider}.yaml"
            )


def cost_summary(
    samples: Sequence[_resources.Sample],
    catalog: _cost.PriceCatalog,
    *,
    window: tuple[float, float],
    idle: tuple[float, float],
    etl: tuple[float, float],
    storage: _cost.StorageTimeline,
    corpus_bytes: int,
    window_seconds_requested: int,
    sampler_errors: int = 0,
) -> dict[str, Any]:
    """Hourly rate idle, the window's cost, and the ETL's cost three ways; `unpriced` names any gap."""
    priced = [sample for sample in samples if isinstance(sample, _cost.CloudSample)]
    if not priced:
        return {"currency": catalog.currency, "error": "no inventory sample was taken", "unpriced": []}
    idle_cost = _cost.window_cost(priced, catalog, *idle, storage)
    run_cost = _cost.window_cost(priced, catalog, *etl, storage)
    whole = _cost.window_cost(priced, catalog, *window, storage)
    unpriced = sorted(set(idle_cost.get("unpriced", [])) | set(whole.get("unpriced", [])))
    return {
        "currency": catalog.currency,
        "prices_read_on": catalog.read_on,
        "hourly_idle": idle_cost,
        "window": whole,
        "window_overrun_seconds": max(0.0, round(window[1] - window[0] - window_seconds_requested, 3)),
        "etl_window": run_cost,
        "etl": _cost.etl_cost(run_cost, idle_cost, corpus_bytes=corpus_bytes),
        "sampler_errors": sampler_errors,
        "unpriced": unpriced,
    }


def _inventory_reader(cfg: E2EConfig):  # noqa: ANN202
    def run(args: Sequence[str]) -> str:
        try:
            return kubectl(cfg, list(args), capture=True)
        except Exception as exc:  # noqa: BLE001 - the sampler counts a failed reading and keeps going
            raise BenchError(str(exc) or type(exc).__name__) from exc

    return lambda: _cost.read_inventory(run, now=time.time)


def _describe(sample: _cost.CloudSample) -> dict[str, Any]:
    return {
        "nodes": sample.nodes,
        "allocatable_cpu_cores": sample.allocatable_cpu_cores,
        "volumes_gb": sample.volumes_gb,
        "node_disk_gb": sample.node_disk_gb,
        "load_balancers": sample.load_balancers,
        "cpu_cores": sample.cpu_cores if sample.usage_available else None,
        "memory_bytes": sample.memory_bytes if sample.usage_available else None,
    }
