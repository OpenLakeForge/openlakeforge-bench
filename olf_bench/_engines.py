"""Scenario I: the same Gold build on each compute engine, over the same Silver.

Silver (Floe) takes most of an ETL's time and does not depend on the compute engine, so it is loaded once per corpus
size. Then, for each engine, the stage is redeployed with `spec.compute.engine` and the Gold models alone are rebuilt
`repeats` times. Every build's totals are checked against the corpus.

An engine that fails (an OOM kill, a type it cannot write) is a result: it is recorded and the next engine still runs.
The project is scenario H's Gold: one fact table over every Silver row, and four marts built from it.
"""

from __future__ import annotations

import contextlib
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import yaml
from olf.infra.e2e._shell import E2EConfig, E2EError
from olf.infra.e2e._trino import _trino_service

from olf_bench import _pipeline
from olf_bench._container_usage import Container, ContainerUsage, JobPods
from olf_bench._dagster import dagster_client
from olf_bench._parquet_project import PRODUCT
from olf_bench._parquet_scenario import _check_tables
from olf_bench._record import BenchError, BenchRecord
from olf_bench._scenarios import Session, Target, olf_command

ENGINES = ("trino", "polars", "duckdb")
GOLD_MODELS = (
    "fct_trips_by_day_zone",
    "mart_trip_totals",
    "mart_trips_by_payment",
    "mart_trips_by_day",
    "mart_trips_by_zone",
)

DEPLOYED_FIRST = "trino"

Price = Callable[[float, float], dict[str, Any]]


def set_engine(project: Path, engine: str) -> None:
    """Write `spec.compute.engine` in the project's own profile, which the scenario generated."""
    path = project / "openlakeforge.yaml"
    profile = yaml.safe_load(path.read_text(encoding="utf-8"))
    profile["spec"]["compute"] = {"engine": engine}
    path.write_text(yaml.safe_dump(profile, sort_keys=False), encoding="utf-8")


def deploy_artifacts(target: Target, project: Path, *, provider: str, log_name: str) -> None:
    if provider == "local":
        olf_command(target, ["deploy", "--phase", "artifacts"], project_root=project, log_name=log_name)
        return
    argv = [sys.executable, "-m", "olf.cli", "infra", "deploy", "--phase", "artifacts", "--provider", provider]
    argv += ["--project-root", str(project)]
    log_path = target.output_dir / "logs" / f"{log_name}.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("w", encoding="utf-8") as handle:
        done = subprocess.run(argv, stdout=handle, stderr=subprocess.STDOUT, check=False)
    if done.returncode:
        raise BenchError(f"olf infra deploy --phase artifacts exited {done.returncode}; see {log_path}")


def coordinator(cfg: E2EConfig) -> Container:
    service, namespace = _trino_service(cfg, None)
    return Container("trino", namespace, f"deploy/{service}-coordinator")


def load(
    record: BenchRecord, target: Target, cfg: E2EConfig, expected: Mapping[str, Any], *, label: str, tolerance: float
) -> None:
    """The whole product job once, so Silver holds the corpus; its time is recorded but compares nothing."""
    product = cfg.inventory.default_product
    with record.timed(f"{label}_load", product=product.id) as detail:
        with dagster_client(cfg) as client:
            _pipeline.run_job(client, product.job_name, detail, timeout_seconds=target.job_timeout_seconds)
    with record.timed(f"{label}_tables") as checked:
        checked.update(_check_tables(cfg, expected, tolerance=tolerance))


def compare_gold(
    record: BenchRecord,
    target: Target,
    *,
    session: Session,
    project: Path,
    provider: str,
    engines: Sequence[str],
    repeats: int,
    expected: Mapping[str, Any],
    tolerance: float,
    label: str,
    sample_interval: float,
    price: Price | None = None,
) -> list[dict[str, Any]]:
    """Rebuild Gold `repeats` times on each engine; returns, and records as `<label>_engines`, one row per engine.

    The stage runs `DEPLOYED_FIRST` on entry, so that engine is deployed again only when another one came before it.
    """
    deployed = DEPLOYED_FIRST
    rows: list[dict[str, Any]] = []
    try:
        for engine in engines:
            row: dict[str, Any] = {"label": label, "engine": engine, "runs": []}
            rows.append(row)
            try:
                if engine != deployed:
                    with record.timed(f"{label}_{engine}_deploy", engine=engine):
                        deployed = ""
                        set_engine(project, engine)
                        deploy_artifacts(target, project, provider=provider, log_name=f"{label}-{engine}")
                        deployed = engine
                with session(project) as cfg:
                    for repeat in range(1, repeats + 1):
                        row["runs"].append(
                            _build(
                                record, target, cfg, engine, repeat, label=label, interval=sample_interval, price=price
                            )
                        )
                        with record.timed(f"{label}_{engine}_{repeat}_tables") as checked:
                            checked.update(_check_tables(cfg, expected, tolerance=tolerance))
            except Exception as exc:  # noqa: BLE001 - this engine's result; the others still run
                row["error"] = str(exc) or type(exc).__name__
    finally:
        record.fact(f"{label}_engines", {"rows": rows})
    return rows


def _build(
    record: BenchRecord,
    target: Target,
    cfg: E2EConfig,
    engine: str,
    repeat: int,
    *,
    label: str,
    interval: float,
    price: Price | None,
) -> dict[str, Any]:
    product = cfg.inventory.default_product
    pods = JobPods.of(cfg)
    trino = coordinator(cfg)
    usage = ContainerUsage.on(cfg, lambda: [*pods.running(), trino], interval=interval)
    with record.timed(f"{label}_{engine}_{repeat}", engine=engine, product=product.id) as detail:
        start = time.time()
        try:
            with usage, dagster_client(cfg) as client:
                _pipeline.run_job(
                    client,
                    product.job_name,
                    detail,
                    timeout_seconds=target.job_timeout_seconds,
                    asset_selection=[[PRODUCT, model] for model in GOLD_MODELS],
                )
        finally:
            end = time.time()
            with contextlib.suppress(BenchError, E2EError, subprocess.TimeoutExpired, ValueError):
                pods.running()  # a kill after the last sample
            detail["usage"] = usage.window(start, end)
            detail["usage_errors"] = {"count": usage.errors, "last": usage.last_error}
            detail["oom_killed"] = sorted(pods.oom_killed.get(detail.get("run_id", ""), set()))
            if price is not None:
                detail["cost"] = price(detail.get("start") or start, detail.get("end") or end)
    # Where Gold computes: Trino's coordinator, or the dbt step's own pod. The CPU adds the run pod, where dbt itself
    # runs on Trino; in the dbt pod it is already counted.
    parts = detail["usage"]
    part = parts.get("trino" if engine == "trino" else "dbt", {})
    cpu = [used["cpu_seconds"] for used in (part, parts.get("run", {})) if used.get("cpu_seconds") is not None]
    return {
        "run_seconds": detail.get("seconds"),
        "gold_seconds": detail.get("layers", {}).get("gold", {}).get("seconds"),
        "memory_peak_bytes": part.get("memory_peak_bytes"),
        "cpu_seconds": round(sum(cpu), 3) if cpu else None,
        "cost": (detail.get("cost") or {}).get("total"),
        "currency": (detail.get("cost") or {}).get("currency"),
    }
