"""Scenarios I and J together, on kind and on a cloud stage: Gold on each compute engine, then queries on both engines.

On kind (`engines`) one Parquet file ships in the project image, as in scenario E: a free rehearsal of the whole
comparison, and a small reference point. On a cloud (`cloud_engines`) the corpus grows by `steps`, as in scenario G,
on a stage the operator deployed. Silver appends only the files a step adds, so each size is loaded once.
"""

from __future__ import annotations

import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from olf.common.tooling.resolver import build_resolver

from olf_bench import _cost, _resources
from olf_bench._cloud_cost import CORPUS_SUM_TOLERANCE, _describe, _inventory_reader
from olf_bench._cloud_ladder import _priced
from olf_bench._engines import DEPLOYED_FIRST, compare_gold, deploy_artifacts, load, set_engine
from olf_bench._parquet_project import ENTITY, dropped_expected, generate
from olf_bench._parquet_scenario import SUM_TOLERANCE
from olf_bench._query_engines import DuckDbPod, compare_queries
from olf_bench._record import BenchError, BenchRecord
from olf_bench._scenarios import DEPLOY_PHASES, Session, Target, olf_command

LOCAL_QUERY_IMAGE = "ghcr.io/openlakeforge/openlakeforge/duckdb-query:local"


def engines(
    record: BenchRecord,
    target: Target,
    *,
    session: Session,
    data: Path,
    manifest: Mapping[str, Any],
    label: str,
    compute_engines: Sequence[str],
    repeats: int,
    pods: Sequence[DuckDbPod],
    users: Sequence[int],
    rounds: int,
    query_timeout: float,
    sample_interval: float,
) -> None:
    project = target.output_dir / f"project-{label}"
    with record.timed("generate_project", file_bytes=manifest["file_bytes"], rows=manifest["aggregates"]["rows"]):
        expected = generate(project, data=data, manifest=dict(manifest), daily=True)
        set_engine(project, DEPLOYED_FIRST)
    for phase in DEPLOY_PHASES:
        with record.timed(f"deploy_{phase}"):
            olf_command(target, ["deploy", "--phase", phase], project_root=project, log_name=phase)
    with session(project) as cfg:
        load(record, target, cfg, expected, label=label, tolerance=SUM_TOLERANCE)
    compare_gold(
        record,
        target,
        session=session,
        project=project,
        provider="local",
        engines=compute_engines,
        repeats=repeats,
        expected=expected,
        tolerance=SUM_TOLERANCE,
        label=label,
        sample_interval=sample_interval,
    )
    if not pods:
        return
    with record.timed("query_image"):
        _build_query_image(target)
    with session(project) as cfg:
        compare_queries(
            record,
            cfg,
            label=label,
            image=LOCAL_QUERY_IMAGE,
            pods=pods,
            entities=[ENTITY],
            users=users,
            rounds=rounds,
            timeout=query_timeout,
            interval=sample_interval,
        )


def cloud_engines(
    record: BenchRecord,
    target: Target,
    *,
    session: Session,
    provider: str,
    steps: Mapping[int, int],
    entities: Sequence[str],
    stage: Callable[[int], Mapping[str, Any]],
    catalog: _cost.PriceCatalog,
    compute_engines: Sequence[str],
    query_image: str,
    pods: Sequence[DuckDbPod],
    users: Sequence[int],
    rounds: int,
    query_timeout: float,
    idle_seconds: int,
    sample_interval: float,
) -> None:
    """`steps` maps each corpus size, in files, to the number of Gold builds on each engine at that size."""
    project = target.project_root
    record.fact("price_catalog", catalog.describe())
    with session(project) as cfg:
        reader = _inventory_reader(cfg)
        with _resources.Sampler([], interval=max(sample_interval, 15.0), read=reader) as sampler:
            first = reader()
            record.fact("inventory_at_start", _describe(first))
            gaps = _cost.hourly_rate(first, catalog)["unpriced"]
            if gaps:
                raise BenchError(f"no catalog price for {', '.join(gaps)}; add it to the price catalog first")
            idle_start = time.time()
            with record.timed("idle", seconds_requested=idle_seconds):
                time.sleep(idle_seconds)
            record.fact("hourly_idle", _cost.window_cost(_priced(sampler), catalog, idle_start, time.time()))
            for copies, repeats in steps.items():
                label = f"files_{copies}"
                with record.timed(f"{label}_stage", files=copies) as detail:
                    corpus = stage(copies)
                    detail["corpus_bytes"] = corpus["corpus_bytes"]
                if sorted(corpus["entities"]) != sorted(entities):
                    raise BenchError(f"the corpus has entities {sorted(corpus['entities'])}, the project {entities}")
                expected = dropped_expected(dict(corpus))
                # The load always builds Gold on Trino: an engine that fails at the last size cannot stop this one.
                with record.timed(f"{label}_deploy_{DEPLOYED_FIRST}"):
                    set_engine(project, DEPLOYED_FIRST)
                    deploy_artifacts(target, project, provider=provider, log_name=f"{label}-load")
                with session(project) as current:
                    load(record, target, current, expected, label=label, tolerance=CORPUS_SUM_TOLERANCE)
                compare_gold(
                    record,
                    target,
                    session=session,
                    project=project,
                    provider=provider,
                    engines=compute_engines,
                    repeats=repeats,
                    expected=expected,
                    tolerance=CORPUS_SUM_TOLERANCE,
                    label=label,
                    sample_interval=sample_interval,
                    price=lambda start, end: _cost.window_cost(_priced(sampler), catalog, start, end),
                )
                if pods:
                    with session(project) as current:
                        compare_queries(
                            record,
                            current,
                            label=label,
                            image=query_image,
                            pods=pods,
                            entities=entities,
                            users=users,
                            rounds=rounds,
                            timeout=query_timeout,
                            interval=sample_interval,
                        )


def _build_query_image(target: Target) -> None:
    """OpenLakeForge's own query image, built from the measured checkout and loaded into the kind nodes."""
    log_path = target.output_dir / "logs" / "query-image.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    kind = str(build_resolver().resolve("kind"))
    with log_path.open("w", encoding="utf-8") as handle:
        for argv in (
            [sys.executable, "-m", "olf.cli", "images", "build", "duckdb-query"],
            [kind, "load", "docker-image", LOCAL_QUERY_IMAGE, "--name", target.cluster_name],
        ):
            done = subprocess.run(argv, stdout=handle, stderr=subprocess.STDOUT, check=False)
            if done.returncode:
                raise BenchError(f"{' '.join(argv[-3:])} exited {done.returncode}; see {log_path}")
