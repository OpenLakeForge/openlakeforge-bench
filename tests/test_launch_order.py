"""Scenarios A and B launch product jobs producer first: a consumer's dbt step refuses to start before."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from openlakeforge_core.product_dependencies import ProductDependencies, ProductDependency

from olf_bench import BenchRecord, Target, _scenarios


def _cfg() -> SimpleNamespace:
    """An inventory that lists the consumer first, as `order_revenue` precedes `sales_core` alphabetically."""
    products = [
        SimpleNamespace(id="order_revenue", job_name="order_revenue_pipeline", gold_namespace="order_revenue"),
        SimpleNamespace(id="sales_core", job_name="sales_core_pipeline", gold_namespace="sales_core"),
    ]
    dependencies = ProductDependencies(
        dependencies=(ProductDependency(consumer="order_revenue", producer="sales_core", models=("m",)),),
        violations=(),
    )
    inventory = SimpleNamespace(
        products=products, default_product=products[0], product_dependencies=dependencies, domains=[]
    )
    return SimpleNamespace(inventory=inventory)


class _Context:
    def __init__(self, *_args: object, **_kwargs: object) -> None:
        pass

    def __enter__(self) -> _Context:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def window(self, *_args: object) -> dict[str, Any]:
        return {}

    def record(self, _detail: dict[str, Any]) -> None:
        return None

    errors = 0


@pytest.fixture
def launched(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    jobs: list[str] = []

    @contextmanager
    def client(_cfg: object) -> Iterator[None]:
        yield None

    def run_job(_client: object, job: str, _detail: dict[str, Any], **_kwargs: object) -> None:
        jobs.append(job)

    monkeypatch.setattr(_scenarios, "dagster_client", client)
    monkeypatch.setattr(_scenarios._pipeline, "run_job", run_job)
    monkeypatch.setattr(_scenarios, "postgres_snapshot", lambda _cfg: None)
    monkeypatch.setattr(_scenarios, "record_postgres", lambda *_args: None)
    monkeypatch.setattr(_scenarios, "record_silver_breakdown", lambda *_args: None)
    monkeypatch.setattr(_scenarios, "_gold_facts", lambda *_args: {"s.t": {"rows": 1}})
    monkeypatch.setattr(_scenarios, "_silver_facts", lambda *_args: {})
    monkeypatch.setattr(_scenarios, "_footprint", lambda *_args: {})
    monkeypatch.setattr(_scenarios, "_first_query", lambda _cfg: 1)
    monkeypatch.setattr(_scenarios, "olf_command", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(_scenarios._dataset, "copy_project", lambda _root, destination: destination)
    monkeypatch.setattr(_scenarios._dataset, "generate", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(_scenarios._resources, "kind_nodes", lambda _name: ["node"])
    monkeypatch.setattr(_scenarios._resources, "Sampler", _Context)
    monkeypatch.setattr(_scenarios.PodPeaks, "for_stage", classmethod(lambda _cls, *_a, **_k: _Context()))
    return jobs


def _session(_project: Path) -> _Context:
    class Session(_Context):
        def __enter__(self) -> Any:  # noqa: ANN401
            return _cfg()

    return Session()


def _target(tmp_path: Path) -> Target:
    return Target(project_root=tmp_path, cluster_name="c", kubeconfig_path=tmp_path / "k", output_dir=tmp_path / "out")


def test_launch_order_puts_the_producer_before_its_consumer() -> None:
    assert [product.id for product in _scenarios.launch_order(_cfg())] == ["sales_core", "order_revenue"]


def test_the_first_pipeline_runs_the_product_that_depends_on_nothing(launched: list[str], tmp_path: Path) -> None:
    record = BenchRecord("footprint", environment={})

    _scenarios.footprint(
        record,
        _target(tmp_path),
        session=_session,
        clean=False,
        install=False,
        settle_seconds=0,
        idle_seconds=0,
        sample_interval=1,
    )

    assert launched == ["sales_core_pipeline"]
    assert next(m for m in record.measurements if m.name == "first_pipeline").detail["product"] == "sales_core"


def test_every_run_of_a_cycle_launches_producers_first(launched: list[str], tmp_path: Path) -> None:
    record = BenchRecord("etl", environment={})

    _scenarios._cycle(
        record,
        _target(tmp_path),
        session=_session,
        sampler=_Context(),  # type: ignore[arg-type]
        scale=1,
        runs=("initial", "repeat"),
        interval=1,
    )

    assert launched == ["sales_core_pipeline", "order_revenue_pipeline"] * 2
