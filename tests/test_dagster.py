"""The bench's Dagster route survives its port-forward dying during an hours-long run."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from types import SimpleNamespace
from typing import Any

import pytest
from olf.infra import access, dagster_jobs

import olf_bench._dagster as bench_dagster


def test_the_dagster_route_is_revivable(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    @contextmanager
    def route(ref: str, **kwargs: Any) -> Iterator[access.Route]:
        seen.update(kwargs)
        yield access.Route("http://127.0.0.1:1")

    monkeypatch.setattr(dagster_jobs.access, "service_route", route)
    monkeypatch.setattr(dagster_jobs.k8s, "http_wait", lambda *a, **k: True)
    monkeypatch.setattr(dagster_jobs, "cfg_environ", lambda cfg: {})
    monkeypatch.setattr(dagster_jobs, "expected_repository_location_names", lambda cfg: [])
    cfg = SimpleNamespace(
        dagster_local_port=13000,
        env="scaleway",
        namespace="olf-dev",
        platform_namespace="olf-system",
        kube_context=None,
    )

    with bench_dagster.dagster_client(cfg):  # type: ignore[arg-type]  # only the fields the route reads
        pass

    assert seen["revivable"] is True


def test_the_client_waits_for_the_port_of_the_step_before(monkeypatch: pytest.MonkeyPatch) -> None:
    states = iter([True, True, False])
    monkeypatch.setattr(bench_dagster, "_in_use", lambda _port: next(states))
    monkeypatch.setattr(bench_dagster.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(bench_dagster.dagster_jobs, "dagster_client", lambda _cfg: nullcontext("client"))

    with bench_dagster.dagster_client(SimpleNamespace(dagster_local_port=13000)) as client:
        assert client == "client"
    assert next(states, None) is None
