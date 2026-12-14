"""The bench's Dagster route survives its port-forward dying during an hours-long run."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any

import pytest
from olf.infra import access

import olf_bench._dagster as bench_dagster


def test_the_dagster_route_is_revivable(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    @contextmanager
    def route(ref: str, **kwargs: Any) -> Iterator[access.Route]:
        seen.update(kwargs)
        yield access.Route("http://127.0.0.1:1")

    monkeypatch.setattr(bench_dagster.access, "service_route", route)
    monkeypatch.setattr(bench_dagster.k8s, "http_wait", lambda *a, **k: True)
    monkeypatch.setattr(bench_dagster, "cfg_environ", lambda cfg: {})
    monkeypatch.setattr(bench_dagster, "expected_repository_location_names", lambda cfg: [])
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
