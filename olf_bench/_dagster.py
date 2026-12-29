"""A Dagster GraphQL client for the stage's webserver: the one `olf infra product run` uses."""

from __future__ import annotations

import socket
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from olf.infra import dagster_jobs

PORT_WAIT_SECONDS = 60.0


@contextmanager
def dagster_client(cfg: Any) -> Iterator[Any]:
    """`olf`'s client, once the local port is free: the port-forward of the step before may take a moment to go."""
    deadline = time.monotonic() + PORT_WAIT_SECONDS
    while _in_use(cfg.dagster_local_port) and time.monotonic() < deadline:
        time.sleep(0.5)
    with dagster_jobs.dagster_client(cfg) as client:
        yield client


def _in_use(port: int | None) -> bool:
    if port is None:
        return False
    with socket.socket() as probe:
        probe.settimeout(1)
        return probe.connect_ex(("127.0.0.1", port)) == 0
