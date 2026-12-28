"""A Dagster GraphQL client for the stage's webserver: the one `olf infra product run` uses."""

from __future__ import annotations

from olf.infra.dagster_jobs import dagster_client

__all__ = ["dagster_client"]
