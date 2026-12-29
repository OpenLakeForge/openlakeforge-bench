"""Product-job timings from Dagster and table facts from Trino."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any

from openlakeforge_services.base import ServiceClientError
from openlakeforge_services.dagster import DagsterClient

from olf_bench._record import BenchError

RUN_STATS_QUERY = """
query RunStats($runId: ID!) {
  runOrError(runId: $runId) {
    __typename
    ... on Run { status startTime endTime stepStats { stepKey status startTime endTime } }
    ... on PythonError { message }
  }
}
"""

STEP_FAILURES_QUERY = """
query StepFailures($runId: ID!, $after: String, $limit: Int) {
  logsForRun(runId: $runId, afterCursor: $after, limit: $limit) {
    __typename
    ... on EventConnection {
      cursor
      hasMore
      events {
        ... on ExecutionStepFailureEvent {
          stepKey
          error { message cause { message cause { message cause { message } } } }
        }
      }
    }
    ... on PythonError { message }
  }
}
"""

TERMINATE_MUTATION = """
mutation Terminate($runId: String!) {
  terminateRun(runId: $runId) {
    __typename
    ... on TerminateRunFailure { message }
    ... on PythonError { message }
  }
}
"""

Query = Callable[[str], str]


def layer_of(step_key: str) -> str:
    """The lakehouse layer a product-job step belongs to.

    `libs/product_dagster.py` names the Bronze loader `<source>_bronze_resources`
    and the dbt step `<product>_dbt_gold_assets`; a product job selects only
    Bronze, Silver and Gold assets, so every other step is a Floe domain step.
    """
    if step_key.endswith("_bronze_resources"):
        return "bronze"
    if step_key.endswith("_dbt_gold_assets"):
        return "gold"
    return "silver"


def summarize_run(stats: Mapping[str, Any]) -> dict[str, Any]:
    steps = [
        {
            "step": step["stepKey"],
            "layer": layer_of(step["stepKey"]),
            "status": step.get("status"),
            "start": step.get("startTime"),
            "end": step.get("endTime"),
            "seconds": _span(step.get("startTime"), step.get("endTime")),
        }
        for step in stats.get("stepStats") or []
    ]
    layers: dict[str, dict[str, Any]] = {}
    for layer in ("bronze", "silver", "gold"):
        members = [step for step in steps if step["layer"] == layer and step["start"] is not None]
        if not members:
            continue
        # Steps of one layer can overlap (two sources load at once): report the layer's wall-clock span.
        start = min(step["start"] for step in members)
        ends = [step["end"] for step in members if step["end"] is not None]
        # A layer has ended only once every one of its started steps has.
        end = max(ends) if len(ends) == len(members) else None
        layers[layer] = {"start": start, "end": end, "seconds": _span(start, end), "steps": len(members)}
    return {
        "status": stats.get("status"),
        "start": stats.get("startTime"),
        "end": stats.get("endTime"),
        "seconds": _span(stats.get("startTime"), stats.get("endTime")),
        "layers": layers,
        "steps": steps,
    }


def run_job(
    client: DagsterClient,
    job: str,
    detail: dict[str, Any],
    *,
    timeout_seconds: int,
    tags: Mapping[str, str] | None = None,
    asset_selection: Sequence[Sequence[str]] | None = None,
) -> None:
    """Launch `job`, wait for it, and fill `detail` with its run and step timings, even when it fails.

    `asset_selection` runs only those assets of the job, each an asset key's path.
    """
    run_id = client.launch(job, tags=tags, asset_selection=asset_selection)
    detail.update(job=job, run_id=run_id, **({"tags": dict(tags)} if tags else {}))
    follow_run(client, job, run_id, detail, timeout_seconds=timeout_seconds)


def wait_for_scheduled_run(
    client: DagsterClient, job: str, *, since: float, timeout_seconds: int, sleep: Callable[[float], None]
) -> str:
    """The id of the first run of `job` created after `since`: the one its schedule started."""
    waited = 0.0
    while True:
        runs = [run for run in client.list_runs_created_after(since, limit=50) if run.job_name == job]
        if runs:
            return min(runs, key=lambda run: run.created_at).run_id
        if waited >= timeout_seconds:
            raise BenchError(f"no run of {job} started within {timeout_seconds} s; is its PROD schedule running?")
        sleep(15.0)
        waited += 15.0


def follow_run(client: DagsterClient, job: str, run_id: str, detail: dict[str, Any], *, timeout_seconds: int) -> None:
    """Wait for a run already started and fill `detail` as `run_job` does."""
    detail.setdefault("job", job)
    detail.setdefault("run_id", run_id)
    failure: str | None = None
    try:
        client.poll(job, run_id, timeout_seconds=timeout_seconds)
    except ServiceClientError as exc:
        failure = str(exc)
    result = client.graphql(RUN_STATS_QUERY, {"runId": run_id})["runOrError"]
    if result.get("__typename") == "Run":
        detail.update(summarize_run(result))
    if failure:
        errors = step_errors(client, run_id)
        if errors:
            detail["step_errors"] = errors
            failure += "".join(f"\n  {step}: {message}" for step, message in errors.items())
        raise BenchError(failure)


def step_errors(client: DagsterClient, run_id: str, *, page: int = 1000, pages: int = 100) -> dict[str, str]:
    """Each failed step's error, its cause chain joined, read page by page from the run's event log.

    A step that loads many tables logs thousands of events, so its failure can sit far past a
    single page. Best effort: a lookup error is recorded in place of the errors, never raised
    over the run's own failure.
    """
    errors: dict[str, str] = {}
    cursor: str | None = None
    try:
        for _ in range(pages):
            connection = client.graphql(STEP_FAILURES_QUERY, {"runId": run_id, "after": cursor, "limit": page})[
                "logsForRun"
            ]
            if connection.get("__typename") != "EventConnection":
                return {"(event log)": str(connection.get("message", connection.get("__typename")))}
            for event in connection.get("events") or []:
                if not event.get("stepKey") or "error" not in event:
                    continue
                messages, error = [], event.get("error")
                while error:
                    messages.append(error["message"].strip())
                    error = error.get("cause")
                errors[event["stepKey"]] = " / caused by: ".join(messages)
            if not connection.get("hasMore"):
                break
            cursor = connection.get("cursor")
    except Exception as exc:  # noqa: BLE001 - never hide the run's own failure behind the lookup's
        errors["(event log)"] = str(exc) or type(exc).__name__
    return errors


def run_stats(client: DagsterClient, run_id: str) -> dict[str, Any]:
    """The run's status and step timings as `summarize_run` reports them."""
    result = client.graphql(RUN_STATS_QUERY, {"runId": run_id})["runOrError"]
    if result.get("__typename") != "Run":
        raise BenchError(f"Dagster has no run {run_id}: {result.get('message', result.get('__typename'))}")
    return summarize_run(result)


def terminate(client: DagsterClient, run_id: str) -> None:
    """Ask Dagster to stop the run; with the Kubernetes run launcher this deletes the run's pod."""
    result = client.graphql(TERMINATE_MUTATION, {"runId": run_id})["terminateRun"]
    if result.get("__typename") != "TerminateRunSuccess":
        raise BenchError(f"could not terminate run {run_id}: {result.get('message', result.get('__typename'))}")


def distinct_rows(query: Query, catalog: str, schema: str, table: str, columns: Sequence[str]) -> int:
    """How many distinct values of `columns` the table holds; equal to its rows when they are a key."""
    rendered = ", ".join('"' + column.replace('"', '""') + '"' for column in columns)
    (count,) = _single(query(f'SELECT count(*) FROM (SELECT DISTINCT {rendered} FROM {catalog}.{schema}."{table}")'), 1)
    return int(count)


def column_expression(name: str, data_type: str) -> str:
    """A deterministic text rendering of one column for the row checksum.

    Floating-point aggregates may differ in their last bits between runs, so
    `double` and `real` are rounded; everything else is compared exactly.
    """
    column = '"' + name.replace('"', '""') + '"'
    if data_type in {"double", "real"}:
        return f"format('%.6f', {column})"
    return f"cast({column} as varchar)"


def table_facts(query: Query, catalog: str, schema: str, table: str) -> dict[str, Any]:
    """Rows, an order-independent content checksum, and the Iceberg files and snapshots behind the table."""
    columns = _rows(
        query(
            f"SELECT column_name, data_type FROM {catalog}.information_schema.columns "
            f"WHERE table_schema = '{schema}' AND table_name = '{table}' ORDER BY ordinal_position"
        ),
        maxsplit=1,
    )
    if not columns:
        raise BenchError(f"{catalog}.{schema}.{table}: Trino lists no columns")
    rendered = ", ".join(column_expression(name, data_type) for name, data_type in columns)
    fqn = f'{catalog}.{schema}."{table}"'
    rows, checksum = _single(
        query(f"SELECT count(*), to_hex(checksum(array_join(ARRAY[{rendered}], '|', '<null>'))) FROM {fqn}"), 2
    )
    files, file_bytes = _single(
        query(f'SELECT count(*), coalesce(sum(file_size_in_bytes), 0) FROM {catalog}.{schema}."{table}$files"'), 2
    )
    (snapshots,) = _single(query(f'SELECT count(*) FROM {catalog}.{schema}."{table}$snapshots"'), 1)
    return {
        "rows": int(rows),
        "checksum": checksum or None,
        "data_files": int(files),
        "data_file_bytes": int(file_bytes),
        "snapshots": int(snapshots),
    }


def _rows(output: str, *, maxsplit: int = -1) -> list[list[str]]:
    return [line.strip().split(",", maxsplit) for line in output.splitlines() if line.strip()]


def _single(output: str, width: int) -> list[str]:
    rows = _rows(output, maxsplit=width - 1)
    if not rows or len(rows[-1]) != width:
        raise BenchError(f"expected one row of {width} value(s) from Trino, got {output!r}")
    return rows[-1]


def _span(start: float | None, end: float | None) -> float | None:
    return round(end - start, 3) if start is not None and end is not None else None
