"""A Markdown digest of `result.json` files, for a CI job summary or an issue comment."""

from __future__ import annotations

import json
import statistics
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from olf_bench._silver_breakdown import SEGMENTS

LAYERS = ("bronze", "silver", "gold")
SEGMENT_COLUMNS = SEGMENTS
_GIB = 1024**3
_SIZING = (("jobs_size", "job size"), ("compute_engine", "compute engine"))


def summarize(paths: Iterable[Path]) -> str:
    return "\n".join(_one(path, json.loads(path.read_text(encoding="utf-8"))) for path in paths)


def _one(path: Path, document: Mapping[str, Any]) -> str:
    host = document.get("environment", {}).get("host", {})
    params = document.get("environment", {}).get("parameters", {})
    lines = [
        f"### {document.get('scenario', path.parent.name)}: {document.get('status', 'unknown')}",
        "",
        f"`{path}` · commit `{str(document.get('environment', {}).get('git_commit') or '?')[:7]}`"
        f" · {host.get('cpus', '?')} CPUs · {_gib(host.get('memory_bytes'))} · cgroup {host.get('cgroup', '?')}"
        f" · preset {params.get('preset', '?')}"
        + "".join(f" · {label} {params[key]}" for key, label in _SIZING if params.get(key)),
        "",
        "| Step | Status | Wall | Run | Bronze | Silver | Gold | Peak memory | Note |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for item in document.get("measurements", []):
        detail = item.get("detail", {})
        layers = detail.get("layers", {})
        lines.append(
            "| "
            + " | ".join(
                [
                    item.get("name", ""),
                    item.get("status", ""),
                    _seconds(item.get("seconds")),
                    _seconds(detail.get("seconds")) if layers else "",
                    *(_seconds(layers.get(layer, {}).get("seconds")) if layers else "" for layer in LAYERS),
                    _gib(_peak_memory(detail)),
                    _note(item, detail),
                ]
            )
            + " |"
        )
    return (
        "\n".join(
            lines
            + _breakdown(document)
            + _pod_peaks(document)
            + _postgres(document)
            + _cost(document)
            + _ladder(document)
            + _day(document)
            + _engines(document)
        )
        + "\n"
    )


def _ladder(document: Mapping[str, Any]) -> list[str]:
    """Scenario G: each size that loaded, its throughput and cost, then where the ladder stopped and why."""
    ladder = next((item["detail"] for item in document.get("measurements", []) if item.get("name") == "ladder"), None)
    if not isinstance(ladder, Mapping):
        return []
    lines = [
        "",
        "| Files | TB | ETL | TB per hour | ETL cost | Per TB |",
        "| ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for step in ladder.get("steps", []):
        cost = step.get("cost") or {}
        currency = cost.get("currency", "")
        lines.append(
            f"| {step['files']} | {step['corpus_bytes'] / 1e12:.2f} | {_seconds(step.get('etl_seconds'))}"
            f" | {_plain(step.get('tb_per_hour'))}"
            f" | {_money(cost.get('total'), currency)} | {_money(cost.get('per_tb'), currency)} |"
        )
    ceiling = ladder.get("ceiling", {})
    kind = ceiling.get("kind")
    if kind == "failed":
        lines += ["", f"Ceiling, measured: {ceiling['files']} files failed: {_cell(str(ceiling.get('error', '')))}"]
    elif kind == "predicted":
        lines += [
            "",
            f"Ceiling, predicted: {ceiling['files']} files would take about"
            f" {_seconds(ceiling.get('predicted_etl_seconds'))}, past {ladder.get('max_step_hours')} h; not run.",
        ]
    elif kind == "interrupted":
        lines += [
            "",
            f"Not finished: staging {ceiling['files']} files stopped the ladder:"
            f" {_cell(str(ceiling.get('error', '')))}",
        ]
    else:
        lines += ["", "No ceiling: every step loaded."]
    return lines


def _engines(document: Mapping[str, Any]) -> list[str]:
    """Scenarios I and J: one row per compute engine and size, then one per query engine and load."""
    facts = {str(item.get("name")): item.get("detail") or {} for item in document.get("measurements", [])}
    gold = [row for name, fact in facts.items() if name.endswith("_engines") for row in fact.get("rows", [])]
    asked = [row for name, fact in facts.items() if name.endswith("_queries") for row in fact.get("rows", [])]
    lines: list[str] = []
    if gold:
        lines += [
            "",
            "| Size | Compute engine | Builds | Gold (median) | Fastest | Slowest | Peak memory | CPU"
            " | Build cost | Error |",
            "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
        ]
    for row in gold:
        runs = row.get("runs", [])
        times = [run["gold_seconds"] for run in runs if run.get("gold_seconds") is not None]
        costs = [run["cost"] for run in runs if run.get("cost") is not None]
        lines.append(
            f"| {row['label']} | {row['engine']} | {len(runs)} | {_seconds(_median(times))}"
            f" | {_seconds(min(times, default=None))} | {_seconds(max(times, default=None))}"
            f" | {_gib(max((run.get('memory_peak_bytes') or 0 for run in runs), default=0) or None)}"
            f" | {_seconds(_median(run.get('cpu_seconds') for run in runs))}"
            f" | {_money(statistics.median(costs), runs[0].get('currency') or '') if costs else ''}"
            f" | {_cell(str(row.get('error') or ''))} |"
        )
    if asked:
        lines += [
            "",
            "| Size | Query engine | Queries | Users | Pod start | First p50 | Repeat p50 | Repeat p95 | Failed"
            " | Peak memory | CPU | Different answers or error |",
            "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
        ]
    for row in asked:
        first, repeat = row.get("first") or {}, row.get("repeat") or {}
        note = row.get("error") or ", ".join(row.get("different_answers") or [])
        lines.append(
            f"| {row['label']} | {row['engine']} | {row.get('queries', '')} | {row.get('users', '')}"
            f" | {_seconds(row.get('start_seconds'))} | {_milliseconds(first.get('p50'))}"
            f" | {_milliseconds(repeat.get('p50'))}"
            f" | {_milliseconds(repeat.get('p95'))} | {row.get('failures', '')} | {_gib(row.get('memory_peak_bytes'))}"
            f" | {_seconds(row.get('cpu_seconds'))} | {_cell(str(note))} |"
        )
    return lines


def _milliseconds(seconds: float | None) -> str:
    return "" if seconds is None else f"{seconds * 1000:,.0f} ms"


def _median(values: Iterable[float | None]) -> float | None:
    present = [value for value in values if value is not None]
    return statistics.median(present) if present else None


def _day(document: Mapping[str, Any]) -> list[str]:
    """Scenario H: the day's cost, the BI latencies, and the month it extrapolates to."""
    facts = {item.get("name"): item.get("detail") for item in document.get("measurements", [])}
    month, day, bi = facts.get("month"), facts.get("day_cost") or {}, facts.get("bi") or {}
    if not isinstance(month, Mapping):
        return []
    currency = month.get("currency", day.get("currency", ""))
    every = bi.get("all") or {}
    store = month.get("storage_bytes") or {}
    return [
        "",
        "| Day | Day length | CPU used | BI queries | BI failed | BI p50 | BI p95 | Month compute | Month storage"
        " | Month |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        f"| {_money(day.get('total'), currency)} | {_seconds(day.get('seconds'))}"
        f" | {_percent(day.get('cpu_utilisation_mean'))} | {bi.get('queries', '')} | {bi.get('failures', '')}"
        f" | {_seconds(every.get('p50'))} | {_seconds(every.get('p95'))}"
        f" | {_money(month.get('compute'), currency)} | {_money(month.get('object_storage'), currency)}"
        f" | {_money(month.get('total'), currency)} |",
        "",
        f"Month: the day's compute for {(month.get('assumptions') or {}).get('hours_per_month')} h, and object"
        f" storage averaging {(store.get('month_mean') or 0) / 1e12:.2f} TB as PROD grows"
        f" {(store.get('daily_growth') or 0) / 1e9:.0f} GB a day.",
    ]


def _money(value: float | None, currency: str) -> str:
    return "" if value is None else f"{value:,.2f} {currency}"


def _cost(document: Mapping[str, Any]) -> list[str]:
    """Scenario F's priced window: hourly rate idle, the window, and the ETL in total, above idle and per TB."""
    cost = next((item["detail"] for item in document.get("measurements", []) if item.get("name") == "cost"), None)
    if not isinstance(cost, Mapping) or "window" not in cost:
        return []
    currency = cost.get("currency", "")
    etl = cost.get("etl") or {}
    window = cost["window"]

    def money(value: float | None) -> str:
        return "" if value is None else f"{value:,.2f} {currency}"

    return [
        "",
        f"Cost at list prices read on {cost.get('prices_read_on')}, VAT excluded, prorated to the second."
        " Reconcile with the provider's invoice before quoting it.",
        "",
        "| Hourly, idle | Window | Window length | ETL | ETL above idle | ETL per TB | ETL length | Peak nodes"
        " | CPU used, window | Unpriced |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- |",
        "| "
        + " | ".join(
            [
                money(cost.get("hourly_idle", {}).get("mean_per_hour")),
                money(window.get("total")),
                _seconds(window.get("seconds")),
                money(etl.get("total")),
                money(etl.get("above_idle")),
                money(etl.get("per_tb")),
                _seconds(etl.get("seconds")),
                ", ".join(f"{count}× {kind}" for kind, count in (window.get("peak_nodes") or {}).items()),
                _percent(window.get("cpu_utilisation_mean")),
                ", ".join(cost.get("unpriced") or []),
            ]
        )
        + " |",
    ]


def _breakdown(document: Mapping[str, Any]) -> list[str]:
    """Where a Silver step's time goes around its Floe Job, for each run that recorded it."""
    rows = []
    for item in document.get("measurements", []):
        breakdown = item.get("detail", {}).get("silver_breakdown")
        if not isinstance(breakdown, Mapping) or not any(job["segments"] for job in breakdown.get("jobs", [])):
            continue
        segments = breakdown["segments"]
        cells = [
            f"{_whole(segments[name]['median'])} ({_whole(segments[name]['max'])})" if segments[name]["count"] else ""
            for name in SEGMENT_COLUMNS
        ]
        rows.append(f"| {item.get('name', '')} | {len(breakdown['jobs'])} | " + " | ".join(cells) + " |")
    if not rows:
        return []
    return [
        "",
        "Silver step breakdown, median (max) over the run's Floe Jobs. Kubernetes timestamps have 1 s resolution,"
        " so each figure is good to about +/-1 s.",
        "",
        "| Run | Jobs | Step start to Job created | Job created to pod scheduled | Scheduled to container started"
        " | Container run | Container finished to Job complete | Job complete to step end |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        *rows,
    ]


def _pod_peaks(document: Mapping[str, Any]) -> list[str]:
    """Peak memory and CPU of one pod per part (run, floe, dbt) of each product job, against its memory limit."""
    rows = []
    failures = []
    errors = []
    for item in document.get("measurements", []):
        samples = item.get("detail", {}).get("pod_peaks_samples") or {}
        if item.get("detail", {}).get("pod_peaks_error"):
            errors.append(f"{item.get('name', '')}: {_cell(str(item['detail']['pod_peaks_error']))}")
        if samples.get("failed"):
            failures.append(f"{item.get('name', '')}: {samples['failed']} of {samples['taken']} samples failed")
        peaks = item.get("detail", {}).get("pod_peaks")
        for part, pod in (peaks if isinstance(peaks, Mapping) else {}).items():
            rows.append(
                f"| {item.get('name', '')} | {part} | {_gib(pod.get('memory_peak_bytes'))}"
                f" | {_gib(pod.get('memory_limit_bytes'))} | {_plain(pod.get('cpu_peak_cores'))}"
                f" | {'yes' if pod.get('oom_killed') else 'no'} |"
            )
    notes = [
        *([f"Pod peaks could not be read: {'; '.join(errors)}."] if errors else []),
        *([f"Peaks may be too low. {'; '.join(failures)}."] if failures else []),
    ]
    if not rows:
        return ["", *notes] if notes else []
    return [
        "",
        "Pod peaks: the highest working set and CPU of one pod of each part. An empty figure was not sampled.",
        "",
        "| Job | Part | Peak memory | Memory limit | Peak CPU (cores) | OOMKilled |",
        "| --- | --- | ---: | ---: | ---: | --- |",
        *rows,
        *(["", *notes] if notes else []),
    ]


def _postgres(document: Mapping[str, Any]) -> list[str]:
    """What the metadata PostgreSQL did during each run: fsync latency against CPU starvation."""
    rows = []
    for item in document.get("measurements", []):
        stats = item.get("detail", {}).get("postgres")
        if not isinstance(stats, Mapping):
            continue
        derived = stats.get("derived") or {}
        cells = [
            _plain(derived.get("commits_per_second")),
            _plain(derived.get("wal_syncs_per_second")),
            _plain(derived.get("mean_wal_sync_ms")),
            _plain(derived.get("cpu_cores_used")),
            _percent(derived.get("cpu_pressure_share")),
            _percent(derived.get("io_pressure_share")),
            _percent(derived.get("throttled_share")),
            str(stats.get("synchronous_commit") or ""),
            _cell(str(stats.get("error") or "")),
        ]
        rows.append(f"| {item.get('name', '')} | " + " | ".join(cells) + " |")
    if not rows:
        return []
    return [
        "",
        "Metadata PostgreSQL during the run (the Dagster database and the pod's cgroup). Mean WAL fsync needs"
        " `track_wal_io_timing`. Pressure is the share of the run in which a task waited for CPU or I/O; the pod has no"
        " CPU limit, so throttling stays 0.",
        "",
        "| Run | Commits/s | WAL fsyncs/s | Mean fsync (ms) | CPU cores | CPU pressure | I/O pressure | Throttled"
        " | synchronous_commit | Error |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |",
        *rows,
    ]


def _plain(value: float | None) -> str:
    return "" if value is None else f"{value:g}"


def _percent(value: float | None) -> str:
    return "" if value is None else f"{value * 100:.1f}%"


def _whole(value: float | None) -> str:
    return "" if value is None else f"{value:.0f} s"


def _peak_memory(detail: Mapping[str, Any]) -> int | None:
    usages = [detail.get("cluster_usage", {})]
    usages += [layer.get("cluster_usage", {}) for layer in detail.get("layers", {}).values()]
    peaks = [usage["memory_bytes_max"] for usage in usages if usage.get("memory_bytes_max")]
    return max(peaks) if peaks else None


def _note(item: Mapping[str, Any], detail: Mapping[str, Any]) -> str:
    errors = detail.get("step_errors")
    if isinstance(errors, Mapping) and errors:
        step, message = next(iter(errors.items()))
        return _cell(f"{step}: {message}")
    if item.get("error"):
        return _cell(str(item["error"]).strip().splitlines()[0])
    floe = detail.get("floe_jobs")
    if isinstance(floe, Mapping) and floe.get("count"):
        start = floe["start_seconds"]
        return (
            f"{floe['succeeded']}/{floe['count']} Floe Jobs, pod start {_seconds(start['median'])} median"
            f" / {_seconds(start['max'])} max"
        )
    if "silver_tables" in detail:
        reads = detail["read_seconds"]
        return (
            f"{detail['silver_tables']} tables, {detail['silver_rows']:,} rows, {detail['data_files']} files,"
            f" read {_seconds(reads['median'])} median / {_seconds(reads['max'])} max"
        )
    if "rows" in detail and "bytes" in detail:
        return f"{detail['rows']:,} rows, {detail['bytes'] / 1e6:.1f} MB"
    silver = detail.get("silver")
    if isinstance(silver, Mapping) and silver:
        rows = sum(table.get("rows", 0) for table in silver.values())
        return f"Silver {rows:,} rows"
    return ""


def _cell(text: str, limit: int = 140) -> str:
    # A line break would end the table row; a multi-line error reads as one line.
    text = " ".join(text.split()).replace("|", "\\|")
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _seconds(value: float | None) -> str:
    return "" if value is None else f"{value:.1f} s"


def _gib(value: int | None) -> str:
    return "" if not value else f"{value / _GIB:.2f} GiB"
