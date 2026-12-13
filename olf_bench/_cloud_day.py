"""Scenario H: one production day of a cloud deployment with a DEV and a PROD stage, then what a month costs.

The operator deploys both stages and the `--daily` project (`cloud-cost-project --daily`), whose PROD schedule
loads each day's delivery. With `setup`, the harness first loads the history into PROD and the sample into DEV.
Then it holds a window of one day (24 h) that starts one hour before the PROD schedule fires:

| Hour | PROD | DEV |
| --- | --- | --- |
| 0.5 | the day's delivery lands in the Bronze bucket | |
| 1 | the schedule loads it: Silver appends the new files, Gold rebuilds | |
| 7 to 17 | BI: the dashboard queries, every `bi_interval_seconds` | |
| 8 to 16 | | `dev_iterations` full refreshes of the sample, as a developer iterates |
| 16.5 | the revision is promoted to PROD, when one is given | |

Throughout, `_cost` samples what the provider bills for. The result holds every event with its time and status, the
BI latencies, the window's cost, CPU use, and `month`: the window's compute held for a month, plus object storage as
the history grows by one delivery a day, and the DEV Silver copies snapshot expiry keeps. A shorter window
(`window_seconds`) scales the hours, and then the harness launches the night's run itself (`launch_prod`): a
schedule cannot be compressed.
"""

from __future__ import annotations

import datetime as dt
import re
import statistics
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import asdict, dataclass
from typing import Any

from olf.infra.e2e._shell import E2EConfig
from olf.infra.e2e._trino import stage_catalog_name, trino_query

from olf_bench import _cost, _pipeline, _resources
from olf_bench._cloud_cost import CORPUS_SUM_TOLERANCE, _describe, _inventory_reader
from olf_bench._cloud_ladder import _priced
from olf_bench._dagster import dagster_client
from olf_bench._many_tables_scenario import _record_run
from olf_bench._parquet_project import GOLD_SCHEMA, dropped_expected
from olf_bench._parquet_scenario import _check_tables
from olf_bench._record import BenchError, BenchRecord
from olf_bench._scenarios import Session, Target

Stage = Callable[[int], Mapping[str, Any]]
DAY = 86400
# A full refresh rebuilds Silver from every Bronze file: what a developer does after changing a contract.
FULL_REFRESH_TAGS = {"openlakeforge/full_refresh": "bronze", "floe/full_refresh": "true"}
# OpenLakeForge expires a Silver or Gold snapshot only past 7 days and outside the newest 10 (floe-validation.md).
SNAPSHOT_RETENTION_DAYS = 7
SNAPSHOT_RETAIN_LAST = 10
WORKING_DAYS_PER_WEEK = 5
_CRON = re.compile(r"^(\d{1,2}) (\d{1,2}) \* \* \*$")

# Ten dashboard queries over the Gold marts, as a BI tool sends them.
BI_QUERIES = {
    "totals": "SELECT trips, total_amount_sum FROM {gold}.mart_trip_totals",
    "by_payment": "SELECT payment_type, trips, total_amount_sum FROM {gold}.mart_trips_by_payment ORDER BY trips DESC",
    "last_30_days": "SELECT pickup_date, trips, total_amount_sum FROM {gold}.mart_trips_by_day "
    "WHERE pickup_date > (SELECT max(pickup_date) FROM {gold}.mart_trips_by_day) - INTERVAL '30' DAY "
    "ORDER BY pickup_date",
    "by_month": "SELECT date_trunc('month', pickup_date) AS month, sum(trips), sum(total_amount_sum) "
    "FROM {gold}.mart_trips_by_day GROUP BY 1 ORDER BY 1",
    "day_of_week": "SELECT day_of_week(pickup_date) AS weekday, avg(trips) FROM {gold}.mart_trips_by_day GROUP BY 1",
    "top_zones": "SELECT pickup_location_id, trips FROM {gold}.mart_trips_by_zone ORDER BY trips DESC LIMIT 20",
    "tip_rate": "SELECT pickup_location_id, tip_rate FROM {gold}.mart_trips_by_zone WHERE trips > 1000 "
    "ORDER BY tip_rate DESC LIMIT 20",
    "payment_mix": "SELECT date_trunc('month', pickup_date) AS month, payment_type, sum(trips) "
    "FROM {gold}.fct_trips_by_day_zone GROUP BY 1, 2 ORDER BY 1, 2",
    "one_zone": "SELECT pickup_date, sum(trips) FROM {gold}.fct_trips_by_day_zone WHERE pickup_location_id = 132 "
    "GROUP BY 1 ORDER BY 1",
    "revenue_per_trip": "SELECT date_trunc('month', pickup_date) AS month, "
    "sum(total_amount_sum) / sum(trips) FROM {gold}.fct_trips_by_day_zone GROUP BY 1 ORDER BY 1",
}


@dataclass(frozen=True)
class DayPlan:
    window_seconds: int = DAY
    history_files: int = 100
    delta_files: int = 5
    dev_files: int = 4
    dev_iterations: int = 6
    bi_interval_seconds: int = 300
    prod_cron: str = "0 1 * * *"
    launch_prod: bool = False
    revision: str = ""
    setup: bool = True

    def at(self, hour: float) -> float:
        """Seconds from the window's start to `hour` of the day, scaled to the window."""
        return hour / 24 * self.window_seconds

    def dev_hours(self) -> list[float]:
        if self.dev_iterations == 1:
            return [8.0]
        return [8 + index * 8 / (self.dev_iterations - 1) for index in range(self.dev_iterations)]


def next_fire(cron: str, now: float) -> float:
    """The next time a daily `M H * * *` cron fires after `now`, UTC."""
    match = _CRON.match(cron)
    if not match:
        raise BenchError(f"the day needs a daily cron 'M H * * *', not {cron!r}")
    minute, hour = int(match[1]), int(match[2])
    today = dt.datetime.fromtimestamp(now, dt.UTC).replace(hour=hour, minute=minute, second=0, microsecond=0)
    fire = today if today.timestamp() > now else today + dt.timedelta(days=1)
    return fire.timestamp()


def cloud_day(
    record: BenchRecord,
    target: Target,
    *,
    prod_session: Session,
    dev_session: Session,
    stage_prod: Stage,
    stage_dev: Stage,
    catalog: _cost.PriceCatalog,
    plan: DayPlan,
    sample_interval: float,
    clock: Callable[[], float] = time.time,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    if plan.window_seconds < DAY and not plan.launch_prod:
        raise BenchError("a window shorter than a day cannot wait for the daily schedule: pass --launch-prod")
    record.fact("price_catalog", catalog.describe())
    record.fact("plan", asdict(plan))
    with ExitStack() as stack:
        prod = stack.enter_context(prod_session(target.project_root))
        dev = stack.enter_context(dev_session(target.project_root))
        product = prod.inventory.default_product
        reader = _inventory_reader(prod)
        sampler = stack.enter_context(_resources.Sampler([], interval=sample_interval, read=reader))
        first = reader()
        record.fact("inventory_at_start", _describe(first))
        gaps = _cost.hourly_rate(first, catalog)["unpriced"]
        if gaps:
            raise BenchError(f"no catalog price for {', '.join(gaps)}; add it to the price catalog first")

        storage: dict[str, int] = {}
        # Staged before the day is paid for: the sample does not change during the day.
        dev_corpus = dict(stage_dev(plan.dev_files))
        if plan.setup:
            setup_start = clock()

            def setup_prod(detail: dict[str, Any]) -> None:
                _load(prod, product, stage_prod(plan.history_files), detail, target, sampler, storage, "prod")

            def setup_dev(detail: dict[str, Any]) -> None:
                _load(dev, product, dev_corpus, detail, target, sampler, storage, "dev")

            _event(record, "setup_prod", setup_prod)
            _event(record, "setup_dev", setup_dev)
            record.fact("setup_cost", _cost.window_cost(_priced(sampler), catalog, setup_start, clock()))

        if plan.launch_prod:
            start = clock()
            fire = start + plan.at(1)
        else:
            fire = next_fire(plan.prod_cron, clock())
            start = fire - plan.at(1)
            if start < clock():
                raise BenchError(
                    f"the PROD schedule fires at {_utc(fire)}, less than an hour from now, so the day's delivery "
                    "cannot land before it: start an hour or more before the schedule, or pass --launch-prod"
                )
            with record.timed("wait_for_window", starts_at=_utc(start)):
                sleep(start - clock())
        bi = _BiLoad(prod, interval=plan.bi_interval_seconds, clock=clock)
        bi_thread = threading.Thread(
            target=bi.run, args=(start + plan.at(7), start + plan.at(17)), name="olf-bench-bi", daemon=True
        )
        bi_thread.start()

        def until(hour: float) -> float:
            """Sleep to `hour` of the day; return how late the event starts when the one before overran."""
            wait = start + plan.at(hour) - clock()
            if wait > 0:
                sleep(wait)
            return round(max(0.0, -wait), 3)

        delivery: dict[str, Any] = {}

        def deliver(detail: dict[str, Any]) -> None:
            detail["late_seconds"] = until(0.5)
            delivery.update(stage_prod(plan.history_files + plan.delta_files))
            detail.update(files=delivery["files"], corpus_bytes=delivery["corpus_bytes"])

        def night(detail: dict[str, Any]) -> None:
            detail.update(late_seconds=until(1), scheduled=not plan.launch_prod)
            try:
                with dagster_client(prod) as client:
                    if plan.launch_prod:
                        run_id = client.launch(product.job_name)
                    else:
                        # The schedule, not the harness, starts the night's run: find it, then follow it.
                        run_id = _pipeline.wait_for_scheduled_run(
                            client, product.job_name, since=fire - 60, timeout_seconds=1800, sleep=sleep
                        )
                    _pipeline.follow_run(
                        client, product.job_name, run_id, detail, timeout_seconds=target.job_timeout_seconds
                    )
            finally:
                _record_run(prod, sampler, detail)
            _record_tables(prod, delivery, detail, storage, "prod")

        _event(record, "prod_delivery", deliver)
        if delivery:
            _event(record, "prod_nightly_run", night)

        for index, hour in enumerate(plan.dev_hours(), start=1):

            def iterate(detail: dict[str, Any], hour: float = hour) -> None:
                detail["late_seconds"] = until(hour)
                _load(dev, product, dev_corpus, detail, target, sampler, storage, "dev", tags=FULL_REFRESH_TAGS)

            _event(record, f"dev_iteration_{index}", iterate)

        if plan.revision:

            def promote(detail: dict[str, Any]) -> None:
                detail["late_seconds"] = until(16.5)
                _promote(target, plan.revision, detail)

            _event(record, "promotion", promote)

        until(24)
        end = clock()
        bi.stop()
        bi_thread.join(timeout=plan.bi_interval_seconds + 600)
        record.fact("bi", bi.summary())
        # What both stages hold at the end, held all day: one delivery early, a small share of the day's storage.
        held = _cost.StorageTimeline(((start, sum(storage.values())),))
        day = _cost.window_cost(_priced(sampler), catalog, start, end, held)
        record.fact("day_cost", day)
        delta_bytes = int(delivery.get("file_bytes", 0)) * plan.delta_files
        record.fact(
            "month",
            month_estimate(day, catalog, storage=storage, delta_bytes=delta_bytes, dev_iterations=plan.dev_iterations),
        )
        # Last: a failed census must not lose the costs of a paid day.
        record.fact("inventory_at_end", _describe(reader()))
        if day.get("unpriced"):
            # Every number is kept; the run fails so a partial price is never read as the price, as in scenario F.
            raise BenchError(f"no catalog price for {', '.join(day['unpriced'])}; add it to the price catalog")


def month_estimate(
    day: Mapping[str, Any],
    catalog: _cost.PriceCatalog,
    *,
    storage: Mapping[str, int],
    delta_bytes: int,
    dev_iterations: int,
    days: float = 30.0,
) -> dict[str, Any]:
    """The day's compute held for a month, plus object storage averaged over a month of daily deliveries.

    Compute is everything the window priced but object storage: nodes, control plane, volumes and load balancers
    are billed whether busy or not, so a month is the day's rate times the catalog's hours per month. Storage is
    priced from what the stages hold: PROD's Bronze and Silver grow by one delivery a day (Silver in the same ratio
    to Bronze as now), DEV's sample stays, and each DEV full refresh leaves the Silver it replaced in a snapshot that
    expiry keeps for 7 days, or for the newest 10 snapshots, whichever holds more.
    """
    if day.get("total") is None:
        return {"total": None, "error": "the day was not priced"}
    if day.get("unpriced"):
        return {"total": None, "error": f"no catalog price for {', '.join(day['unpriced'])}"}
    hours = day["seconds"] / 3600
    compute_per_hour = (day["total"] - day["by_item"].get("object_storage", 0.0)) / hours
    prod_bronze, prod_silver = storage.get("prod_bronze", 0), storage.get("prod_silver", 0)
    silver_ratio = prod_silver / prod_bronze if prod_bronze else 1.0
    daily_growth = delta_bytes * (1 + silver_ratio)
    snapshots = max(dev_iterations * WORKING_DAYS_PER_WEEK * SNAPSHOT_RETENTION_DAYS / 7, SNAPSHOT_RETAIN_LAST)
    retained = storage.get("dev_silver", 0) * snapshots
    held_now = prod_bronze + prod_silver + storage.get("dev_bronze", 0) + storage.get("dev_silver", 0)
    mean_bytes = held_now + daily_growth * days / 2 + retained
    object_storage = mean_bytes / 1e9 * catalog.object_storage_per_gb_month
    compute = compute_per_hour * catalog.hours_per_month
    return {
        "currency": catalog.currency,
        "compute": round(compute, 2),
        "object_storage": round(object_storage, 2),
        "total": round(compute + object_storage, 2),
        "compute_per_hour": round(compute_per_hour, 6),
        "storage_bytes": {
            "held_now": held_now,
            "daily_growth": round(daily_growth),
            "dev_snapshots_retained": round(retained),
            "month_mean": round(mean_bytes),
        },
        "assumptions": {
            "days": days,
            "hours_per_month": catalog.hours_per_month,
            "dev_snapshots_kept": snapshots,
            "silver_to_bronze": round(silver_ratio, 4),
        },
    }


class _BiLoad:
    """The dashboard queries, every `interval` seconds between two moments, with each query's latency."""

    def __init__(self, cfg: E2EConfig, *, interval: int, clock: Callable[[], float]) -> None:
        self._cfg = cfg
        self._interval = interval
        self._clock = clock
        self._stop = threading.Event()
        self.latencies: dict[str, list[float]] = {name: [] for name in BI_QUERIES}
        self.failures: dict[str, int] = dict.fromkeys(BI_QUERIES, 0)
        self.last_error: dict[str, str] = {}
        self.rounds = 0

    def run(self, begin: float, end: float) -> None:
        gold = f"{stage_catalog_name(self._cfg)}.{GOLD_SCHEMA}"
        if begin > self._clock():
            self._stop.wait(begin - self._clock())
        while not self._stop.is_set() and self._clock() < end:
            started = self._clock()
            for name, sql in BI_QUERIES.items():
                query_start = time.monotonic()
                try:
                    trino_query(self._cfg, sql.format(gold=gold))
                    self.latencies[name].append(time.monotonic() - query_start)
                except Exception as exc:  # noqa: BLE001 - a failed query is a result; the day goes on
                    self.failures[name] += 1
                    self.last_error[name] = (str(exc) or type(exc).__name__)[:500]
            self.rounds += 1
            # Waits on the stop event, so the end of the day does not wait out the interval.
            self._stop.wait(max(0.0, started + self._interval - self._clock()))

    def stop(self) -> None:
        self._stop.set()

    def summary(self) -> dict[str, Any]:
        per_query = {
            name: {**_latency(values), "failures": self.failures[name]} for name, values in self.latencies.items()
        }
        every = [value for values in self.latencies.values() for value in values]
        return {
            "rounds": self.rounds,
            "queries": len(every) + sum(self.failures.values()),
            "failures": sum(self.failures.values()),
            "all": _latency(every),
            "per_query": per_query,
            "last_error": self.last_error,
            "note": "latency includes the kubectl exec into the coordinator and the credential lookup",
        }


def _latency(values: Sequence[float]) -> dict[str, float | None]:
    if not values:
        return {"p50": None, "p95": None, "max": None}
    ordered = sorted(values)
    return {
        "p50": round(statistics.median(ordered), 3),
        "p95": round(ordered[min(len(ordered) - 1, int(0.95 * len(ordered)))], 3),
        "max": round(ordered[-1], 3),
    }


def _event(record: BenchRecord, name: str, body: Callable[[dict[str, Any]], None]) -> None:
    """One event of the day: its failure is recorded and the day goes on, as production would."""
    try:
        with record.timed(name) as detail:
            body(detail)
    except Exception:  # noqa: BLE001 - a Dagster or e2e error is the event's result too; an interrupt still stops
        pass


def _load(
    cfg: E2EConfig,
    product: Any,
    corpus: Mapping[str, Any],
    detail: dict[str, Any],
    target: Target,
    sampler: _resources.Sampler,
    storage: dict[str, int],
    stage: str,
    *,
    tags: Mapping[str, str] | None = None,
) -> None:
    """Load `corpus` once in a stage and check its tables; record what the stage now holds."""
    detail.update(stage=stage, files=corpus["files"], corpus_bytes=corpus["corpus_bytes"])
    try:
        with dagster_client(cfg) as client:
            _pipeline.run_job(client, product.job_name, detail, timeout_seconds=target.job_timeout_seconds, tags=tags)
    finally:
        _record_run(cfg, sampler, detail)
    _record_tables(cfg, corpus, detail, storage, stage)


def _record_tables(
    cfg: E2EConfig, corpus: Mapping[str, Any], detail: dict[str, Any], storage: dict[str, int], stage: str
) -> None:
    """Check the stage's tables against `corpus` and note the bytes its Bronze and Silver now hold."""
    checked = _check_tables(cfg, dropped_expected(dict(corpus)), tolerance=CORPUS_SUM_TOLERANCE)
    detail["tables"] = checked
    storage[f"{stage}_bronze"] = int(corpus["corpus_bytes"])
    storage[f"{stage}_silver"] = sum(int(table.get("data_file_bytes", 0)) for table in checked["silver"].values())


def _promote(target: Target, revision: str, detail: dict[str, Any]) -> None:
    """Activate `revision` in PROD, as an operator does once DEV passed: `olf infra project deploy --stage prod`."""
    detail["revision"] = revision
    log_path = target.output_dir / "logs" / "promotion.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    argv = [sys.executable, "-m", "olf.cli", "infra", "project", "deploy", "-f", "openlakeforge.yaml"]
    argv += ["--stage", "prod", "--revision", revision]
    with log_path.open("w", encoding="utf-8") as handle:
        done = subprocess.run(argv, cwd=target.project_root, stdout=handle, stderr=subprocess.STDOUT, check=False)
    if done.returncode:
        raise BenchError(f"the promotion exited {done.returncode}; see {log_path}")


def _utc(moment: float) -> str:
    return dt.datetime.fromtimestamp(moment, dt.UTC).isoformat(timespec="seconds")
