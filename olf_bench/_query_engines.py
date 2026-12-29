"""Scenario J: the same queries on the DuckDB query engine and on Trino, over the same Iceberg tables.

Trino is the stage's own coordinator. DuckDB is OpenLakeForge's own query image, in a pod this harness starts by hand
with the resources the platform gives a person's pod, so it can be measured where the platform refuses to deploy it:
Scaleway and OVHcloud have no STS, Polaris vends no credential there, and `spec.query.engine: duckdb` is rejected
(OpenLakeForge/openlakeforge#1630). With `keyed` credentials the pod reads with the stage's own storage key.

That is a measurement, not a deployment: ADR 0026 keeps the stage key out of query pods because every person's pod
would then read every table. Run it only on a throwaway stage holding public data.

A pod per person, as in production: three users of DuckDB are three pods, three users of Trino share one coordinator.
Each engine is asked from the same `client` container, so both latencies are measured the same way (`_query_client`).
"""

from __future__ import annotations

import json
import secrets
import statistics
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from olf.infra.e2e._shell import E2EConfig, E2EError, cfg_environ, kubectl
from olf.infra.e2e._trino import stage_catalog_name

from olf_bench import _query_client
from olf_bench._cloud_day import BI_QUERIES, _latency
from olf_bench._container_usage import Container, ContainerUsage
from olf_bench._engines import coordinator
from olf_bench._parquet_project import GOLD_SCHEMA, SILVER_SCHEMA
from olf_bench._record import BenchError, BenchRecord

NAME = "olf-bench-query"
START_SECONDS = 240
# Once the pod is ready: an engine that cannot read the tables by then never will.
ANSWER_SECONDS = 120
BUCKETS = tuple(f"OPENLAKEFORGE_STORAGE_{layer}_BUCKET" for layer in ("BRONZE", "SILVER", "GOLD"))
# Scans of every Silver row: what a person exploring the data asks, past what a dashboard reads.
SILVER_QUERIES = {
    "silver_totals": "SELECT count(*) AS trips, sum(total_amount) AS amount FROM {trips}",
    "silver_by_hour": "SELECT extract(hour FROM pickup_at) AS pickup_hour, count(*) AS trips, "
    "avg(trip_distance) AS distance FROM {trips} GROUP BY 1 ORDER BY 1",
    "silver_top_routes": "SELECT pickup_location_id, dropoff_location_id, count(*) AS trips, avg(fare_amount) AS fare "
    "FROM {trips} GROUP BY 1, 2 ORDER BY 3 DESC, 1, 2 LIMIT 20",
}


@dataclass(frozen=True)
class DuckDbPod:
    """One size of query pod. The defaults are the platform's own (module query/duckdb-stage)."""

    memory: str = "2Gi"
    threads: int = 2
    tmp: str = "1Gi"
    credentials: str = "vended"

    @classmethod
    def parse(cls, text: str, credentials: str) -> DuckDbPod:
        """`<memory limit>/<threads>/<spill volume>`, such as `2Gi/2/1Gi`."""
        parts = text.split("/")
        if len(parts) != 3 or not parts[1].isdigit() or credentials not in ("vended", "keyed"):
            raise BenchError(f"not a DuckDB pod: {text} with {credentials} credentials")
        return cls(parts[0], int(parts[1]), parts[2], credentials)

    @property
    def name(self) -> str:
        return f"duckdb-{self.memory}-{self.credentials}".lower()


def queries(engine: str, catalog: str, entities: Sequence[str]) -> tuple[dict[str, str], dict[str, str]]:
    """(dashboard queries, Silver scans) in the engine's own dialect."""
    root = "lake" if engine == "duckdb" else catalog
    dashboard = {name: sql.format(gold=f"{root}.{GOLD_SCHEMA}") for name, sql in BI_QUERIES.items()}
    if engine == "duckdb":
        # Trino's day_of_week is ISO, Monday 1 to Sunday 7; DuckDB's function of a similar name starts on Sunday.
        dashboard["day_of_week"] = dashboard["day_of_week"].replace("day_of_week(", "isodow(")
    trips = " UNION ALL ".join(
        "SELECT pickup_at, pickup_location_id, dropoff_location_id, trip_distance, fare_amount, total_amount "
        f"FROM {root}.{SILVER_SCHEMA}.{entity}"
        for entity in entities
    )
    return dashboard, {name: sql.format(trips=f"({trips}) AS trips") for name, sql in SILVER_QUERIES.items()}


def pod_manifest(
    index: int,
    namespace: str,
    image: str,
    code_server: Mapping[str, Any],
    pod: DuckDbPod | None,
    contract: Mapping[str, str],
) -> dict[str, Any]:
    """A pod with the `client` container and, for DuckDB, the query image's server set up as the platform does.

    `code_server` is the stage's code server pod: the client takes its environment, by reference where that is a
    Secret. `contract` is the stage's own environment, which names every bucket; the code server's lacks Gold's. The
    run-pod label is what lets the pod reach Polaris, the object store and Trino through the stage's
    network policies.
    """
    stage = code_server["spec"]["containers"][0]
    token = {"name": "QUACK_TOKEN", "value": secrets.token_urlsafe(24)}
    locked = {
        "allowPrivilegeEscalation": False,
        "readOnlyRootFilesystem": True,
        "capabilities": {"drop": ["ALL"]},
    }
    containers: list[dict[str, Any]] = [
        {
            "name": "client",
            "image": image,
            "command": ["python", "-c", "import time; time.sleep(86400)"],
            "env": [*(stage.get("env") or []), token],
            "envFrom": stage.get("envFrom") or [],
            "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}, "limits": {"memory": "1Gi"}},
            "securityContext": locked,
        }
    ]
    if pod is not None:
        directories = [f"s3://{contract[name]}/" for name in BUCKETS] + [contract["OPENLAKEFORGE_CATALOG_REST_URI"]]
        # A cloud store answers over HTTPS, and the locked server reads no CA certificate it was not given.
        directories.append("/etc/ssl/certs/")
        default = pod.memory == DuckDbPod.memory
        ready = "import socket; socket.create_connection(('127.0.0.1', 9494), 1).close()"
        containers.append(
            {
                "name": "duckdb",
                "image": image,
                "env": [
                    token,
                    {"name": "ALLOWED_DIRECTORIES", "value": ",".join(directories)},
                    {"name": "TMP_SIZE", "value": pod.tmp},
                    {"name": "DUCKDB_THREADS", "value": str(pod.threads)},
                ],
                # The platform's requests at its own size; a larger pod asks for its memory and half a CPU per thread,
                # so two of them fit on an 8 CPU node.
                "resources": {
                    "requests": {
                        "cpu": "250m" if default else f"{pod.threads * 500}m",
                        "memory": "256Mi" if default else pod.memory,
                    },
                    "limits": {"memory": pod.memory},
                },
                "readinessProbe": {
                    "exec": {"command": ["python", "-c", ready]},
                    "periodSeconds": 2,
                    "timeoutSeconds": 2,
                },
                "securityContext": locked,
                "volumeMounts": [{"name": "tmp", "mountPath": "/tmp"}],
            }
        )
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": f"{NAME}-{index}",
            "namespace": namespace,
            "labels": {"app": NAME, "app.kubernetes.io/component": "run_worker"},
        },
        "spec": {
            "automountServiceAccountToken": False,
            "enableServiceLinks": False,
            "terminationGracePeriodSeconds": 5,
            "imagePullSecrets": code_server["spec"].get("imagePullSecrets") or [],
            "securityContext": {
                "runAsNonRoot": True,
                "runAsUser": 65534,
                "runAsGroup": 65534,
                "fsGroup": 65534,
                "seccompProfile": {"type": "RuntimeDefault"},
            },
            "containers": containers,
            "volumes": [{"name": "tmp", "emptyDir": {"sizeLimit": pod.tmp if pod else "64Mi"}}],
        },
    }


class QueryPods:
    """The query pods of one engine, asked through `kubectl exec` in their `client` container."""

    def __init__(self, cfg: E2EConfig, image: str, pod: DuckDbPod | None) -> None:
        self.cfg = cfg
        self.engine = "duckdb" if pod else "trino"
        self._image = image
        self._pod = pod
        self._probe = (
            f"SELECT count(*) FROM {'lake' if pod else stage_catalog_name(cfg)}.{GOLD_SCHEMA}.mart_trip_totals"
        )
        found = json.loads(
            kubectl(
                cfg,
                ["get", "pods", "-n", cfg.namespace, "-l", "app.kubernetes.io/name=dagster-user-deployments"]
                + ["--field-selector", "status.phase=Running", "-o", "json"],
                capture=True,
            )
        )["items"]
        running = [item for item in found if not item["metadata"].get("deletionTimestamp")]
        if not running:
            raise BenchError("no Dagster code server pod to take the stage's environment from")
        self._code_server = running[0]

    def start(self, index: int) -> float:
        """Start pod `index` and return the seconds from its creation to the first answer about a Gold table."""
        manifest = pod_manifest(
            index, self.cfg.namespace, self._image, self._code_server, self._pod, cfg_environ(self.cfg)
        )
        begun = time.monotonic()
        kubectl(self.cfg, ["create", "-f", "-"], capture=True, input_text=json.dumps(manifest))
        kubectl(
            self.cfg,
            ["wait", "-n", self.cfg.namespace, "--for=condition=Ready", f"pod/{NAME}-{index}"]
            + [f"--timeout={START_SECONDS}s"],
            capture=True,
        )
        answer = self.ask(index, {"ready": self._probe}, wait_seconds=ANSWER_SECONDS)[-1]
        if answer.get("error"):
            raise BenchError(f"{self.engine} did not answer: {answer['error']}")
        return round(time.monotonic() - begun, 3)

    def ask(self, index: int, statements: Mapping[str, str], **options: Any) -> list[dict[str, Any]]:
        request = {"engine": self.engine, "queries": dict(statements), **options}
        if self._pod:
            request["credentials"] = self._pod.credentials
        output = kubectl(
            self.cfg,
            ["exec", "-i", "-n", self.cfg.namespace, f"{NAME}-{index}", "-c", "client", "--"]
            + ["python", "-", json.dumps(request)],
            capture=True,
            input_text=Path(_query_client.__file__).read_text(encoding="utf-8"),
        )
        return [json.loads(line) for line in output.splitlines() if line.startswith("{")]

    def run(self, index: int, statements: Mapping[str, str], *, rounds: int, timeout: float) -> list[dict[str, Any]]:
        """Every query `rounds` times. One that times out still runs in its server: that pod is replaced."""
        answers: list[dict[str, Any]] = []
        left = dict(statements)
        while left:
            answers += self.ask(index, left, rounds=rounds, timeout_seconds=timeout)
            if not answers or not answers[-1].get("timed_out"):
                break
            names = list(left)
            left = {name: left[name] for name in names[names.index(answers[-1]["name"]) + 1 :]}
            if self._pod:  # even with nothing left: the next load asks the same pod
                self.delete(index)
                self.start(index)
        return answers

    def kills(self) -> dict[str, int]:
        """How often each DuckDB container restarted, by the reason of its last end (`OOMKilled`)."""
        items = json.loads(
            kubectl(
                self.cfg, ["get", "pods", "-n", self.cfg.namespace, "-l", f"app={NAME}", "-o", "json"], capture=True
            )
        )["items"]
        ends: dict[str, int] = {}
        for item in items:
            for status in (item.get("status") or {}).get("containerStatuses") or []:
                if status.get("restartCount"):
                    last = ((status.get("lastState") or {}).get("terminated") or {}).get("reason", "unknown")
                    ends[last] = ends.get(last, 0) + int(status["restartCount"])
        return ends

    def delete(self, index: int | None = None) -> None:
        chosen = [f"pod/{NAME}-{index}"] if index is not None else ["pods", "-l", f"app={NAME}"]
        kubectl(
            self.cfg, ["delete", "-n", self.cfg.namespace, *chosen, "--ignore-not-found", "--wait=true"], capture=True
        )

    def containers(self, count: int) -> list[Container]:
        if self._pod is None:
            return [coordinator(self.cfg)]
        return [Container("duckdb", self.cfg.namespace, f"{NAME}-{index}", "duckdb") for index in range(count)]


def compare_queries(
    record: BenchRecord,
    cfg: E2EConfig,
    *,
    label: str,
    image: str,
    pods: Sequence[DuckDbPod],
    entities: Sequence[str],
    users: Sequence[int],
    rounds: int,
    timeout: float,
    interval: float,
) -> list[dict[str, Any]]:
    """Trino, then each DuckDB pod size; returns, and records as `<label>_queries`, one row per engine and load."""
    rows: list[dict[str, Any]] = []
    baseline: dict[str, Any] = {}
    try:
        for pod in (None, *pods):
            engine = pod.name if pod else "trino"
            try:
                with record.timed(f"{label}_query_{engine}", engine=engine) as detail:
                    rows += _measure(
                        QueryPods(cfg, image, pod), detail, baseline, engine, label=label, entities=entities,
                        users=users, rounds=rounds, timeout=timeout, interval=interval,
                    )  # fmt: skip
            except Exception as exc:  # noqa: BLE001 - this engine's result; the others still run
                rows.append({"label": label, "engine": engine, "error": str(exc) or type(exc).__name__})
    finally:
        record.fact(f"{label}_queries", {"rows": rows})
    return rows


def _measure(
    asked: QueryPods,
    detail: dict[str, Any],
    baseline: dict[str, Any],
    engine: str,
    *,
    label: str,
    entities: Sequence[str],
    users: Sequence[int],
    rounds: int,
    timeout: float,
    interval: float,
) -> list[dict[str, Any]]:
    dashboard, silver = queries(asked.engine, stage_catalog_name(asked.cfg), entities)
    # Dashboards at every number of users; the scans by one person, first and repeated once.
    loads = [("dashboard", dashboard, count, rounds) for count in users] + [("silver", silver, 1, 2)]
    rows: list[dict[str, Any]] = []
    asked.delete()
    try:
        # One after the other: the first start may pull the image, the next ones show what a person waits.
        detail["start_seconds"] = [asked.start(index) for index in range(max(users))]
        detail["loads"] = {}
        with ContainerUsage.on(asked.cfg, lambda: asked.containers(max(users)), interval=interval) as usage:
            for kind, statements, count, repeats in loads:
                begun = time.time()
                with ThreadPoolExecutor(max_workers=count) as people:
                    answers = list(
                        people.map(
                            lambda index, s=statements, r=repeats: asked.run(index, s, rounds=r, timeout=timeout),
                            range(count),
                        )
                    )
                ended = time.time()
                lines = [line for person in answers for line in person]
                load = summarize_answers(lines)
                load["wall_seconds"] = round(ended - begun, 3)
                load["usage"] = usage.window(begun, ended)
                load["different_answers"] = compare_answers(baseline, lines)
                detail["loads"][f"{kind}_{count}"] = load
                used = load["usage"].get(asked.engine, {})
                rows.append(
                    {
                        "label": label,
                        "engine": engine,
                        "queries": kind,
                        "users": count,
                        "start_seconds": detail["start_seconds"][-1] if asked.engine == "duckdb" else None,
                        **{key: load[key] for key in ("first", "repeat", "failures", "different_answers")},
                        "memory_peak_bytes": used.get("memory_peak_bytes"),
                        "cpu_seconds": used.get("cpu_seconds"),
                    }
                )
        detail["usage_errors"] = {"count": usage.errors, "last": usage.last_error}
        detail["restarts"] = asked.kills()
    finally:
        try:
            asked.delete()
        except E2EError as exc:  # the measurements stand; the leftover pods are named
            detail["left_behind"] = str(exc)
    return rows


def summarize_answers(answers: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Latencies of the first run of each query and of its repeats, per query and over all of them."""
    names = list(dict.fromkeys(line["name"] for line in answers))
    good = [line for line in answers if "seconds" in line]
    first = [line["seconds"] for line in good if line["round"] == 1]
    repeat = [line["seconds"] for line in good if line["round"] > 1]
    attach = [line["attach_seconds"] for line in good if "attach_seconds" in line]

    def median(name: str, repeats: bool) -> float | None:
        values = [line["seconds"] for line in good if line["name"] == name and (line["round"] > 1) == repeats]
        return round(statistics.median(values), 3) if values else None

    return {
        "queries": len(answers),
        "first": _latency(first),
        "repeat": _latency(repeat),
        "attach": _latency(attach),
        "failures": len(answers) - len(good),
        "errors": {line["name"]: line["error"] for line in answers if "error" in line},
        "per_query": {name: {"first": median(name, False), "repeat": median(name, True)} for name in names},
    }


def compare_answers(baseline: dict[str, Any], answers: Sequence[Mapping[str, Any]]) -> list[str]:
    """Names the queries whose rows differ from the first engine that answered them, and learns the new ones."""
    differ = []
    for line in answers:
        if "rows" not in line or line["round"] != 1 or line["row_count"] > len(line["rows"]):
            continue
        rows = sorted([_plain(value) for value in row] for row in line["rows"])
        if baseline.setdefault(line["name"], rows) != rows:
            differ.append(line["name"])
    return list(dict.fromkeys(differ))


def _plain(value: Any) -> str:
    """A value both engines print alike: counts exactly, other numbers to 8 digits, midnight timestamps as dates."""
    if isinstance(value, int) or value is None:
        return str(value)
    if isinstance(value, float):
        return f"{value:.8g}"
    text = str(value).replace("T", " ")
    for suffix in (" UTC", ".000000", ".000", " 00:00:00"):
        text = text.removesuffix(suffix)
    try:
        return f"{float(text):.8g}"  # Trino sends a decimal as text
    except ValueError:
        return text
