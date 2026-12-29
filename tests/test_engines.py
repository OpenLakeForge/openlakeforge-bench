"""Scenarios I and J: Gold on each compute engine, and the same queries on Trino and DuckDB."""

from __future__ import annotations

import io
import json
import urllib.error
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from test_parquet import MANIFEST
from typer.testing import CliRunner

import olf_bench._engines as engines
from olf_bench import _query_client as client
from olf_bench._container_usage import Container, ContainerUsage, JobPods
from olf_bench._parquet_project import generate
from olf_bench._query_engines import DuckDbPod, QueryPods, compare_answers, pod_manifest, queries, summarize_answers
from olf_bench._record import BenchError, BenchRecord
from olf_bench._scenarios import Target
from olf_bench._summary import summarize
from olf_bench.cli import app

CODE_SERVER = {
    "spec": {
        "imagePullSecrets": [{"name": "registry"}],
        "containers": [
            {
                "env": [
                    {"name": "OPENLAKEFORGE_STORAGE_SILVER_BUCKET", "value": "acme-dev-silver"},
                ],
                "envFrom": [{"secretRef": {"name": "stage-storage"}}],
            }
        ],
    }
}

# The code server above has no Gold bucket, as OpenLakeForge's RUNTIME_ENV leaves it out; the stage's contract has it.
CONTRACT = {
    "OPENLAKEFORGE_STORAGE_BRONZE_BUCKET": "acme-dev-bronze",
    "OPENLAKEFORGE_STORAGE_SILVER_BUCKET": "acme-dev-silver",
    "OPENLAKEFORGE_STORAGE_GOLD_BUCKET": "acme-dev-gold",
    "OPENLAKEFORGE_CATALOG_REST_URI": "http://polaris:8181/api/catalog",
}


def _project(tmp_path: Path) -> Path:
    data = tmp_path / "trips.parquet"
    data.write_bytes(b"PAR1")
    columns = {**MANIFEST["columns"], "pickup_location_id": "int64", "fare_amount": "double", "tip_amount": "double"}
    generate(tmp_path / "project", data=data, manifest={**MANIFEST, "columns": columns}, daily=True)
    return tmp_path / "project"


def _compare(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, broken: str, order: tuple[str, ...]
) -> tuple[list[dict[str, Any]], list[str], BenchRecord]:
    project = _project(tmp_path)
    deployed: list[str] = []

    def deploy(*_args: Any, **_kwargs: Any) -> None:
        deployed.append(yaml.safe_load((project / "openlakeforge.yaml").read_text())["spec"]["compute"]["engine"])

    def build(_record: Any, _target: Any, _cfg: Any, engine: str, _repeat: int, **_kwargs: Any) -> dict[str, Any]:
        if engine == broken:
            raise BenchError("step dbt: OOMKilled")
        return {"gold_seconds": 10.0, "memory_peak_bytes": 2**30, "cpu_seconds": 5.0, "cost": None, "currency": None}

    @contextmanager
    def session(_root: Path) -> Iterator[Any]:
        yield SimpleNamespace()

    monkeypatch.setattr(engines, "deploy_artifacts", deploy)
    monkeypatch.setattr(engines, "_build", build)
    monkeypatch.setattr(engines, "_check_tables", lambda *_args, **_kwargs: {})
    record = BenchRecord("engines", environment={})
    target = Target(project_root=tmp_path, cluster_name="", kubeconfig_path=tmp_path / "k", output_dir=tmp_path)
    rows = engines.compare_gold(
        record, target, session=session, project=project, provider="local", engines=order, repeats=2,
        expected={}, tolerance=1e-9, label="1gb", sample_interval=1.0,
    )  # fmt: skip
    return rows, deployed, record


def test_an_engine_that_fails_is_a_result_and_the_next_one_still_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows, deployed, _record = _compare(tmp_path, monkeypatch, broken="polars", order=("trino", "polars", "duckdb"))

    assert [(row["engine"], len(row["runs"]), row.get("error")) for row in rows] == [
        ("trino", 2, None),
        ("polars", 0, "step dbt: OOMKilled"),
        ("duckdb", 2, None),
    ]
    assert deployed == ["polars", "duckdb"]


def test_trino_is_deployed_again_when_another_engine_ran_first(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _rows, deployed, _record = _compare(tmp_path, monkeypatch, broken="", order=("polars", "trino"))

    assert deployed == ["polars", "trino"]


def test_gold_counts_are_bigint_for_the_engines_that_count_in_other_types(tmp_path: Path) -> None:
    gold = _project(tmp_path) / "lakehouse_code" / "gold"
    models = {path.stem: path.read_text() for path in (gold / "models" / "trip_summary").glob("*.sql")}

    assert sorted(models) == sorted(engines.GOLD_MODELS)
    for sql in models.values():
        for line in sql.splitlines():
            if line.endswith(" as trips,"):
                assert line.strip().startswith("cast(")
    assert "adapter='duckdb'" in (gold / "macros" / "materialization_table_duckdb.sql").read_text()


def test_container_usage_keeps_the_highest_memory_and_adds_up_the_cpu_of_a_window() -> None:
    clock = iter([10.0, 11.0, 20.0, 21.0, 90.0, 91.0])
    pods = [Container("dbt", "dev", "a"), Container("dbt", "dev", "b")]
    output = iter(["100 40 1000000", "300 100 0", "500 100 4000000", "250 50 1500000", "999 0 9000000", "bad"])
    usage = ContainerUsage(lambda: pods, lambda _target: next(output), now=lambda: next(clock))
    for _ in range(3):
        usage.sample()

    assert usage.window(0, 30) == {"dbt": {"containers": 2, "samples": 4, "memory_peak_bytes": 400, "cpu_seconds": 4.5}}
    assert usage.errors == 1
    assert usage.window(80, 95)["dbt"]["cpu_seconds"] is None


def test_cpu_used_before_a_restart_is_kept() -> None:
    clock = iter([1.0, 2.0, 3.0, 4.0])
    output = iter(["1 0 1000000", "1 0 3000000", "1 0 500000", "1 0 2000000"])
    usage = ContainerUsage(
        lambda: [Container("duckdb", "dev", "a")], lambda _target: next(output), now=lambda: next(clock)
    )
    for _ in range(4):
        usage.sample()

    assert usage.window(0, 5)["duckdb"]["cpu_seconds"] == 4.0


def test_job_pods_lists_the_running_ones_and_remembers_the_killed_ones() -> None:
    def pod(name: str, phase: str, reason: str) -> dict[str, Any]:
        labels = {"dagster/run-id": "r1", "dagster/op": "trip_summary_dbt_gold_assets"}
        ended = [{"state": {"terminated": {"reason": reason}}}] if reason else []
        return {
            "metadata": {"name": name, "namespace": "dev", "labels": labels},
            "status": {"phase": phase, "containerStatuses": ended},
        }

    listed = json.dumps({"items": [pod("a", "Running", ""), pod("b", "Failed", "OOMKilled")]})
    pods = JobPods(lambda: listed)

    assert pods.running() == [Container("dbt", "dev", "a")]
    assert pods.oom_killed == {"r1": {"dbt"}}


def test_the_query_pod_is_the_platforms_and_names_the_stage_secret_without_reading_it() -> None:
    manifest = pod_manifest(0, "dev", "img", CODE_SERVER, DuckDbPod(), CONTRACT)
    client_container, server = manifest["spec"]["containers"]

    assert server["resources"] == {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"memory": "2Gi"}}
    env = {item["name"]: item["value"] for item in server["env"]}
    assert env["ALLOWED_DIRECTORIES"].split(",") == [
        "s3://acme-dev-bronze/",
        "s3://acme-dev-silver/",
        "s3://acme-dev-gold/",
        "http://polaris:8181/api/catalog",
        "/etc/ssl/certs/",
    ]
    # The server itself holds no stage credential: only the client, which writes them into DuckDB's secrets.
    assert "envFrom" not in server
    assert client_container["envFrom"] == [{"secretRef": {"name": "stage-storage"}}]
    assert manifest["metadata"]["labels"]["app.kubernetes.io/component"] == "run_worker"
    assert [
        item["name"] for item in pod_manifest(0, "dev", "img", CODE_SERVER, None, CONTRACT)["spec"]["containers"]
    ] == ["client"]


def test_a_larger_query_pod_requests_what_it_may_use() -> None:
    pod = DuckDbPod.parse("16Gi/4/20Gi", "keyed")
    server = pod_manifest(0, "dev", "img", CODE_SERVER, pod, CONTRACT)["spec"]["containers"][1]

    assert pod.name == "duckdb-16gi-keyed"
    assert server["resources"]["requests"] == {"cpu": "2000m", "memory": "16Gi"}


ENVIRON = {
    "OPENLAKEFORGE_CATALOG_NAME": "lakehouse_dev",
    "OPENLAKEFORGE_CATALOG_REST_URI": "http://polaris:8181/api/catalog",
    "OPENLAKEFORGE_STORAGE_ENDPOINT": "https://s3.nl-ams.scw.cloud",
    "OPENLAKEFORGE_STORAGE_REGION": "nl-ams",
    "AWS_ACCESS_KEY_ID": "key",
    "AWS_SECRET_ACCESS_KEY": "it's",
}


def test_vended_credentials_send_the_gateways_own_statements() -> None:
    assert client.identity(ENVIRON, "tok", "vended") == [
        "DETACH DATABASE IF EXISTS lake",
        "CREATE OR REPLACE SECRET person (TYPE iceberg, TOKEN 'tok')",
        "ATTACH 'lakehouse_dev' AS lake (TYPE iceberg, ENDPOINT 'http://polaris:8181/api/catalog', SECRET person, "
        "ACCESS_DELEGATION_MODE 'vended_credentials')",
    ]


def test_keyed_credentials_add_the_stage_key_and_ask_polaris_for_none() -> None:
    statements = client.identity(ENVIRON, "tok", "keyed")

    assert "SECRET 'it''s'" in statements[2]
    assert "ENDPOINT 's3.nl-ams.scw.cloud', USE_SSL true, URL_STYLE 'vhost'" in statements[2]
    assert statements[3].endswith("ACCESS_DELEGATION_MODE 'none')")


def test_a_failed_query_is_printed_without_the_statement_and_the_next_one_runs(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    recovered = []

    class Engine:
        def __init__(self, _env: Any, _credentials: str) -> None: ...

        def run(self, sql: str, _timeout: float) -> dict[str, Any]:
            if sql == "bad":
                raise RuntimeError("Out of memory\nLINE 1: SECRET 'hunter2'")
            return {"seconds": 0.5, "attach_seconds": 0.1, "rows": [(1, None)]}

        def recover(self) -> None:
            recovered.append(True)

    monkeypatch.setattr(client, "DuckDb", Engine)
    request = {"engine": "duckdb", "credentials": "keyed", "queries": {"a": "bad", "b": "good"}}
    client.main({**request, "rounds": 2, "timeout_seconds": 5}, {})
    printed = capsys.readouterr().out
    lines = [json.loads(line) for line in printed.splitlines()]

    assert "hunter2" not in printed
    assert [(line["name"], line["round"], line.get("error")) for line in lines] == [
        ("a", 1, "RuntimeError: Out of memory"),
        ("b", 1, None),
        ("b", 2, None),
    ]
    assert recovered == [True]


def test_both_engines_are_asked_the_same_queries_in_their_own_dialect() -> None:
    trino = queries("trino", "lakehouse_dev", ["trips_00", "trips_01"])
    duckdb = queries("duckdb", "lakehouse_dev", ["trips_00", "trips_01"])

    assert [list(kind) for kind in trino] == [list(kind) for kind in duckdb]
    assert "isodow(pickup_date)" in duckdb[0]["day_of_week"]
    assert "FROM lake.mobility_silver.trips_01" in duckdb[1]["silver_totals"]
    assert "FROM lakehouse_dev.mobility_silver.trips_01" in trino[1]["silver_totals"]


def _answer(name: str, turn: int, seconds: float, rows: list[list[Any]] | None = None) -> Mapping[str, Any]:
    return {"name": name, "round": turn, "seconds": seconds, "row_count": len(rows or []), "rows": rows or []}


def test_first_and_repeated_latencies_are_kept_apart_and_failures_counted() -> None:
    load = summarize_answers(
        [_answer("q", 1, 4.0), _answer("q", 2, 1.0), _answer("q", 3, 2.0), {"name": "z", "round": 1, "error": "x"}]
    )

    assert load["first"]["p50"] == 4.0
    assert load["repeat"]["p50"] == 1.5
    assert (load["queries"], load["failures"], load["errors"]) == (4, 1, {"z": "x"})


def test_answers_are_compared_across_the_types_and_order_each_engine_prints() -> None:
    baseline: dict[str, Any] = {}
    trino = [_answer("months", 1, 1.0, [["2024-02-01", 5, "1.50"], ["2024-01-01", 7, 1234567.1234567]])]
    duckdb = [_answer("months", 1, 1.0, [["2024-01-01T00:00:00", 7, 1234567.1234568], ["2024-02-01", 5, 1.5]])]

    assert compare_answers(baseline, trino) == []
    assert compare_answers(baseline, duckdb) == []
    assert compare_answers(baseline, [_answer("months", 1, 1.0, [["2024-01-01", 8, 1.0]])]) == ["months"]


def test_a_count_that_differs_by_one_is_named_once_for_every_user_who_got_it() -> None:
    baseline: dict[str, Any] = {}
    assert compare_answers(baseline, [_answer("totals", 1, 1.0, [[100000000]])]) == []

    wrong = _answer("totals", 1, 1.0, [[100000001]])
    assert compare_answers(baseline, [_answer("totals", 1, 1.0, [[100000000]]), wrong, wrong]) == ["totals"]


def test_a_pod_is_replaced_after_its_last_query_times_out(monkeypatch: pytest.MonkeyPatch) -> None:
    pods = QueryPods.__new__(QueryPods)
    pods._pod = DuckDbPod()
    done: list[str] = []
    monkeypatch.setattr(pods, "ask", lambda *_a, **_k: [{"name": "a", "round": 1, "error": "x", "timed_out": True}])
    monkeypatch.setattr(pods, "delete", lambda index: done.append(f"delete {index}"))
    monkeypatch.setattr(pods, "start", lambda index: done.append(f"start {index}"))

    assert len(pods.run(0, {"a": "SELECT 1"}, rounds=1, timeout=1)) == 1
    assert done == ["delete 0", "start 0"]


def test_a_trino_that_keeps_answering_503_times_out_and_is_cancelled(monkeypatch: pytest.MonkeyPatch) -> None:
    methods: list[str] = []

    def urlopen(request: Any, timeout: float) -> io.BytesIO:
        methods.append(request.method)
        if request.method == "GET":
            raise urllib.error.HTTPError(request.full_url, 503, "busy", None, None)  # type: ignore[arg-type]
        return io.BytesIO(b'{"nextUri": "http://trino/1"}' if request.method == "POST" else b"")

    monkeypatch.setattr(client.urllib.request, "urlopen", urlopen)
    trino = client.Trino.__new__(client.Trino)
    trino._base, trino._headers = "http://trino", {}

    with pytest.raises(client.TimedOut):
        trino.run("SELECT 1", 0.25)
    assert methods[-1] == "DELETE"


def test_the_summary_shows_both_comparisons(tmp_path: Path) -> None:
    record = BenchRecord("engines-1gb", environment={})
    run = {"gold_seconds": 12.0, "memory_peak_bytes": 2**30, "cpu_seconds": 9.0, "cost": 0.01, "currency": "EUR"}
    failed = {"label": "1gb", "engine": "polars", "runs": [], "error": "OOMKilled"}
    record.fact("1gb_engines", {"rows": [{"label": "1gb", "engine": "trino", "runs": [run]}, failed]})
    asked = {
        "label": "1gb",
        "engine": "duckdb-2gi-vended",
        "queries": "dashboard",
        "users": 3,
        "failures": 0,
        "first": {"p50": 0.033},
    }
    record.fact("1gb_queries", {"rows": [{**asked, "different_answers": ["totals"]}]})
    text = summarize([record.write(tmp_path / "result.json")])

    assert "| 1gb | trino | 1 |" in text
    assert "OOMKilled" in text
    assert "| 1gb | duckdb-2gi-vended | dashboard | 3 |" in text
    assert "totals |" in text
    assert "| 33 ms |" in text


@pytest.mark.parametrize(
    ("option", "message"),
    [
        (["--steps", "200 40"], "ascending"),
        (["--steps", "40 200", "--repeats", "3 3 1"], "one per step"),
        ([], "--query-image is needed"),
    ],
)
def test_cloud_engines_refuses_a_plan_it_could_not_finish(tmp_path: Path, option: list[str], message: str) -> None:
    arguments = ["cloud-engines", "--provider", "scaleway", "--seed", "s.parquet", "--bucket", "b"]
    arguments += ["--endpoint-url", "https://s3", "--region", "r", "--project-root", str(tmp_path), *option]
    result = CliRunner().invoke(app, arguments)

    assert result.exit_code != 0
    assert message in result.output


def test_an_engine_that_never_answers_says_why(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def refuse(_env: Any, _credentials: str) -> None:
        raise RuntimeError("Permission Error: Cannot access s3://acme-dev-gold/")

    monkeypatch.setattr(client, "DuckDb", refuse)
    request = {"engine": "duckdb", "credentials": "vended", "queries": {"ready": "SELECT 1"}, "wait_seconds": 0.01}

    assert client.main(request, {}) == 0
    assert "Permission Error" in json.loads(capsys.readouterr().out)["error"]
