"""The `olf-bench` command: install footprint and end-to-end ETL of a local deployment."""

from __future__ import annotations

import os
import subprocess
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

import typer
from olf.common import log
from olf.common.log import fail
from olf.infra.commands._shared import applied_runtime_environment, deployment_context

app = typer.Typer(help="Reproducible benchmarks of a local deployment; each run writes a JSON result.")

_OUTPUT_HELP = "Result directory; defaults to <project-root>/.tmp/bench/<scenario>-<UTC time>."


@app.command("footprint")
def footprint_command(
    clean: bool = typer.Option(False, "--clean", help="Destroy any existing local deployment first."),
    existing: bool = typer.Option(
        False, "--existing", help="Measure the running deployment: no install, start at the first query."
    ),
    settle_seconds: int = typer.Option(120, "--settle-seconds", help="Wait after the first pipeline before idling."),
    idle_seconds: int = typer.Option(300, "--idle-seconds", help="Length of the steady-state sample window."),
    sample_interval: float = typer.Option(5.0, "--sample-interval", help="Seconds between node usage samples."),
    output: str = typer.Option("", "--output", help=_OUTPUT_HELP),
    project_root: str = typer.Option("", "--project-root", help="Project root; defaults to the current directory."),
    cluster_name: str = typer.Option("openlakeforge-local", "--cluster-name", help="Local kind cluster name."),
) -> None:
    """Scenario A: phase-by-phase install, first query, first pipeline, installed and idle footprint."""
    import olf_bench as bench

    if clean and existing:
        raise typer.Exit(code=fail("--clean and --existing are mutually exclusive."))
    _run(
        "footprint",
        project_root,
        cluster_name,
        output,
        lambda record, target, session: bench.footprint(
            record,
            target,
            session=session,
            clean=clean,
            install=not existing,
            settle_seconds=settle_seconds,
            idle_seconds=idle_seconds,
            sample_interval=sample_interval,
        ),
        sizing=True,
        clean=clean,
        existing=existing,
    )


@app.command("etl")
def etl_command(
    scale: int = typer.Option(100, "--scale", help="Replicas of the CSV fixtures to load."),
    delta: int = typer.Option(10, "--delta", help="Replicas added for the delta reload; 0 skips it."),
    sample_interval: float = typer.Option(2.0, "--sample-interval", help="Seconds between node usage samples."),
    job_timeout_seconds: int = typer.Option(3600, "--job-timeout-seconds", help="Limit for one product job."),
    output: str = typer.Option("", "--output", help=_OUTPUT_HELP),
    project_root: str = typer.Option("", "--project-root", help="Project root; defaults to the current directory."),
    cluster_name: str = typer.Option("openlakeforge-local", "--cluster-name", help="Local kind cluster name."),
) -> None:
    """Scenario B: a scaled dataset through every product job, a no-change rerun and a delta reload."""
    import olf_bench as bench

    _run(
        f"etl-x{scale}",
        project_root,
        cluster_name,
        output,
        lambda record, target, session: bench.etl(
            record, target, session=session, scale=scale, delta=delta, sample_interval=sample_interval
        ),
        job_timeout_seconds=job_timeout_seconds,
        sizing=True,
        scale=scale,
        delta=delta,
    )


@app.command("incremental")
def incremental_command(
    project: Path = typer.Option(  # noqa: B008
        ..., "--project", help="The project to deploy and load: its root holds lakehouse_code/."
    ),
    product: str = typer.Option(..., "--product", help="The product whose job is run again and again."),
    runs: int = typer.Option(5, "--runs", min=1, help="Incremental runs before the kill and the full refresh."),
    rows_per_run: int = typer.Option(
        100_000, "--rows-per-run", min=0, help="Rows each run adds to an incremental entity; 0 when unbounded."
    ),
    kill_after_seconds: float = typer.Option(
        5.0, "--kill-after-seconds", help="Kill a run this far into its Bronze step, then retry; negative skips it."
    ),
    full_refresh: str = typer.Option("bronze", "--full-refresh", help="Last run's full-refresh scope, or none."),
    live_check: list[str] = typer.Option(  # noqa: B008
        [], "--live-check", help="A product run once, untimed and non-fatal, against a live public source."
    ),
    gold_mirror: list[str] = typer.Option(  # noqa: B008
        [], "--gold-mirror", help="GOLD=SILVER: a Gold table that must hold as many rows as a Silver table."
    ),
    existing: bool = typer.Option(
        False, "--existing", help="Use the running platform, applied from the same profile, instead of installing."
    ),
    sample_interval: float = typer.Option(2.0, "--sample-interval", help="Seconds between node usage samples."),
    job_timeout_seconds: int = typer.Option(3600, "--job-timeout-seconds", help="Limit for one product job."),
    output: str = typer.Option("", "--output", help=_OUTPUT_HELP),
    project_root: str = typer.Option("", "--project-root", help="Project root; defaults to the current directory."),
    cluster_name: str = typer.Option("openlakeforge-local", "--cluster-name", help="Local kind cluster name."),
) -> None:
    """Scenario D: an external project's incremental product, run after run, killed, retried and refreshed."""
    from openlakeforge_core import FULL_REFRESH_SCOPES

    import olf_bench as bench

    if full_refresh not in (*FULL_REFRESH_SCOPES, "none"):
        raise typer.Exit(code=fail(f"--full-refresh must be one of {', '.join(FULL_REFRESH_SCOPES)} or none."))
    mirrors = dict(pair.split("=", 1) for pair in gold_mirror if "=" in pair)
    if len(mirrors) != len(gold_mirror):
        raise typer.Exit(code=fail("--gold-mirror takes GOLD=SILVER."))
    _run(
        f"incremental-{product}",
        project_root,
        cluster_name,
        output,
        lambda record, target, session: bench.incremental(
            record,
            target,
            session=session,
            project=project.resolve(),
            product_id=product,
            runs=runs,
            rows_per_run=rows_per_run,
            kill_after_seconds=kill_after_seconds if kill_after_seconds >= 0 else None,
            full_refresh=None if full_refresh == "none" else full_refresh,
            live_check=live_check,
            gold_mirrors=mirrors,
            sample_interval=sample_interval,
            install=not existing,
        ),
        job_timeout_seconds=job_timeout_seconds,
        project=str(project),
        product=product,
        runs=runs,
        rows_per_run=rows_per_run,
        kill_after_seconds=kill_after_seconds,
        full_refresh=full_refresh,
        live_check=live_check,
        gold_mirrors=mirrors,
        existing=existing,
    )


@app.command("many-tables")
def many_tables_command(
    tables: int = typer.Option(100, "--tables", min=1, help="Silver tables to generate and load."),
    domains: int = typer.Option(4, "--domains", min=1, help="Domains, and product jobs, to spread them over."),
    rows: int = typer.Option(1000, "--rows", min=1, help="Rows per table."),
    seed: int = typer.Option(328, "--seed", help="Seed of the generated project."),
    runs: int = typer.Option(2, "--runs", min=1, help="Runs of every product job: the first is cold."),
    existing: bool = typer.Option(
        False, "--existing", help="Deploy onto the running DEV-only Slim platform instead of installing one."
    ),
    sample_interval: float = typer.Option(2.0, "--sample-interval", help="Seconds between node usage samples."),
    job_timeout_seconds: int = typer.Option(3600, "--job-timeout-seconds", help="Limit for one product job."),
    output: str = typer.Option("", "--output", help=_OUTPUT_HELP),
    project_root: str = typer.Option("", "--project-root", help="Project root; defaults to the current directory."),
    cluster_name: str = typer.Option("openlakeforge-local", "--cluster-name", help="Local kind cluster name."),
) -> None:
    """Scenario C: a generated project of many tables, deployed and run; per-table and per-Floe-Job costs."""
    import olf_bench as bench

    if tables < domains:
        raise typer.Exit(code=fail("--tables must be at least --domains: every domain needs a table."))
    _run(
        f"many-tables-t{tables}",
        project_root,
        cluster_name,
        output,
        lambda record, target, session: bench.many_tables(
            record,
            target,
            session=session,
            tables=tables,
            domains=domains,
            rows=rows,
            seed=seed,
            runs=runs,
            sample_interval=sample_interval,
            install=not existing,
        ),
        job_timeout_seconds=job_timeout_seconds,
        tables=tables,
        domains=domains,
        rows=rows,
        seed=seed,
        runs=runs,
        existing=existing,
    )


@app.command("many-tables-project")
def many_tables_project_command(
    output: Path = typer.Option(..., "--output", help="Project root to write; replaced if it exists."),  # noqa: B008
    tables: int = typer.Option(100, "--tables", min=1, help="Silver tables to generate."),
    domains: int = typer.Option(4, "--domains", min=1, help="Domains, and products, to spread them over."),
    rows: int = typer.Option(1000, "--rows", min=1, help="Rows per table."),
    seed: int = typer.Option(328, "--seed", help="Changes the generated data; the same seed writes the same files."),
) -> None:
    """Write scenario C's synthetic project of many tables, with expected.json to validate it against."""
    from olf_bench._many_tables import generate

    if tables < domains:
        raise typer.Exit(code=fail("--tables must be at least --domains: every domain needs a table."))
    expected = generate(output, tables=tables, domains=domains, rows=rows, seed=seed)
    log.info(f"{len(expected['tables'])} tables in {expected['domains']} domains written to {output}")


@app.command("parquet")
def parquet_command(
    data: Path = typer.Option(..., "--data", help="The Parquet file from scripts/prepare_taxi_parquet.py."),  # noqa: B008
    manifest: Path | None = typer.Option(  # noqa: B008
        None, "--manifest", help="The file's manifest; defaults to the data file with a .json suffix."
    ),
    label: str = typer.Option("", "--label", help="Names the result and project; defaults to the file's size in GB."),
    runs: int = typer.Option(2, "--runs", min=1, help="Runs of the product job: the first is cold."),
    existing: bool = typer.Option(
        False, "--existing", help="Deploy onto the running DEV-only Slim platform instead of installing one."
    ),
    sample_interval: float = typer.Option(2.0, "--sample-interval", help="Seconds between node usage samples."),
    job_timeout_seconds: int = typer.Option(7200, "--job-timeout-seconds", help="Limit for one product job."),
    output: str = typer.Option("", "--output", help=_OUTPUT_HELP),
    project_root: str = typer.Option("", "--project-root", help="Project root; defaults to the current directory."),
    cluster_name: str = typer.Option("openlakeforge-local", "--cluster-name", help="Local kind cluster name."),
) -> None:
    """Scenario E: one large Parquet file loaded through Bronze, Silver and Gold; per-layer time, memory and checks."""
    import json

    import olf_bench as bench

    manifest_path = manifest or data.with_suffix(".json")
    if not data.is_file() or not manifest_path.is_file():
        raise typer.Exit(
            code=fail(f"need both {data} and {manifest_path}; scripts/prepare_taxi_parquet.py writes them.")
        )
    facts = json.loads(manifest_path.read_text(encoding="utf-8"))
    name = label or f"{facts['file_bytes'] / 1e9:.1f}gb"
    _run(
        f"parquet-{name}",
        project_root,
        cluster_name,
        output,
        lambda record, target, session: bench.parquet(
            record,
            target,
            session=session,
            data=data.resolve(),
            manifest=facts,
            label=name,
            runs=runs,
            sample_interval=sample_interval,
            install=not existing,
        ),
        job_timeout_seconds=job_timeout_seconds,
        file_bytes=facts["file_bytes"],
        rows=facts["aggregates"]["rows"],
        runs=runs,
        existing=existing,
    )


@app.command("parquet-project")
def parquet_project_command(
    data: Path = typer.Option(..., "--data", help="The Parquet file from scripts/prepare_taxi_parquet.py."),  # noqa: B008
    output: Path = typer.Option(..., "--output", help="Project root to write; replaced if it exists."),  # noqa: B008
    manifest: Path | None = typer.Option(None, "--manifest", help="Defaults to the data file with a .json suffix."),  # noqa: B008
) -> None:
    """Write scenario E's project around a Parquet file, with expected.json to validate it against."""
    import json

    from olf_bench._parquet_project import generate

    manifest_path = manifest or data.with_suffix(".json")
    expected = generate(output, data=data, manifest=json.loads(manifest_path.read_text(encoding="utf-8")))
    log.info(f"{expected['silver']} written to {output}")


@app.command("cloud-cost-project")
def cloud_cost_project_command(
    corpus: Path = typer.Option(  # noqa: B008
        ..., "--corpus", help="The delivery manifest scripts/stage_parquet_corpus.py wrote."
    ),
    profile: Path = typer.Option(  # noqa: B008
        ..., "--profile", help="The cloud openlakeforge.yaml to deploy with (provider, region, sizing, registry)."
    ),
    output: Path = typer.Option(..., "--output", help="Project root to write; replaced if it exists."),  # noqa: B008
    daily: bool = typer.Option(
        False, "--daily", help="Scenario H's variant: incremental delivery, Silver appends, Gold by day and zone."
    ),
    prod_cron: str = typer.Option(
        "0 1 * * *", "--prod-cron", help="With --daily: when the PROD schedule loads the day's delivery (UTC cron)."
    ),
) -> None:
    """Write scenario F's project (or with --daily, H's) over a corpus dropped in the stage's Bronze bucket."""
    import json

    from olf_bench._parquet_project import generate_dropped

    expected = generate_dropped(
        output,
        corpus=json.loads(corpus.read_text(encoding="utf-8")),
        profile=profile.resolve(),
        daily=daily,
        prod_cron=prod_cron,
    )
    log.info(f"{expected['files']} files, {expected['corpus_bytes'] / 1e12:.3f} TB: project written to {output}")


@app.command("cloud-cost")
def cloud_cost_command(
    provider: str = typer.Option(..., "--provider", help="The deployed stage's cloud: scaleway or ovhcloud."),
    window_seconds: int = typer.Option(3600, "--window-seconds", min=60, help="Length of the priced window."),
    idle_before_seconds: int = typer.Option(
        600, "--idle-before-seconds", min=0, help="Idle time before the ETL, which gives the hourly rate idle."
    ),
    sample_interval: float = typer.Option(15.0, "--sample-interval", help="Seconds between inventory samples."),
    job_timeout_seconds: int = typer.Option(14400, "--job-timeout-seconds", help="Limit for the ETL's product job."),
    prices: Path | None = typer.Option(  # noqa: B008
        None, "--prices", help="Price catalog; defaults to prices/<provider>.yaml."
    ),
    output: str = typer.Option("", "--output", help=_OUTPUT_HELP),
    project_root: str = typer.Option(
        "", "--project-root", help="The project cloud-cost-project wrote, deployed; defaults to the current directory."
    ),
) -> None:
    """Scenario F: one priced hour of a deployed cloud stage, with one ETL over the dropped corpus inside it."""
    import json

    import olf_bench as bench
    from olf_bench._cost import PriceCatalog, catalog_for

    if provider not in ("scaleway", "ovhcloud"):
        raise typer.Exit(code=fail("--provider must be scaleway or ovhcloud."))
    root = Path(project_root or ".").resolve()
    expected_path = root / "expected.json"
    if not expected_path.is_file():
        raise typer.Exit(code=fail(f"{expected_path} is missing; write the project with cloud-cost-project."))
    expected = json.loads(expected_path.read_text(encoding="utf-8"))
    catalog = PriceCatalog.load(prices) if prices else catalog_for(provider)
    if catalog.provider != provider:
        raise typer.Exit(code=fail(f"the price catalog is for {catalog.provider}, not {provider}."))
    _run(
        f"cloud-cost-{provider}",
        str(root),
        "",
        output,
        lambda record, target, session: bench.cloud_cost(
            record,
            target,
            session=session,
            expected=expected,
            catalog=catalog,
            window_seconds=window_seconds,
            idle_before_seconds=idle_before_seconds,
            sample_interval=sample_interval,
        ),
        provider=provider,
        job_timeout_seconds=job_timeout_seconds,
        window_seconds=window_seconds,
        idle_before_seconds=idle_before_seconds,
        corpus_bytes=expected["corpus_bytes"],
        files=expected["files"],
    )


@app.command("cloud-ladder")
def cloud_ladder_command(
    provider: str = typer.Option(..., "--provider", help="The deployed stage's cloud: scaleway or ovhcloud."),
    steps: str = typer.Option(
        "4 20 100 200 400 800", "--steps", help="Space-separated file counts to load, ascending (10 GB per file)."
    ),
    seed: Path = typer.Option(..., "--seed", help="The seed file from prepare_taxi_parquet.py."),  # noqa: B008
    bucket: str = typer.Option(..., "--bucket", help="The stage's Bronze bucket."),
    endpoint_url: str = typer.Option(..., "--endpoint-url", help="The provider's S3 endpoint for that bucket."),
    region: str = typer.Option(..., "--region", help="The bucket's region."),
    idle_seconds: int = typer.Option(300, "--idle-seconds", min=0, help="Idle time first, for the hourly rate."),
    max_step_hours: float = typer.Option(
        18.0, "--max-step-hours", help="Skip a step whose extrapolated ETL time passes this (the large Floe deadline)."
    ),
    sample_interval: float = typer.Option(15.0, "--sample-interval", help="Seconds between inventory samples."),
    job_timeout_seconds: int = typer.Option(86400, "--job-timeout-seconds", help="Limit for each step's run."),
    prices: Path | None = typer.Option(  # noqa: B008
        None, "--prices", help="Price catalog; defaults to prices/<provider>.yaml."
    ),
    output: str = typer.Option("", "--output", help=_OUTPUT_HELP),
    project_root: str = typer.Option(
        "", "--project-root", help="The project cloud-cost-project wrote, deployed; defaults to the current directory."
    ),
) -> None:
    """Scenario G: scenario F's ETL at growing corpus sizes on one deployed stage, until a step fails."""
    import json

    import olf_bench as bench
    from olf_bench._cost import PriceCatalog, catalog_for

    if provider not in ("scaleway", "ovhcloud"):
        raise typer.Exit(code=fail("--provider must be scaleway or ovhcloud."))
    counts = [int(value) for value in steps.split()]
    if not counts or counts[0] < 1 or counts != sorted(set(counts)):
        raise typer.Exit(code=fail("--steps must be file counts, ascending, each once."))
    root = Path(project_root or ".").resolve()
    expected_path = root / "expected.json"
    if not expected_path.is_file():
        raise typer.Exit(code=fail(f"{expected_path} is missing; write the project with cloud-cost-project."))
    entities = [name.split(".", 1)[1] for name in json.loads(expected_path.read_text(encoding="utf-8"))["silver"]]
    catalog = PriceCatalog.load(prices) if prices else catalog_for(provider)
    if catalog.provider != provider:
        raise typer.Exit(code=fail(f"the price catalog is for {catalog.provider}, not {provider}."))
    # Taken now: the stage session changes the environment, and the staging script needs the operator's S3 keys.
    environ = dict(os.environ)

    def stager(output_dir: Path) -> Callable[[int], dict]:
        return _stager(seed, len(entities), bucket, endpoint_url, region, environ, output_dir)

    _run(
        f"cloud-ladder-{provider}",
        str(root),
        "",
        output,
        lambda record, target, session: bench.cloud_ladder(
            record,
            target,
            session=session,
            steps=counts,
            entities=entities,
            stage=stager(target.output_dir),
            catalog=catalog,
            idle_seconds=idle_seconds,
            sample_interval=sample_interval,
            max_step_hours=max_step_hours,
        ),
        provider=provider,
        job_timeout_seconds=job_timeout_seconds,
        steps=counts,
        max_step_hours=max_step_hours,
    )


_COMPUTE_HELP = "Compute engines to rebuild Gold on, in order: trino, polars, duckdb."
_PODS_HELP = "DuckDB query pods to compare with Trino, each <memory>/<threads>/<spill>; empty skips the queries."
_CREDENTIALS_HELP = "How those pods read the tables: vended (Polaris vends each one), keyed (the stage's storage key)."


def _engine_options(compute: str, pods: str, credentials: str, users: str) -> dict:
    from olf_bench._engines import ENGINES
    from olf_bench._query_engines import DuckDbPod
    from olf_bench._record import BenchError

    chosen = compute.split()
    if not chosen or len(set(chosen)) != len(chosen) or set(chosen) - set(ENGINES):
        raise typer.Exit(code=fail(f"--compute-engines takes each of {', '.join(ENGINES)} at most once."))
    counts = [int(value) for value in users.split() if value.isdigit() and int(value) > 0]
    if not counts or len(counts) != len(users.split()):
        raise typer.Exit(code=fail("--users must be positive numbers."))
    try:
        sizes = [DuckDbPod.parse(size, mode) for size in pods.split() for mode in credentials.split()]
    except BenchError as exc:
        raise typer.Exit(code=fail(str(exc))) from exc
    return {"compute_engines": chosen, "pods": sizes, "users": counts}


@app.command("engines")
def engines_command(
    data: Path = typer.Option(..., "--data", help="The Parquet file from scripts/prepare_taxi_parquet.py."),  # noqa: B008
    label: str = typer.Option("", "--label", help="Names the result and project; defaults to the file's size in GB."),
    compute_engines: str = typer.Option("trino polars duckdb", "--compute-engines", help=_COMPUTE_HELP),
    repeats: int = typer.Option(3, "--repeats", min=1, help="Gold builds on each compute engine."),
    query_pods: str = typer.Option("2Gi/2/1Gi", "--query-pods", help=_PODS_HELP),
    query_credentials: str = typer.Option("vended keyed", "--query-credentials", help=_CREDENTIALS_HELP),
    users: str = typer.Option("1 3", "--users", help="Numbers of people asking the dashboard queries at once."),
    rounds: int = typer.Option(5, "--rounds", min=2, help="Times each dashboard query is asked."),
    query_timeout: float = typer.Option(300.0, "--query-timeout-seconds", help="Limit for one query."),
    sample_interval: float = typer.Option(2.0, "--sample-interval", help="Seconds between memory and CPU samples."),
    job_timeout_seconds: int = typer.Option(7200, "--job-timeout-seconds", help="Limit for one product job."),
    output: str = typer.Option("", "--output", help=_OUTPUT_HELP),
    project_root: str = typer.Option("", "--project-root", help="Project root; defaults to the current directory."),
    cluster_name: str = typer.Option("openlakeforge-local", "--cluster-name", help="Local kind cluster name."),
) -> None:
    """Scenarios I and J on kind: Gold on each compute engine, then the same queries on Trino and DuckDB."""
    import json

    import olf_bench as bench

    manifest_path = data.with_suffix(".json")
    if not data.is_file() or not manifest_path.is_file():
        raise typer.Exit(code=fail(f"need {data} and {manifest_path}; scripts/prepare_taxi_parquet.py writes them."))
    facts = json.loads(manifest_path.read_text(encoding="utf-8"))
    name = label or f"{facts['file_bytes'] / 1e9:.1f}gb"
    options = _engine_options(compute_engines, query_pods, query_credentials, users)
    _run(
        f"engines-{name}",
        project_root,
        cluster_name,
        output,
        lambda record, target, session: bench.engines(
            record,
            target,
            session=session,
            data=data.resolve(),
            manifest=facts,
            label=name,
            repeats=repeats,
            rounds=rounds,
            query_timeout=query_timeout,
            sample_interval=sample_interval,
            **options,
        ),
        job_timeout_seconds=job_timeout_seconds,
        file_bytes=facts["file_bytes"],
        rows=facts["aggregates"]["rows"],
        repeats=repeats,
        rounds=rounds,
        query_pods=[vars(pod) for pod in options["pods"]],
    )


@app.command("cloud-engines")
def cloud_engines_command(
    provider: str = typer.Option(..., "--provider", help="The deployed stage's cloud: scaleway or ovhcloud."),
    steps: str = typer.Option("40 200", "--steps", help="File counts to load, ascending; the files are the seed's."),
    repeats: str = typer.Option("3", "--repeats", help="Gold builds on each engine: one number, or one per step."),
    seed: Path = typer.Option(..., "--seed", help="The seed file from prepare_taxi_parquet.py."),  # noqa: B008
    bucket: str = typer.Option(..., "--bucket", help="The stage's Bronze bucket."),
    endpoint_url: str = typer.Option(..., "--endpoint-url", help="The provider's S3 endpoint for that bucket."),
    region: str = typer.Option(..., "--region", help="The bucket's region."),
    query_image: str = typer.Option(
        "", "--query-image", help="OpenLakeForge's duckdb-query image, where the cluster can pull it."
    ),
    compute_engines: str = typer.Option("trino polars duckdb", "--compute-engines", help=_COMPUTE_HELP),
    query_pods: str = typer.Option("2Gi/2/1Gi 16Gi/4/20Gi", "--query-pods", help=_PODS_HELP),
    users: str = typer.Option("1 3", "--users", help="Numbers of people asking the dashboard queries at once."),
    rounds: int = typer.Option(5, "--rounds", min=2, help="Times each dashboard query is asked."),
    query_timeout: float = typer.Option(600.0, "--query-timeout-seconds", help="Limit for one query."),
    idle_seconds: int = typer.Option(120, "--idle-seconds", min=0, help="Idle time first, for the hourly rate."),
    sample_interval: float = typer.Option(5.0, "--sample-interval", help="Seconds between memory and CPU samples."),
    job_timeout_seconds: int = typer.Option(86400, "--job-timeout-seconds", help="Limit for one product job."),
    output: str = typer.Option("", "--output", help=_OUTPUT_HELP),
    project_root: str = typer.Option(
        "", "--project-root", help="The project `cloud-cost-project --daily` wrote, deployed; defaults to this one."
    ),
) -> None:
    """Scenarios I and J on a throwaway cloud stage with public data: the query pods hold the stage's storage key."""
    import json

    import olf_bench as bench
    from olf_bench._cost import catalog_for

    if provider not in ("scaleway", "ovhcloud"):
        raise typer.Exit(code=fail("--provider must be scaleway or ovhcloud."))
    counts = [int(value) for value in steps.split()]
    builds = [int(value) for value in repeats.split()]
    if not counts or counts[0] < 1 or counts != sorted(set(counts)):
        raise typer.Exit(code=fail("--steps must be file counts, ascending, each once."))
    if len(builds) not in (1, len(counts)) or min(builds) < 1:
        raise typer.Exit(code=fail("--repeats must be one number, or one per step."))
    if query_pods.split() and not query_image:
        raise typer.Exit(code=fail("--query-image is needed for the queries; --query-pods '' skips them."))
    root = Path(project_root or ".").resolve()
    expected_path = root / "expected.json"
    if not expected_path.is_file():
        raise typer.Exit(code=fail(f"{expected_path} is missing; write the project with cloud-cost-project --daily."))
    entities = [name.split(".", 1)[1] for name in json.loads(expected_path.read_text(encoding="utf-8"))["silver"]]
    options = _engine_options(compute_engines, query_pods, "keyed", users)
    # Taken now: the stage session changes the environment, and the staging script needs the operator's S3 keys.
    environ = dict(os.environ)
    _run(
        f"cloud-engines-{provider}",
        str(root),
        "",
        output,
        lambda record, target, session: bench.cloud_engines(
            record,
            target,
            session=session,
            provider=provider,
            steps=dict(zip(counts, builds * (len(counts) if len(builds) == 1 else 1), strict=True)),
            entities=entities,
            stage=_stager(seed, len(entities), bucket, endpoint_url, region, environ, target.output_dir),
            catalog=catalog_for(provider),
            query_image=query_image,
            rounds=rounds,
            query_timeout=query_timeout,
            idle_seconds=idle_seconds,
            sample_interval=sample_interval,
            **options,
        ),
        provider=provider,
        job_timeout_seconds=job_timeout_seconds,
        steps=counts,
        repeats=builds,
        rounds=rounds,
        query_pods=[vars(pod) for pod in options["pods"]],
    )


@app.command("cloud-day")
def cloud_day_command(
    provider: str = typer.Option(..., "--provider", help="The deployment's cloud: scaleway or ovhcloud."),
    seed: Path = typer.Option(..., "--seed", help="The seed file from prepare_taxi_parquet.py."),  # noqa: B008
    prod_bucket: str = typer.Option(..., "--prod-bucket", help="The PROD stage's Bronze bucket."),
    dev_bucket: str = typer.Option(..., "--dev-bucket", help="The DEV stage's Bronze bucket."),
    endpoint_url: str = typer.Option(..., "--endpoint-url", help="The provider's S3 endpoint for both buckets."),
    region: str = typer.Option(..., "--region", help="The buckets' region."),
    history_files: int = typer.Option(100, "--history-files", min=1, help="PROD's history, in 10 GB files."),
    delta_files: int = typer.Option(5, "--delta-files", min=1, help="The day's delivery, in 10 GB files."),
    dev_files: int = typer.Option(4, "--dev-files", min=1, help="DEV's sample, in 10 GB files."),
    dev_iterations: int = typer.Option(6, "--dev-iterations", min=1, help="DEV full refreshes, from 8h to 16h."),
    bi_interval_seconds: int = typer.Option(300, "--bi-interval-seconds", min=10, help="Between BI query rounds."),
    prod_cron: str = typer.Option("0 1 * * *", "--prod-cron", help="The PROD schedule the project was written with."),
    window_hours: float = typer.Option(24.0, "--window-hours", min=0.5, max=24.0, help="The day, scaled to this."),
    launch_prod: bool = typer.Option(
        False, "--launch-prod", help="Launch the night's PROD run instead of waiting for its schedule."
    ),
    revision: str = typer.Option("", "--revision", help="A ProjectRevision to promote to PROD at 16:30."),
    skip_setup: bool = typer.Option(False, "--skip-setup", help="The history and the sample are already loaded."),
    sample_interval: float = typer.Option(60.0, "--sample-interval", help="Seconds between inventory samples."),
    job_timeout_seconds: int = typer.Option(43200, "--job-timeout-seconds", help="Limit for each run."),
    prices: Path | None = typer.Option(  # noqa: B008
        None, "--prices", help="Price catalog; defaults to prices/<provider>.yaml."
    ),
    output: str = typer.Option("", "--output", help=_OUTPUT_HELP),
    project_root: str = typer.Option(
        "", "--project-root", help="The project `cloud-cost-project --daily` wrote, deployed to DEV and PROD."
    ),
) -> None:
    """Scenario H: a production day on a DEV and a PROD stage, priced, then extrapolated to a month."""
    import json

    import olf_bench as bench
    from olf_bench._cloud_day import DayPlan
    from olf_bench._cost import PriceCatalog, catalog_for

    if provider not in ("scaleway", "ovhcloud"):
        raise typer.Exit(code=fail("--provider must be scaleway or ovhcloud."))
    root = Path(project_root or ".").resolve()
    expected_path = root / "expected.json"
    if not expected_path.is_file():
        raise typer.Exit(code=fail(f"{expected_path} is missing; write the project with cloud-cost-project --daily."))
    entities = len(json.loads(expected_path.read_text(encoding="utf-8"))["silver"])
    catalog = PriceCatalog.load(prices) if prices else catalog_for(provider)
    if catalog.provider != provider:
        raise typer.Exit(code=fail(f"the price catalog is for {catalog.provider}, not {provider}."))
    plan = DayPlan(
        window_seconds=round(window_hours * 3600),
        history_files=history_files,
        delta_files=delta_files,
        dev_files=dev_files,
        dev_iterations=dev_iterations,
        bi_interval_seconds=bi_interval_seconds,
        prod_cron=prod_cron,
        launch_prod=launch_prod,
        revision=revision,
        setup=not skip_setup,
    )
    environ = dict(os.environ)  # the operator's S3 keys, before a session changes anything

    _run(
        f"cloud-day-{provider}",
        str(root),
        "",
        output,
        lambda record, target, _session: bench.cloud_day(
            record,
            target,
            prod_session=_cloud_session(provider, stage="prod"),
            dev_session=_cloud_session(provider, stage="dev"),
            stage_prod=_stager(seed, entities, prod_bucket, endpoint_url, region, environ, target.output_dir / "prod"),
            stage_dev=_stager(seed, entities, dev_bucket, endpoint_url, region, environ, target.output_dir / "dev"),
            catalog=catalog,
            plan=plan,
            sample_interval=sample_interval,
        ),
        provider=provider,
        job_timeout_seconds=job_timeout_seconds,
        **{key: value for key, value in vars(plan).items() if key != "revision"},
    )


def _stager(
    seed: Path, entities: int, bucket: str, endpoint_url: str, region: str, environ: dict, output_dir: Path
) -> Callable[[int], dict]:
    """Drop `copies` seed files in `bucket` with scripts/stage_parquet_corpus.py and return its corpus manifest.

    The script copies only the files the bucket lacks, so a larger count adds a delivery to the files already there.
    """
    import json

    import olf_bench as bench

    script = Path(bench.__file__).resolve().parent.parent / "scripts" / "stage_parquet_corpus.py"

    def stage(copies: int) -> dict:
        manifest = output_dir / f"corpus-{copies}.json"
        argv = ["uv", "run", "--no-project", str(script), "--data", str(seed.resolve()), "--copies", str(copies)]
        argv += ["--entities", str(entities), "--bucket", bucket, "--endpoint-url", endpoint_url]
        argv += ["--region", region, "--output", str(manifest)]
        output_dir.mkdir(parents=True, exist_ok=True)
        with (output_dir / f"stage-{copies}.log").open("w", encoding="utf-8") as log_file:
            done = subprocess.run(argv, env=environ, stdout=log_file, stderr=subprocess.STDOUT, check=False)
        if done.returncode:
            raise bench.BenchError(
                f"staging {copies} files failed ({done.returncode}); see {output_dir}/stage-{copies}.log"
            )
        return dict(json.loads(manifest.read_text(encoding="utf-8")))

    return stage


@app.command("summarize")
def summarize_command(
    results: list[Path] = typer.Argument(..., help="result.json files, in the order to show them."),  # noqa: B008
) -> None:
    """Print a Markdown digest of benchmark results, for a CI job summary or an issue comment."""
    from olf_bench._summary import summarize

    typer.echo(summarize(results))


def _run(
    scenario: str,
    project_root: str,
    cluster_name: str,
    output: str,
    body: Callable[..., None],
    *,
    provider: str = "local",
    job_timeout_seconds: int = 3600,
    sizing: bool = False,
    **parameters: object,
) -> None:
    import olf_bench as bench

    context = deployment_context(
        provider, profile="", namespace="", cluster_name=cluster_name, project_root=project_root
    )
    root = context.paths.repo_root
    output_dir = (
        Path(output)
        if output
        else root / ".tmp" / "bench" / f"{scenario}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
    )
    target = bench.Target(
        project_root=root,
        cluster_name=cluster_name,
        kubeconfig_path=context.paths.kubeconfig_path,
        output_dir=output_dir.resolve(),
        job_timeout_seconds=job_timeout_seconds,
    )
    environment = bench.environment(context.paths.distribution_root)
    environment["parameters"] = {
        "provider": provider,
        "cluster_name": cluster_name,
        "preset": context.topology.preset.value,
        **(bench.deployed_sizing(context.topology) if sizing else {}),
        **parameters,
    }
    record = bench.BenchRecord(scenario, environment=environment)
    session = _session(cluster_name, context.paths.kubeconfig_path) if provider == "local" else _cloud_session(provider)
    try:
        body(record, target, session)
    except Exception as exc:  # noqa: BLE001 - every failure is recorded before the run exits non-zero
        log.error(f"{scenario}: {exc}")
        # A check outside any timed step (an unknown product, say) would otherwise leave the run "ok".
        if record.status == "ok":
            record.fail(scenario, str(exc) or type(exc).__name__)
    finally:
        path = record.write(target.output_dir / "result.json")
        for item in record.measurements:
            seconds = "" if item.seconds is None else f"{item.seconds:>9.1f}s"
            log.info(f"  {item.status:<7} {seconds:>10}  {item.name}")
        log.info(f"Result ({record.status}): {path}")
    if record.status != "ok":
        raise typer.Exit(code=fail(f"benchmark {scenario} did not complete; the result records where it stopped."))


def _session(cluster_name: str, kubeconfig_path: Path):  # noqa: ANN202
    from olf.infra.e2e._runner import prepare_config
    from olf.infra.e2e._shell import E2EConfig

    @contextmanager
    def session(project_root: Path) -> Iterator[E2EConfig]:
        context = deployment_context(
            "local",
            profile="",
            namespace="",
            cluster_name=cluster_name,
            kubeconfig_path=str(kubeconfig_path),
            project_root=str(project_root),
        )
        with applied_runtime_environment(context, env="local") as contract:
            yield prepare_config(
                "local",
                suite="smoke",
                namespace=context.namespace,
                shared_namespace=context.shared_namespace,
                kube_context=contract.kube_context,
                repo_root=context.paths.repo_root,
                distribution_root=context.paths.distribution_root,
                environ=contract,
            )

    return session


def _cloud_session(provider: str, *, stage: str = ""):  # noqa: ANN202
    """A stage of a cloud deployment (the profile's first, by default), reached as `olf infra product run` does."""
    from olf.infra.e2e._runner import configure_kubeconfig, prepare_config, prepare_kube_context
    from olf.infra.e2e._shell import E2EConfig

    @contextmanager
    def session(project_root: Path) -> Iterator[E2EConfig]:
        context = deployment_context(
            provider, profile="", namespace="", cluster_name="", project_root=str(project_root), stage=stage
        )
        with applied_runtime_environment(context, env=provider) as contract:
            cfg = prepare_config(
                provider,
                suite=None,
                namespace=context.namespace,
                shared_namespace=context.shared_namespace,
                kube_context=contract.kube_context,
                repo_root=context.paths.repo_root,
                distribution_root=context.paths.distribution_root,
                environ=contract,
            )
            prepare_kube_context(cfg, configure_kubeconfig(cfg))
            yield cfg

    return session


def main() -> None:
    app()
