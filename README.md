# openlakeforge-bench

Reproducible measurements of what a local OpenLakeForge deployment costs and
how its data path behaves as volume grows
([OpenLakeForge/openlakeforge#328](https://github.com/OpenLakeForge/openlakeforge/issues/328)).
It reports measurements, failures and ceilings, not targets;
[#329](https://github.com/OpenLakeForge/openlakeforge/issues/329) draws the
conclusions. The harness lives here rather than in the platform repository
because it is occasional tooling, not something every platform change has to
carry.

## Scenarios

| Command | Scenario | Measures |
| --- | --- | --- |
| `footprint [--clean\|--existing]` | A: install and idle | Each `olf infra deploy` phase (skipped with `--existing`, which measures the running deployment), time to the first Trino query, the first product pipeline and its Gold rows, pods per namespace, node storage, and CPU/RAM installed versus after `--settle-seconds` and over `--idle-seconds` |
| `etl --scale N [--delta D]` | B: end-to-end ETL | The CSV fixtures replicated N times through every product job, a no-change rerun, then a reload at N+D replicas: wall clock per run and per layer, cluster CPU/RAM per layer, rows, checksums, Iceberg data files, bytes and snapshots |
| `many-tables --tables N` | C: many tables | A generated project of N tables over `--domains` product jobs, run twice: Floe Jobs started and their pod start and run times, per-layer times, cluster CPU/RAM, every table's rows, files and snapshots against `expected.json` |
| `incremental --project P --product X` | D: incremental loads | An external project installed from its own profile, one product run `--runs` times, then a run killed `--kill-after-seconds` into Bronze and its retry, then a `--full-refresh`: per-run layer times as Silver and Gold grow, rows added per run, key uniqueness, Gold-to-Silver row parity |
| `parquet --data F` | E: large Parquet | One Parquet file of NYC taxi trips, 1 GB and up, through Bronze, Silver and Gold: per-layer time and cluster CPU/RAM, the Floe Job's start, run time and exit code (an OOM kill is a result), the Silver table's rows against the file's footer, and Gold's totals against aggregates computed from the file |
| `cloud-cost --provider P` | F: cloud cost | One priced hour of a Scaleway or OVHcloud stage with one ETL of about 1 TB of Parquet inside it: the hourly rate idle, the hour's cost, and the ETL's cost in total, above idle and per TB, at list prices from `prices/<provider>.yaml`, with per-layer times and the same Silver and Gold checks as E |
| `cloud-ladder --provider P` | G: how far it scales | Scenario F's ETL on one deployed stage at growing corpus sizes (40 GB, 200 GB, 1 TB, 2 TB, 4 TB, 8 TB by default) until a step fails: per size the ETL time, TB per hour, cost and per-TB cost, the Silver and Gold checks, and the ceiling, measured (the failed step and its cause) or predicted (the next step extrapolated past `--max-step-hours`) |
| `cloud-day --provider P` | H: a production day | A DEV and a PROD stage for 24 hours: the night's incremental delivery loaded by the PROD schedule, ten dashboard queries every 5 minutes from 7:00 to 17:00, DEV full refreshes, a promotion; the day's cost, BI latencies, and the month extrapolated with storage growth and snapshot retention |
| `engines --data F` | I and J: compute and query engines, on kind | Gold alone rebuilt on Trino, Polars and DuckDB over the same Silver, then the same queries on Trino and on DuckDB query pods |
| `cloud-engines --provider P` | I and J on a cloud stage | The same at growing corpus sizes on Scaleway or OVHcloud, with each build's cost |

Every product run also records `silver_breakdown`: for each Floe Kubernetes Job
of the run (read from the Kubernetes API right after the run, before the 3600 s
TTL deletes it), the Job, pod and container timestamps and the Silver step split
into step start to Job created, Job created to pod scheduled, scheduled to
container started, container run, container finished to Job complete, and Job
complete to step end (Dagster polling, log and report reading, event writing).
Kubernetes timestamps have 1 s resolution, so each segment is good to about
+/-1 s; a Job or pod that is gone is recorded as null. `summary` prints it.

Scenarios A and B launch product jobs in dependency order, each product after
the products whose tables it reads. Scenario A's `first_pipeline` is therefore
the first product in that order, the one that reads no other product's tables,
and not the default product: do not compare it with older results of another
product (the product id is in the measurement).

Scenario B also records `pod_peaks` for each product run, to measure the job
sizes (`spec.jobs.size`). A job has up to three kinds of pod, all labelled
`dagster/run-id`: the Floe Job (`floe`, label `app: floe-runner`); the dbt
step's pod (`dbt`: on compute engines other than Trino, the pod of the op named
`<product>_dbt_gold_assets`); and every other pod (`run`): the run pod (dlt, and
dbt on Trino) and, on other engines, the pod of every other step, each labelled
`dagster/op`. For each part the run had, the result holds the peak memory in
bytes (the working set: `memory.current` less `inactive_file`), the peak CPU in
cores, the memory request and limit from the pod spec, the pod's duration in
seconds, and whether a container ended `OOMKilled`. When a part ran several
pods, the figures are those of the pod with the highest memory peak, with the
pod count in `pods` and `oom_killed` true if any pod was killed. The harness
lists the job pods and reads their cgroups every `--sample-interval` seconds (2
by default), so a pod that lives for less than that can be missed: its peaks are
null, never zero.
`summarize` prints them as one table of job, part, peak memory, limit, peak
CPU and OOMKilled. `pod_peaks_samples` counts the samples taken since the
previous run was recorded, how many failed and the last error; a failed sample
means the peaks may be too low, and `summarize` says so. A sample that works but
finds no cgroup for a running pod is not counted. The cgroup reading assumes
cgroup v2, which kind uses on the GitHub runner. Scenarios A and B also record
`jobs_size` and `compute_engine` in the result's `environment.parameters`, as
the deployed profile resolves them (`small` and `trino` when it sets neither); a
field the measured checkout's olf does not know is null.

Every product run also records `postgres`: the deltas, over the run, of the
metadata PostgreSQL's `pg_stat_wal`, the stage's Dagster database in
`pg_stat_database` and the container's cgroup v2 `cpu.stat`, `cpu.pressure` and
`io.pressure`, read with `kubectl exec` into `statefulset/postgresql` of the
platform namespace, and derived commits/s, WAL fsyncs/s, mean fsync time, CPU
cores used and the share of the run spent in CPU pressure, I/O pressure and
throttling. WAL and block times are null unless the server has
`track_wal_io_timing` and `track_io_timing` on; the harness does not switch
them on. A reading that fails is recorded as `postgres.error`, never as a
failed run. `summary` prints it.

Each run writes `result.json`, plus one log per `olf` subprocess, under
`--output` (default `<project-root>/.tmp/bench/<scenario>-<UTC time>`). A step
that fails is recorded with its elapsed time and error, the result's `status`
becomes `failed`, and the command exits 1: a stopped run never reads as a
fast one.

## Run

The harness measures the OpenLakeForge checkout it runs in. Run it on that
checkout's own `olf` environment, so the code measured is exactly the code
deployed:

```bash
cd ~/src/openlakeforge
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench footprint --clean
```

```bash
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench etl --scale 100 --delta 10
```

```bash
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench etl --scale 10000 --delta 1000
```

The harness needs nothing beyond what `olf` already installs, which is why it
runs from `PYTHONPATH` instead of `uv run --with`: an overlay would install a
second `olf` over the checkout's. Hardware: the
[local installation sizing](https://github.com/OpenLakeForge/openlakeforge/blob/main/docs/guides/local-installation.md#hardware)
(4 CPUs, 16 GB of memory for Docker); the Slim preset on three kind nodes held
about 20 GB of images, so leave at least 40 GB of disk free.

Scenario D measures a project outside this checkout, such as
[acme-lakehouse](https://github.com/OpenLakeForge/acme-lakehouse), on a
cluster of its own: it installs the platform from that project's
`openlakeforge.yaml`, then binds the stage's sources before the artifacts
phase activates them. Each binding value comes from the variable the loader
itself reads, `SOURCES__<SOURCE>__<KEY>`; the result names the ConfigMaps and
Secrets it applied, never their values.

```bash
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench incremental \
  --project ~/src/acme-lakehouse --product rna_catalog --runs 5 --rows-per-run 100000 \
  --gold-mirror mart_sequence_index=sequences --live-check food_quality
```

Every run must add exactly `--rows-per-run` rows to each Silver entity that
reads an incremental resource, and keep its primary key unique. Each
`--gold-mirror` Gold table must hold as many rows as its Silver table. The killed run
must add nothing. Its retry may add one slice or two, because a kill after dlt
committed its load leaves that slice in Bronze. A Bronze full refresh carries
both run tags `olf infra product run --full-refresh bronze` sets, so Floe
rebuilds Silver from the new extract: with a bounded cursor, Silver then holds
the first slice alone, and Gold still mirrors it. A `--live-check` product
runs once against its live source, untimed, and its outcome is recorded
without failing the run. Run it on a stage that has never run the product.

Scenario C measures what each table costs (Floe Jobs, catalog calls,
memory) on a project that no external service can slow down or break.
`many-tables-project` writes one:

```bash
uv run --locked python -m olf_bench many-tables-project --tables 100 --domains 4 --rows 1000 --output .tmp/many-tables
```

| Generated | Per domain |
| --- | --- |
| A CSV source `feed_NN`, loaded by the platform's CSV loader (`libs.bronze_csv`) | one |
| Silver tables `tNNN`: an `id` key and 3 to 10 seeded columns of the reference contracts' types | `--tables / --domains` |
| A Gold product `profile_NN` whose `mart_<product>_table_rows` counts every Silver table of the domain, and its Dagster job | one |

The project has a DEV-only Slim profile, like the reference installation.
`expected.json` records each table's rows, columns and CSV SHA-256, and each
Gold table's row count. The same arguments always write byte-identical files;
`--seed` (default 328) changes the data.

```bash
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench many-tables --tables 100
```

`many-tables` generates that project under `--output`, installs the platform
from its profile (`--existing` deploys onto a running DEV-only Slim platform
instead), and runs every product job `--runs` times (default 2: one cold run,
one repeat). Each run records the Dagster run and its layer split, and every
Floe Kubernetes Job it started: the seconds from pod creation to container
start, and the container's run time. After each run, every Silver table must
hold the generated rows and every `mart_<product>_table_rows` must list its domain's
tables with their row counts; the time Trino took to read each table's rows
and metadata is recorded with its data files and snapshots.

`python -m olf_bench summarize <result.json>...` prints a Markdown table of one
or more results: every step's status and time, the Dagster run time and
per-layer split of each product job, peak cluster memory, and the first line of
any error.

## Scenario E: a large Parquet file

The reference products load CSV. Real sources often hand over one large Parquet file, which has no text to parse and
stresses other paths: a loader's per-file memory, Floe's read of a file bigger than its chunk, row groups and
compression. `scripts/prepare_taxi_parquet.py` builds the input from the
[NYC TLC yellow-taxi trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), which are public and
need no account: it downloads months until their rows reach `--size-gb` and writes them as ONE Parquet file, with
twelve columns renamed and cast to fixed types. A month is about 50 MB and 3 million trips, so 1 GB is 16 months and
about 54 million rows. Past 24 months of data (about 1.2 GB) the months repeat: the rows are real, but the file then
holds each trip more than once, and the manifest says how many passes it took. Run it outside the OpenLakeForge
environment, which has no pyarrow:

```bash
uv run --no-project scripts/prepare_taxi_parquet.py --size-gb 1 --output .tmp/taxi/trips.parquet
```

It writes `trips.json` beside the file: the row count, size, SHA-256, row groups and the aggregates (total amount and
distance, and trips and amount per payment type) that Gold must reproduce. They are computed from the file while it
is written, never from the platform.

```bash
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench parquet --data .tmp/taxi/trips.parquet
```

`parquet-project` writes the project without running it. It has one Parquet source whose loader uploads the file as it
is (the row count comes from the footer), one Floe contract with every column nullable so that no row is rejected, and
one Gold product with two marts. The file ships in the project-code image, as scenario B ships its CSV fixtures. After
each run, Silver must hold exactly the footer's rows, Gold's trip counts must match exactly, and its sums must match to
a relative 1e-9 (Trino and the script add doubles in different orders). A gap is a failure, never a tolerance. Silver
has no content checksum here: at tens of millions of rows the sums are the content check.

## Scenario F: what an hour and a 1 TB ETL cost on Scaleway and OVHcloud

Scenario F prices a cloud deployment instead of timing a local one. Run it once per provider, on the same corpus
and the same harness commit, and compare. It does not deploy anything: the operator deploys, the harness measures.

**What it measures.** For `--window-seconds` (default 3600): `--idle-before-seconds` (600) of nothing, which gives
the platform's hourly rate idle; the product job once over the corpus; Silver's rows and Gold's totals checked
against the corpus; idle until the hour ends. An ETL longer than the hour extends the window and the result says by
how much. Every `--sample-interval` (15 s) the harness reads what the provider bills for from Kubernetes (nodes by
`node.kubernetes.io/instance-type`, PersistentVolumes by storage class, LoadBalancer Services) and node usage from
`kubectl top nodes` when metrics-server answers. `_cost` prices each reading with `prices/<provider>.yaml` and
prorates it to the second; object storage is priced from the corpus bytes, then the corpus plus Silver's Iceberg
bytes. The `cost` fact holds:

| Field | Meaning |
| --- | --- |
| `hourly_idle.mean_per_hour` | Price of one hour of the platform with nothing running: the floor a team pays to keep it up |
| `window.total` | Price of the whole window, ETL included |
| `etl.total` | Price of the platform while the ETL ran: what one ETL run costs on a platform that runs nothing else |
| `etl.above_idle` | `etl.total` minus the idle rate over the same time: what the run adds to a platform that is up anyway (0 on a fixed node pool) |
| `etl.per_tb` | `etl.total` per TB (10^12 bytes) of Parquet loaded |

The harness reads the inventory before the idle period and stops if anything is unpriced, before the hour is paid
for. List prices are VAT excluded and prorated, while providers bill by the hour or the minute. The invoice is the
reference: compare the provider's billing for the day with `window.total` plus the deploy and staging time, and
record the gap in the results README.

**The corpus.** About 1 TB of real NYC taxi trips as 100 files of about 10 GB: one seed file from
`prepare_taxi_parquet.py --size-gb 10` (about 540 million rows; past 24 months the months repeat), copied
server-side by the object store into the stage's Bronze bucket until it reaches `--target-tb`. The files are dealt
round-robin over `--entities` Silver entities (default 4, `trips_00` to `trips_03`, 25 files each): Floe runs a
domain's entities in parallel, up to 4, but one entity's files one after another. Bronze
checks the drop against a delivery manifest per entity and reads no data, so the ETL is Silver (Floe writing Iceberg)
and Gold (dbt on Trino over every entity). Because every file is the same seed, Gold's totals are the seed's
multiplied by the file count, exactly; sums are compared to a relative 1e-6.

**Before the first run.** The laptop sizing stops a 1 TB load, so the operator's profile sets the large sizes. They
need an OpenLakeForge with `spec.jobs.size` and the single-node `medium`/`large` Trino sizes:

```yaml
spec:
  query: {size: large}
  jobs: {size: large}
```

| Limit | `small` (laptop, the default) | `large` | Where |
| --- | --- | --- | --- |
| Floe Job deadline | 1 h | 18 h | `release/job-sizes.yaml` |
| Floe Job memory (request / limit) | 1 GiB / 6 GiB | 16 GiB / 24 GiB | same file |
| Dagster run limit | 4 h | 24 h | same file |
| Run pods: dlt, dbt (request / limit) | 512Mi / 2Gi | 2Gi / 8Gi | same file |
| Trino coordinator, no workers | 2G heap, 4Gi | 16G heap, 22Gi, 11 GB per query | `release/query-sizes.yaml` |

Two limits no size changes:

| Limit | Effect at 1 TB |
| --- | --- |
| 4 entities in parallel in one domain's Floe Job | 250 GB per entity, read file after file. Floe reads 1 million rows at a time |
| No ephemeral-storage request on the Floe Job (dagster-floe has no field for it) | Floe downloads each file to a temp dir and spills its accepted chunks there until the file ends, four entities at once, on the root disk of the node that runs the Job. With 10 GB files that passed 130 GB and the Job was evicted, on Kapsule's 20 GB default root and on a 150 GB one (OpenLakeForge/openlakeforge#1830). 1 GB files (`--size-gb 1`) load on both clouds: use them, and ten times the file counts |

The large sizes request about 20 GiB and 4 CPUs for Trino and 16 GiB and 4 CPUs for the Floe Job, beside the rest of
the stack, so the default pools (2 × DEV1-XL, 2 × b3-16) are too small. The node pool is fixed, with no autoscaling,
and OpenLakeForge sizes it from `query.size` (`release/node-sizes.yaml`): at `large`, 3 × PRO2-S on Scaleway and
3 × b3-32 on OVHcloud. Both types are priced in `prices/`. Three b3-32 need 96 GB of RAM, past the 90 GB a standard
OVHcloud project may use in GRA11, and the foundation fails with `InsufficientRAMQuota`: the live OVHcloud runs used
2 × b3-32, so their capacity is two thirds of Scaleway's.

Calibrate before paying for a terabyte: run the same commands with `--copies 4` (40 GB, one file per entity),
then `--copies 20`, and read `etl.seconds` per TB. If it extrapolates past the large limits, stop and say so.

**Run it**, per provider, from WSL with the provider's credentials in the environment:

```bash
# 1. The seed, once (outside the OpenLakeForge environment, which has no pyarrow)
uv run --no-project scripts/prepare_taxi_parquet.py --size-gb 10 --output .tmp/taxi/seed.parquet

# 2. Deploy the stage with the operator's cloud profile (query and jobs at `large`), as for any live test
#    (olf infra state init, deploy); the node pool follows query.size. A type missing from prices/ stops the run
#    before the ETL.

# 3. Drop the corpus into the stage's Bronze bucket (<profile name>-dev-bronze), with the provider's S3 keys
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... uv run --no-project scripts/stage_parquet_corpus.py \
  --data .tmp/taxi/seed.parquet --target-tb 1 --entities 4 \
  --bucket <bronze bucket> --endpoint-url https://s3.nl-ams.scw.cloud --region nl-ams \
  --output .tmp/corpus/scaleway.json

# 4. Write the project around the corpus and the operator's profile, then deploy its artifacts
#    (build and push the project image to the registry the profile names first)
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench cloud-cost-project \
  --corpus .tmp/corpus/scaleway.json --profile ~/olf-scw-ams/openlakeforge.yaml --output ~/olf-cost-scw
uv run --project tools/olf --locked olf infra deploy --phase artifacts --project-root ~/olf-cost-scw

# 5. The priced hour
#    The ETL may outlast the priced hour; wait for it up to the large Dagster run limit.
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench cloud-cost \
  --provider scaleway --project-root ~/olf-cost-scw --job-timeout-seconds 86400

# 6. Empty the bucket, destroy, and the next day compare the invoice with the result
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... uv run --no-project scripts/stage_parquet_corpus.py --delete \
  --bucket <bronze bucket> --endpoint-url https://s3.nl-ams.scw.cloud --region nl-ams
```

For OVHcloud, the endpoint is `https://s3.gra.io.cloud.ovh.net` and the region `gra`. The operator's key must be able
to write the stage's Bronze bucket: on OVHcloud a bucket is private to its creator, so use the stage's own S3 key
(the Secret named by `OPENLAKEFORGE_STORAGE_CREDENTIALS_SECRET_NAME`) or grant the operator user that bucket.
`python -m olf_bench summarize result.json...` prints both providers' costs side by side.

**Prices.** `prices/<provider>.yaml` lists the list prices the harness uses, each with its source page and the date
it was read. Re-read them before a run and update `read_on`; a node type the cluster runs that the file lacks stops
the run before it starts.

## Scenario G: how far one cloud stage scales

Scenario F prices one ETL of one size. Scenario G finds the largest corpus a stage loads: the ladder the GitHub and
laptop runs stopped at a few GB, continued on Scaleway or OVHcloud from 40 GB until a step breaks. It runs on the
stage and project scenario F deployed (the same profile at the `large` sizes, the same node pool), so do F's
"Before the first run" and steps 1 to 4 first, with one change: stage the first ladder size in step 3 (`--copies 4`
instead of `--target-tb 1`). The staging script only adds files and refuses a bucket that holds more than it was
asked for, so a bucket left at a larger size must be emptied first (`stage_parquet_corpus.py --delete`). It does
not deploy anything.

**What it measures.** `--idle-seconds` (300) of nothing first, for the hourly rate idle. Then, for each file count in
`--steps` (default `4 20 100 200 400 800`, 10 GB a file, so 40 GB to 8 TB; with the 1 GB files the eviction above
calls for, `40 200 1000 2000 4000 8000`):

1. the Bronze bucket is re-staged at that many files with `scripts/stage_parquet_corpus.py`, which adds the missing
   files server-side and rewrites the delivery manifests. Its log is `stage-<files>.log` beside the result;
2. the product job runs once over the whole corpus, with each layer's time, cluster CPU/RAM and Floe Jobs;
3. Silver's rows and Gold's totals are checked against the corpus, as in F;
4. the ETL is priced at list prices: in total, above idle and per TB.

Silver writes `overwrite` and Gold builds tables, so every step reloads the whole corpus at its size; the project and
its image are the same at every step. The `ladder` fact lists each size that loaded with its TB per hour and cost,
then the ceiling:

| Ceiling | Meaning |
| --- | --- |
| `failed` | A step failed: an OOM kill, a Floe or Dagster deadline, a Trino memory limit or a wrong total. The step and its error are recorded, the size before it is the largest that loaded, and the command exits 1 |
| `predicted` | The next step, extrapolated from the last one's time per file, would pass `--max-step-hours` (default 18, the `large` Floe Job deadline). It is not run, so it is not paid for |
| `not_reached` | Every step loaded. Add larger steps |
| `interrupted` | Staging a step failed, or its corpus did not match the project: an operator error, not a ceiling. The sizes before it are kept and the command exits 1 |

**Cost.** Each step costs its ETL time at the pool's rate, so the ladder costs about what its largest step costs,
twice. Storage adds up: overwrite keeps the previous Silver files until their snapshots expire, so a full ladder to
8 TB holds up to about 23 TB (8 in Bronze, about 15 in Silver), about 12 EUR a day on Scaleway and 5 on OVHcloud at
the catalog's object storage price. Run it in one session and empty the bucket and destroy the stage the same day.

```bash
# After scenario F's steps 1 to 4, step 3 at --copies 4: the seed, the stage, the project deployed.
# The S3 keys are for staging.
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench cloud-ladder \
  --provider scaleway --project-root ~/olf-cost-scw --seed .tmp/taxi/seed.parquet \
  --bucket <bronze bucket> --endpoint-url https://s3.nl-ams.scw.cloud --region nl-ams
```

The staging script runs with `uv run --no-project`, so `uv` must be on the PATH. Empty the bucket with
`stage_parquet_corpus.py --delete` before destroying, as in F.

## Scenario H: a production day, and what a month costs

Scenarios F and G price one ETL. Scenario H prices a working day of a deployment with a DEV and a PROD stage, then
extrapolates it to a month: what a team running OpenLakeForge in production on Scaleway or OVHcloud would pay.

**The project.** `cloud-cost-project --daily` writes scenario F's project as a source delivered a little more every
day: each Bronze resource is incremental, Silver reads only the files it has not loaded yet and appends them, and
Gold aggregates Silver once into `fct_trips_by_day_zone`, which the dashboard marts (`mart_trip_totals`,
`mart_trips_by_payment`, `mart_trips_by_day`, `mart_trips_by_zone`) read. Its PROD schedule runs at `--prod-cron`
(default `0 1 * * *`, UTC) and is on from the first deploy, so the night's load is the platform's own scheduled run.

**The deployment.** The operator's profile enables `dev` and `prod`. On Scaleway and OVHcloud both stages share one
cluster and one Trino, sized for the larger stage, with a Bronze bucket each (`<name>-dev-bronze`,
`<name>-prod-bronze`). Deploy the project to both stages before the run.

**The day.** With setup (the default), the harness first loads `--history-files` (100, 1 TB) into PROD and
`--dev-files` (4, 40 GB) into DEV; that is priced apart as `setup_cost`. The priced day then starts one hour before
the PROD schedule fires:

| Hour | PROD | DEV |
| --- | --- | --- |
| 0:30 | `--delta-files` (5, 50 GB) land in the PROD Bronze bucket | |
| 1:00 | the schedule's run loads them: Silver appends, Gold rebuilds; the harness follows it and checks the tables | |
| 7:00 to 17:00 | ten dashboard queries on the Gold marts every `--bi-interval-seconds` (300), each timed | |
| 8:00 to 16:00 | | `--dev-iterations` (6) full refreshes of the sample, as a developer iterates on a contract |
| 16:30 | `--revision`, when given, is promoted: `olf infra project deploy --stage prod --revision` | |

An event that fails is recorded, failed, and the day goes on, as production would; one that overruns delays the
next, and the delay is recorded as `late_seconds`. BI latencies include the `kubectl exec` into the Trino
coordinator, so they are an upper bound on what a BI tool on a Trino connection sees.

**What it records.** `day_cost` (the 24 hours at list prices, by item, peak nodes and CPU used), `bi` (queries,
failures, p50 and p95 latency, overall and per query), each event's run with its layer times, and `month`:

- compute: everything the day priced except object storage (nodes, control plane, volumes, load balancers bill
  whether busy or not) at its hourly rate, for the catalog's `hours_per_month` (730);
- object storage: what both stages hold now, plus PROD growing by one delivery a day in Bronze and Silver for 30
  days (averaged over the month), plus the DEV Silver copies that full refreshes leave in snapshots: OpenLakeForge
  expires a snapshot only past 7 days and outside the newest 10, so a week of iterations on 5 working days is kept.

`--window-hours` scales the whole day down, for a rehearsal: a schedule cannot be compressed, so a shorter window
needs `--launch-prod`, and the harness launches the night's run itself.

**Cost.** A day is the pool's rate for 24 hours, about 21 EUR on Scaleway and 15 on OVHcloud with scenario F's pool,
plus the setup's 1 TB load. Start the command at least an hour before the schedule fires (it waits for the window and
records the wait). Empty both buckets and destroy the stages the same day.

```bash
# The seed as in scenario F. A profile with dev and prod enabled, deployed; then the project, written and deployed
# to both stages (build and push the project image first).
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench cloud-cost-project \
  --corpus <corpus manifest from staging 4 files> --profile ~/olf-cost-scw/openlakeforge.yaml \
  --output ~/olf-day-scw --daily
# The day. The S3 keys are for staging.
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench cloud-day \
  --provider scaleway --project-root ~/olf-day-scw --seed .tmp/taxi/seed.parquet \
  --prod-bucket <name>-prod-bronze --dev-bucket <name>-dev-bronze \
  --endpoint-url https://s3.nl-ams.scw.cloud --region nl-ams
```

## Scenarios I and J: compute and query engines

**I, compute.** Silver takes most of an ETL's time and does not depend on `spec.compute.engine`, so it is loaded once
per corpus size. Then, for each engine of `--compute-engines` (`trino polars duckdb`), the stage's artifacts are
deployed with that engine and the Gold models alone are rebuilt `--repeats` times. The project is scenario H's Gold:
one fact table over every Silver row and four marts built from it. Each build records its Gold time, the peak memory
of where Gold computes (Trino's coordinator, or the dbt step's own pod), its CPU with the run pod's added, whether a container was OOM-killed
and, on a cloud, the platform's list price while it ran, without object storage, which every engine shares. Its totals are checked against the corpus. An engine that
fails is a result: its error is recorded and the next one runs.

**J, queries.** Scenario H's ten dashboard queries, `--rounds` times each for every number of `--users`, then three
scans of all of Silver, twice, by one person. Trino is the stage's coordinator. DuckDB is one pod per person of
OpenLakeForge's own `duckdb-query` image, started by the harness, at each `--query-pods` size
(`<memory>/<threads>/<spill>`; `2Gi/2/1Gi` is the platform's). Both are asked from the same container, so their
latencies compare. A DuckDB latency includes attaching the catalog again, as the query gateway does for each query.
The result keeps first and repeated latencies apart, and names the queries whose answer differs from Trino's.

**Why the harness starts the pods.** The platform refuses `spec.query.engine: duckdb` on Scaleway and OVHcloud: it
treats their stores as having no STS, so Polaris has no credential to vend to a person's pod
(OpenLakeForge/openlakeforge#1630). There the pods run with `keyed` credentials, the stage's own storage key, which
lets each pod read every table. That is acceptable only for a measurement: use a throwaway stage with public data. It
measures the engine, not the query gateway, sign-in or per-person access. On kind both ways are measured.

**Limits.** Trino's memory and CPU are its whole coordinator's, idle use included, while an in-pod engine's are its
own pod's. Memory is sampled, so a shorter peak is missed. The queries read the Gold tables the last compute engine
wrote. `start_seconds` runs from the pod's creation to its first answer, and the first pod's may include the image pull.

```bash
# On kind: the file, then both comparisons. This installs the platform on the kind cluster `--cluster-name` names.
uv run --no-project scripts/prepare_taxi_parquet.py --size-gb 1 --output .tmp/taxi/trips.parquet
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench engines \
  --data .tmp/taxi/trips.parquet

# On a cloud: scenario F's steps 1 to 4, with a 1 GB seed, step 3 at --copies 40 and step 4 with --daily.
# The S3 keys are for staging.
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
PYTHONPATH=~/src/openlakeforge-bench uv run --project tools/olf --locked python -m olf_bench cloud-engines \
  --provider scaleway --project-root ~/olf-cost-scw --seed .tmp/taxi/seed.parquet --steps "40 200" \
  --query-image <registry>/duckdb-query:<tag> \
  --bucket <bronze bucket> --endpoint-url https://s3.nl-ams.scw.cloud --region nl-ams
```

The project's `openlakeforge.yaml` is rewritten with each engine. Empty the bucket and destroy the stage afterwards,
as in scenario F.

## Run on GitHub

The [benchmark workflow](.github/workflows/benchmark.yml) runs scenarios A and
B on one GitHub-hosted runner (4 vCPU, 16 GB, cgroup v2), the host the
platform's local sizing is written for, and scenarios C, D, E, and I with J
on one runner each. Start it from the Actions tab, or:

```bash
gh workflow run benchmark.yml -R OpenLakeForge/openlakeforge-bench -f openlakeforge_ref=main -f etl_scales="100 10000"
```

| Input | Default | Meaning |
| --- | --- | --- |
| `openlakeforge_ref` | `main` | OpenLakeForge branch, tag or commit to measure |
| `openlakeforge_patch` | empty | A file in `patches/` applied to the OpenLakeForge checkout before it is measured, to measure a candidate fix without a branch in OpenLakeForge; pin `openlakeforge_ref` to the commit the patch was made against |
| `jobs_size` | `small` | `spec.jobs.size` of the deployed profile (`small`, `medium` or `large`), for scenarios A and B. `small` leaves the profile as it is |
| `compute_engine` | `trino` | `spec.compute.engine` of the deployed profile (`trino`, `polars`, `duckdb` or `spark`), for scenarios A and B. `trino` leaves the profile as it is. Any other engine runs every step of a product job in its own pod |
| `etl_scales` | `100 10000` | Fixture replica counts for scenario B, run in order; each reloads at +10%. Empty skips scenario B |
| `idle_seconds` | `300` | Scenario A's steady-state window |
| `footprint_and_etl` | `true` | Run scenarios A and B |
| `many_tables` | `100` | Table counts for scenario C, run in order on one cluster; `none` skips scenario C (the API turns an empty value into the default) |
| `many_tables_domains` | `4` | Domains, and product jobs, each scenario C count is spread over. Keep a domain's share at about 50 tables or fewer: every product's `mart_<product>_table_rows` reads all of its domain's tables in one query, and at 75 tables Trino refuses it (`QUERY_HAS_TOO_MANY_STAGES`, 152 stages against its default maximum of 150) |
| `parquet_sizes` | empty | Sizes in GB of the Parquet file scenario E loads, run in order on one cluster, such as `"1 2.5"`; empty skips scenario E. Each size is built on the runner from the NYC taxi records |
| `parquet_compression` | `snappy` | Compression of that file: `snappy`, `zstd`, `gzip` or `none` |
| `engines_size` | empty | Size in GB of the Parquet file scenarios I and J compare the engines on, such as `1`; empty skips them |
| `incremental_project` | empty | Project scenario D installs and loads, such as `OpenLakeForge/acme-lakehouse`; empty skips scenario D |
| `incremental_project_ref` | `main` | Its branch, tag or commit |
| `incremental_runs` | `5` | Scenario D's incremental runs of `rna_catalog` |

Scenario D binds acme's sources: RNAcentral's public database, and the Open
Food Facts staging API for the `food_quality` live check. RNAcentral publishes
its read-only login, but the workflow still reads it from the repository
secrets `RNACENTRAL_USERNAME` and `RNACENTRAL_PASSWORD`, like any credential.

The job frees disk, installs Slim through scenario A, then runs scenario B at
each scale on the same cluster. A failed scale is recorded and the next still
runs. The run page shows the `summarize` table, and the `benchmark-<run id>`
artifact keeps every `result.json` and `olf` log for 90 days, plus kind
diagnostics when a step failed. One run takes one to three hours of runner
time, so the workflow only starts by hand.

## How the numbers are taken

| Quantity | Source |
| --- | --- |
| Phase times | `olf infra deploy --phase foundation\|prefetch\|platform\|artifacts`, each a timed subprocess |
| CPU and memory | `docker stats` of the kind node containers, summed and sampled every `--sample-interval` seconds; this includes the kubelet, containerd and control plane, as the host pays them |
| Storage | `du` of `/var/lib/containerd` and `/var/local-path-provisioner` inside every node; kind keeps a copy of each image per node |
| Layer times | Dagster step stats: `<source>_bronze_resources` is Bronze, `<product>_dbt_gold_assets` is Gold, and the Floe domain steps are Silver. A layer's time is its wall-clock span |
| Validity | Silver rows must equal the generated rows per entity, every Gold table must have rows, and a no-change rerun must reproduce every table's checksum |

The ETL dataset is deterministic. Replica 0 is the fixture itself. Replica `r`
suffixes every primary-key value, and every column named after a primary key
(keys come from the Floe contracts), with `-R<r>`. Each replica is therefore a
disjoint copy whose references resolve. The same scale always produces
byte-identical files, and their SHA-256 is recorded.

`result.json` records the commit, the files modified in the checkout, the
component-catalog SHA-256, host CPUs, memory, kernel and cgroup version, the
Docker version, and any kind-config or image override in effect.

## Results

| Date | Host | Summary |
| --- | --- | --- |
| 2026-12-29 | Cloud stages on Scaleway and OVHcloud: I and J, Trino, Polars and DuckDB at 40 and 200 GB | [results/2026-12-29-cloud-engines](results/2026-12-29-cloud-engines/README.md) |
| 2026-11-08 | GitHub-hosted runner, 4 vCPU, 15.6 GiB, cgroup v2: A, B at ×100, ×10,000 and ×30,000, and C at 100 tables, after the Trino and dlt changes | [results/2026-11-08-main](results/2026-11-08-main/README.md) |
| 2026-10-30 | GitHub-hosted runner: scenario C, 100 and 300 tables | [results/2026-10-30-many-tables](results/2026-10-30-many-tables/README.md) |
| 2026-10-30 | GitHub-hosted runner, 4 vCPU, 15.6 GiB, cgroup v2 (reference) | [results/2026-10-30-github-runner](results/2026-10-30-github-runner/README.md) |
| 2026-10-29 | Cloud VM, 4 vCPU, 15.7 GiB, cgroup v1, with workarounds | [results/2026-10-29-cloud-vm](results/2026-10-29-cloud-vm/README.md) |

## Known limits of the method

- Every Silver entity in the reference project uses `incremental_mode: none`
  with `overwrite`, so the delta step is a full reload at a larger size, not
  an incremental merge.
- Scenario E's data is the NYC TLC trip records, not a seeded fixture. Past 24 months of data (about 1.2 GB) the months repeat, so a larger file holds each trip more than once. Its Silver contract has no primary key, and Silver has no content checksum, only row counts and Gold's sums.
- A layer's CPU and memory (`cluster_usage`) are cluster totals per window: its
  peak includes everything else the cluster did at the same time. Scenario B's
  `pod_peaks` are per pod; the other scenarios record no per-pod figures.
- Scenario D covers one kill-and-retry case, a run terminated during Bronze.
  Platform restarts and the other failure cases (OpenLakeForge/openlakeforge#343,
  #533 and #53) are not covered yet.
- Scenario D reads RNAcentral's shared public database, so its Bronze times
  include that service's latency and load.

## Development

```bash
uv sync --locked --python 3.12
uv run --locked ruff check .
uv run --locked mypy
uv run --locked pytest
```

CI runs these against the OpenLakeForge commit `pyproject.toml` pins. The
harness imports `olf` internals (deploy contexts, the e2e Trino and Dagster
helpers), so moving that pin is the way to notice when a platform change
breaks the harness. `tests/fixtures/project` is the descriptor, Floe-contract
and CSV subset of the reference project at that same commit.
