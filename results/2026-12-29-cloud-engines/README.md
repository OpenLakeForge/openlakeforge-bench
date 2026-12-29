# 2026-12-29: compute and query engines on Scaleway and OVHcloud

Scenarios I and J on one throwaway cloud stage per provider, at 40 GB (2,153,698,280 rows) and 200 GB (10,768,491,400 rows) of public NYC taxi trips. Scaleway ran on 28 December and OVHcloud on 29 December, both on OpenLakeForge `3268474`.

| | Scaleway | OVHcloud |
| --- | --- | --- |
| Region | nl-ams | GRA11 |
| Nodes | 3 × PRO2-S (8 vCPU, 32 GB each) | 2 × b3-32 (8 vCPU, 32 GB each) |
| List price, VAT excluded | €0.72–0.73/h | €0.47/h |

**This is not a contest between the two clouds.** OVHcloud had two nodes instead of three, because a third does not fit the project's RAM quota. Compare the engines within one cloud.

## Findings

| | Finding |
| --- | --- |
| Gold | **Trino and Polars are close.** Polars is 2–5% slower at 40 GB. At 200 GB it is 11% slower on Scaleway and 4% faster on OVHcloud. |
| Gold | **DuckDB is slower, and much slower on OVHcloud:** 1.2–1.3× Trino's time on Scaleway, 2.4× at 40 GB and 3.0× at 200 GB on OVHcloud. |
| Unexplained | **DuckDB uses little CPU for the time it takes on OVHcloud:** its CPU time is only 8–12% above Trino's there. It may be waiting on object storage, but this run measured no waiting and did not test it. |
| Failure | **With its default settings, DuckDB ran out of memory at 40 GB** (24 GiB limit). Every DuckDB build below ran with its external file cache off, which OpenLakeForge does itself since [#2220](https://github.com/OpenLakeForge/openlakeforge/pull/2220). |
| Dashboards | **Both query engines answer in about 0.2 s or less at the median.** DuckDB is a little faster than Trino on repeated queries, or level with it. |
| Full scans | **No clear winner.** Trino is faster on Scaleway. DuckDB is faster on OVHcloud at 40 GB, and has no result there at 200 GB. |
| Holds | **Every completed check of Gold's totals matched the corpus.** One of the 30 checks after a successful build did not complete (see Limits). |

## Compute: rebuilding Gold

Median of three builds at 40 GB, and mean of two at 200 GB. Memory is the highest peak of any build, for Trino's coordinator or for the dbt pod of the other two. Cost is the whole stage's list price while the build ran.

| Size | Cloud | Engine | Gold | Range | Against Trino | Peak memory | CPU time | Cost |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 40 GB | Scaleway | Trino | 96.8 s | 95.9–97.5 s | 1.00× | 6.9 GiB | 335 s | €0.020 |
| | | Polars | 99.1 s | 97.3–100.4 s | 1.02× | 2.4 GiB | 331 s | €0.022 |
| | | DuckDB | 122.7 s | 120.1–122.7 s | 1.27× | 1.8 GiB | 342 s (one build) | €0.026 |
| 40 GB | OVHcloud | Trino | 117.6 s | 116.2–119.2 s | 1.00× | 6.3 GiB | 295 s | €0.015 |
| | | Polars | 123.1 s | 121.8–126.8 s | 1.05× | 2.5 GiB | 300 s | €0.017 |
| | | DuckDB | 283.9 s | 274.6–286.8 s | 2.41× | 2.3 GiB | 318 s | €0.038 |
| 200 GB | Scaleway | Trino | 384.5 s | 382.8–386.3 s | 1.00× | 10.6 GiB | 1,636 s | €0.078 |
| | | Polars | 428.0 s | 425.8–430.1 s | 1.11× | 8.4 GiB | 1,714 s | €0.088 |
| | | DuckDB | 477.8 s | 474.6–481.1 s | 1.24× | 7.7 GiB | 1,489 s | €0.098 |
| 200 GB | OVHcloud | Trino | 536.1 s | 531.0–541.1 s | 1.00× | 6.7 GiB | 1,375 s | €0.070 |
| | | Polars | 514.5 s | 511.6–517.4 s | 0.96× | 7.9 GiB | 1,488 s | €0.068 |
| | | DuckDB | 1,618.4 s | 1,616.4–1,620.4 s | 3.02× | 7.9 GiB | 1,539 s | €0.211 |

Trino stays up during the Polars and DuckDB builds, so their pod's memory comes on top of its own.

Silver does not depend on the compute engine and was loaded once per size: 673 s at 40 GB and 2,499 s at 200 GB on Scaleway, 680 s and 2,768 s on OVHcloud.

## Queries

DuckDB ran in one pod per person: 2 GiB with 2 threads (the platform's size) or 12 GiB with 4 threads. Trino is the stage's shared coordinator, 16 GB of heap.

**Ten dashboard queries on Gold**, median latency, first run / repeats:

| Size | Cloud | People | Trino | DuckDB 2 GiB | DuckDB 12 GiB |
| --- | --- | ---: | ---: | ---: | ---: |
| 40 GB | Scaleway | 1 | 72 / 70 ms | 73 / 54 ms | failed |
| | | 3 | 81 / 78 ms | 65 / 49 ms | failed |
| 40 GB | OVHcloud | 1 | 140 / 94 ms | 108 / 66 ms | 132 / 72 ms |
| | | 3 | 87 / 82 ms | 107 / 61 ms | not measured |
| 200 GB | Scaleway | 1 | 63 / 57 ms | 62 / 49 ms | 113 / 57 ms |
| | | 3 | 67 / 69 ms | 63 / 45 ms | 66 / 55 ms |
| 200 GB | OVHcloud | 1 | 108 / 80 ms | 171 / 60 ms | not measured |
| | | 3 | 79 / 76 ms | 100 / 69 ms | not measured |

**Three scans of all of Silver by one person**, total time, first run / repeat:

| Size | Cloud | Trino | DuckDB 2 GiB | DuckDB 12 GiB |
| --- | --- | ---: | ---: | ---: |
| 40 GB | Scaleway | 79 / 77 s | 89 / 89 s | failed |
| 40 GB | OVHcloud | 184 / 170 s | 174 / 160 s | 132 / 68 s |
| 200 GB | Scaleway | 367 / 370 s | 462 / 514 s | 420 / 390 s |
| 200 GB | OVHcloud | 1,005 / 947 s | failed | not measured |

The scans peaked at 1.4 GiB in the 2 GiB pod, 7.9–8.0 GiB in the 12 GiB pod, and 6.5–10.6 GiB in Trino. No query failed or ran out of memory in a test that completed.

The platform does not allow this DuckDB setup yet: it refuses the DuckDB query engine on both clouds ([openlakeforge#1630](https://github.com/OpenLakeForge/openlakeforge/issues/1630)). The harness started the pods itself with the stage's own storage key, so these figures cover the engine, not the query gateway, sign-in or per-person access.

## Limits

- **One stage per cloud, two or three builds per engine.** Differences of a few percent, such as Polars against Trino on OVHcloud, may not repeat.
- **The missing OVHcloud results come from the machine driving the test.** It went to sleep during DuckDB's 200 GB scans, which ended with a dropped connection to the cluster. The retry was stopped to cap the cost. The builds and Trino's queries had already finished.
- **The 12 GiB DuckDB pods never all started on Scaleway at 40 GB.** The third pod was not ready after 10 minutes, so no query ran. An earlier try with 16 GiB pods failed the same way.
- **Scaleway's results come from several sessions on the same stage.** At 40 GB, the DuckDB builds were rerun after the out-of-memory failure, and the queries were rerun after a certificate problem in the DuckDB pod. At 200 GB, Trino's queries were rerun after the connection to the cluster dropped, and so were not run right beside DuckDB's.
- **One totals check did not complete:** the one after Trino's second 200 GB build on Scaleway, for the same connection reason.
- **DuckDB's CPU time at 40 GB on Scaleway is from its first build.** The other two builds have too few samples.
- **Answers were compared only in part.** Totals and averages of the full scans were compared to 8 digits. With three people, only the first person's answers were compared with Trino's. Those of the 12 GiB pod on OVHcloud and of DuckDB's 200 GB scans on Scaleway were not compared. The harness has compared every person's answers since [#37](https://github.com/OpenLakeForge/openlakeforge-bench/pull/37).

## How it was run

- **Harness:** commit `3c91b66`, before the last fixes of #37. It turned DuckDB's file cache off with a dbt `on-run-start` hook, `SET enable_external_file_cache = false`.
- **Stage:** the Slim preset with `query.size` and `jobs.size` at `large`. On OVHcloud, `release/node-sizes.yaml` was changed from three nodes to two.
- **Cost:** about €3.70 on Scaleway for about 5 hours, and about €5 on OVHcloud for 10.6 hours, some 5 of them lost while the driving machine slept. Both are estimates from list prices, not invoices. Both stages were deleted afterwards.

| File | Holds |
| --- | --- |
| [scaleway-40.json](scaleway-40.json) | Trino and Polars builds, and DuckDB running out of memory |
| [scaleway-40-duckdb.json](scaleway-40-duckdb.json) | DuckDB builds with the file cache off |
| [scaleway-40-queries.json](scaleway-40-queries.json) | Trino and DuckDB queries |
| [scaleway-200.json](scaleway-200.json) | All builds, and DuckDB queries |
| [scaleway-200-trino-queries.json](scaleway-200-trino-queries.json) | Trino queries |
| [ovhcloud-40.json](ovhcloud-40.json) | All builds, Trino and DuckDB 2 GiB queries |
| [ovhcloud-40-duckdb-12gi.json](ovhcloud-40-duckdb-12gi.json) | DuckDB 12 GiB queries |
| [ovhcloud-200.json](ovhcloud-200.json) | All builds, Trino queries, and DuckDB queries up to the failure |

Several files have the status `failed` because one of their steps did; the steps used here completed, except the DuckDB dashboards at 200 GB on OVHcloud, which finished before their step failed. Home folder paths, IP addresses and cluster names were removed from the copies. The figures are untouched.
