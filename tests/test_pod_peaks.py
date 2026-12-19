"""Per-pod peaks from canned `kubectl get pods` and `docker exec` output."""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from olf_bench._pod_peaks import PodPeaks
from olf_bench._summary import summarize

GIB = 1024**3
RUN_ID = "run-1"


def _pod(
    uid: str,
    *,
    app: str | None = None,
    op: str | None = None,
    node: str = "kind-worker",
    phase: str = "Running",
    limit: str = "6Gi",
    terminated: dict[str, str] | None = None,
    run_id: str = RUN_ID,
) -> dict[str, Any]:
    labels = {"dagster/run-id": run_id}
    if app:
        labels["app"] = app
    if op:
        labels["dagster/op"] = op
    state = {"terminated": terminated} if terminated else {"running": {"startedAt": "2026-12-19T10:00:01Z"}}
    return {
        "metadata": {"uid": uid, "name": f"pod-{uid[:4]}", "labels": labels},
        "spec": {
            "nodeName": node,
            "containers": [{"resources": {"requests": {"memory": "1Gi"}, "limits": {"memory": limit}}}],
        },
        "status": {
            "phase": phase,
            "startTime": "2026-12-19T10:00:00Z",
            "containerStatuses": [{"state": state}],
        },
    }


def _listing(*pods: dict[str, Any]) -> str:
    return json.dumps({"items": list(pods)})


def _reading(uid: str, memory: int, inactive: int, usage_usec: int) -> str:
    return f"{uid.replace('-', '_')} {memory} {inactive} {usage_usec}"


class _Cluster:
    """A kubectl that answers one listing per call (the last repeats) and a docker that answers one reading per call."""

    def __init__(self, listings: Sequence[str], readings: Sequence[str]) -> None:
        self.listings = list(listings)
        self.readings = list(readings)
        self.execs: list[list[str]] = []
        self.clock = 100.0

    def list_pods(self) -> str:
        return self.listings.pop(0) if len(self.listings) > 1 else self.listings[0]

    def run(self, argv: Sequence[str]) -> str:
        self.execs.append(list(argv))
        return self.readings.pop(0)

    def now(self) -> float:
        self.clock += 2
        return self.clock

    def peaks(self) -> PodPeaks:
        return PodPeaks(self.list_pods, run=self.run, now=self.now)


def test_one_exec_per_node_reads_every_pod_and_the_working_set_is_current_less_inactive_file() -> None:
    run_pod = _pod("aaaaaaaa-0000-0000-0000-000000000001")
    floe = _pod("bbbbbbbb-0000-0000-0000-000000000002", app="floe-runner")
    far = _pod("cccccccc-0000-0000-0000-000000000003", app="floe-runner", node="kind-worker2")
    cluster = _Cluster(
        [_listing(run_pod, floe, far)],
        [
            "\n".join(
                [
                    _reading("aaaaaaaa-0000-0000-0000-000000000001", 3 * GIB, GIB, 1_000_000),
                    _reading("bbbbbbbb-0000-0000-0000-000000000002", 5 * GIB, 2 * GIB, 2_000_000),
                ]
            ),
            _reading("cccccccc-0000-0000-0000-000000000003", 2 * GIB, 0, 0),
        ],
    )
    peaks = cluster.peaks()

    peaks.tick()

    assert [argv[2] for argv in cluster.execs] == ["kind-worker", "kind-worker2"]
    # The pod UIDs go in with underscores, as the cgroup names have them.
    assert cluster.execs[0][-2:] == ["aaaaaaaa_0000_0000_0000_000000000001", "bbbbbbbb_0000_0000_0000_000000000002"]
    result = peaks.by_run(RUN_ID)
    assert result["run"]["memory_peak_bytes"] == 2 * GIB
    # The larger of the two Floe pods, whichever node it ran on.
    assert result["floe"]["memory_peak_bytes"] == 3 * GIB
    assert result["floe"]["pods"] == 2
    assert result["floe"]["memory_request_bytes"] == GIB
    assert result["floe"]["memory_limit_bytes"] == 6 * GIB


def test_part_keeps_the_pod_with_the_highest_peak_across_samples_and_cpu_comes_from_usage_deltas() -> None:
    small = _pod("aaaaaaaa-0000-0000-0000-000000000001", app="floe-runner")
    big = _pod("bbbbbbbb-0000-0000-0000-000000000002", app="floe-runner")
    first = "\n".join(
        [
            _reading("aaaaaaaa-0000-0000-0000-000000000001", GIB, 0, 0),
            _reading("bbbbbbbb-0000-0000-0000-000000000002", GIB, 0, 0),
        ]
    )
    second = "\n".join(
        [
            _reading("aaaaaaaa-0000-0000-0000-000000000001", GIB // 2, 0, 2_000_000),
            _reading("bbbbbbbb-0000-0000-0000-000000000002", 4 * GIB, GIB, 3_000_000),
        ]
    )
    cluster = _Cluster([_listing(small, big)], [first, second])
    peaks = cluster.peaks()

    peaks.tick()
    peaks.tick()

    floe = peaks.by_run(RUN_ID)["floe"]
    assert floe["pods"] == 2
    assert floe["memory_peak_bytes"] == 3 * GIB
    # The big pod used 3 CPU seconds over the 2 s between its two samples.
    assert floe["cpu_peak_cores"] == 1.5


def test_a_pod_that_started_and_ended_between_listings_has_null_figures_but_keeps_its_spec_and_duration() -> None:
    done = _pod(
        "dddddddd-0000-0000-0000-000000000004",
        app="floe-runner",
        phase="Succeeded",
        terminated={"startedAt": "2026-12-19T10:00:01Z", "finishedAt": "2026-12-19T10:00:04Z", "exitCode": "0"},
    )
    cluster = _Cluster([_listing(done)], [])
    peaks = cluster.peaks()

    peaks.tick()

    assert cluster.execs == []  # nothing runs, so nothing is read
    assert peaks.by_run(RUN_ID)["floe"] == {
        "pods": 1,
        "memory_peak_bytes": None,
        "cpu_peak_cores": None,
        "memory_request_bytes": GIB,
        "memory_limit_bytes": 6 * GIB,
        "seconds": 4.0,
        "oom_killed": False,
    }


def test_an_oom_killed_container_is_recorded_even_when_the_pod_has_a_reading() -> None:
    running = _pod("eeeeeeee-0000-0000-0000-000000000005", limit="2Gi")
    killed = _pod(
        "eeeeeeee-0000-0000-0000-000000000005",
        limit="2Gi",
        phase="Failed",
        terminated={"startedAt": "2026-12-19T10:00:01Z", "finishedAt": "2026-12-19T10:00:09Z", "reason": "OOMKilled"},
    )
    cluster = _Cluster(
        [_listing(running), _listing(killed)], [_reading("eeeeeeee-0000-0000-0000-000000000005", 2 * GIB, 0, 1)]
    )
    peaks = cluster.peaks()

    peaks.tick()
    detail: dict[str, Any] = {"run_id": RUN_ID}
    peaks.record(detail)  # lists once more, as after a run, and sees the kill

    run = detail["pod_peaks"]["run"]
    assert run["oom_killed"] is True
    assert run["memory_peak_bytes"] == 2 * GIB
    assert run["memory_limit_bytes"] == 2 * GIB
    assert run["seconds"] == 9.0


def test_parts_follow_the_labels_and_other_runs_are_left_out() -> None:
    cluster = _Cluster(
        [
            _listing(
                _pod("aaaaaaaa-0000-0000-0000-000000000001", phase="Succeeded"),
                _pod("bbbbbbbb-0000-0000-0000-000000000002", op="sales_dbt_gold_assets", phase="Succeeded"),
                _pod("cccccccc-0000-0000-0000-000000000003", app="floe-runner", phase="Succeeded"),
                _pod("dddddddd-0000-0000-0000-000000000004", phase="Succeeded", run_id="run-2"),
            )
        ],
        [],
    )
    peaks = cluster.peaks()

    peaks.tick()

    assert list(peaks.by_run(RUN_ID)) == ["run", "floe", "dbt"]
    assert peaks.by_run(RUN_ID)["run"]["pods"] == 1
    assert peaks.by_run("run-2").keys() == {"run"}
    assert peaks.by_run("run-3") == {}


def test_a_failed_listing_never_fails_the_runs_record() -> None:
    def broken() -> str:
        raise ValueError("kubectl said no")

    peaks = PodPeaks(broken)
    peaks.sample()
    first: dict[str, Any] = {"run_id": RUN_ID}
    peaks.record(first)
    second: dict[str, Any] = {"run_id": RUN_ID}
    peaks.record(second)

    # The failed final listing still records and resets the window, so the next run starts from zero.
    assert first == {
        "run_id": RUN_ID,
        "pod_peaks_error": "kubectl said no",
        "pod_peaks_samples": {"taken": 1, "failed": 1, "last_error": "kubectl said no"},
    }
    assert second["pod_peaks_samples"] == {"taken": 0, "failed": 0, "last_error": None}


def test_summary_prints_one_row_per_part_and_leaves_unsampled_figures_empty(tmp_path: Path) -> None:
    result = tmp_path / "result.json"
    result.write_text(
        json.dumps(
            {
                "scenario": "etl-x100",
                "status": "ok",
                "measurements": [
                    {
                        "name": "initial_sales",
                        "status": "ok",
                        "detail": {
                            "pod_peaks": {
                                "run": {
                                    "memory_peak_bytes": GIB,
                                    "memory_limit_bytes": 2 * GIB,
                                    "cpu_peak_cores": 0.5,
                                    "oom_killed": False,
                                },
                                "floe": {
                                    "memory_peak_bytes": None,
                                    "memory_limit_bytes": 6 * GIB,
                                    "cpu_peak_cores": None,
                                    "oom_killed": True,
                                },
                            }
                        },
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    table = summarize([result])

    assert "| Job | Part | Peak memory | Memory limit | Peak CPU (cores) | OOMKilled |" in table
    assert "| initial_sales | run | 1.00 GiB | 2.00 GiB | 0.5 | no |" in table
    assert "| initial_sales | floe |  | 6.00 GiB |  | yes |" in table


def test_every_step_pod_but_the_dbt_step_takes_the_run_size() -> None:
    run_pod = _pod("aaaaaaaa-0000-0000-0000-000000000001")
    bronze = _pod("bbbbbbbb-0000-0000-0000-000000000002", op="crm_bronze_resources")
    dbt = _pod("cccccccc-0000-0000-0000-000000000003", op="sales_dbt_gold_assets")
    cluster = _Cluster(
        [_listing(run_pod, bronze, dbt)],
        [
            "\n".join(
                [
                    _reading("aaaaaaaa-0000-0000-0000-000000000001", GIB, 0, 0),
                    _reading("bbbbbbbb-0000-0000-0000-000000000002", 3 * GIB, 0, 0),
                    _reading("cccccccc-0000-0000-0000-000000000003", 2 * GIB, 0, 0),
                ]
            )
        ],
    )
    peaks = cluster.peaks()

    peaks.tick()

    result = peaks.by_run(RUN_ID)
    assert result["run"]["pods"] == 2
    assert result["run"]["memory_peak_bytes"] == 3 * GIB  # the Bronze step's, not the run pod's
    assert result["dbt"]["pods"] == 1
    assert result["dbt"]["memory_peak_bytes"] == 2 * GIB


def test_each_run_carries_its_own_failed_sample_count_and_the_last_error() -> None:
    state = {"fail": True}
    pod = _pod("aaaaaaaa-0000-0000-0000-000000000001", phase="Succeeded")

    def list_pods() -> str:
        if state["fail"]:
            raise ValueError("kubectl said no")
        return _listing(pod)

    peaks = PodPeaks(list_pods)

    peaks.sample()
    peaks.sample()
    state["fail"] = False
    peaks.sample()
    first: dict[str, Any] = {"run_id": RUN_ID}
    peaks.record(first)
    peaks.sample()
    second: dict[str, Any] = {"run_id": RUN_ID}
    peaks.record(second)

    assert first["pod_peaks_samples"] == {"taken": 3, "failed": 2, "last_error": "kubectl said no"}
    assert second["pod_peaks_samples"] == {"taken": 1, "failed": 0, "last_error": None}


def test_summary_warns_only_for_runs_with_failed_samples(tmp_path: Path) -> None:
    def document(failed: int) -> str:
        detail = {
            "pod_peaks": {"run": {"memory_peak_bytes": GIB, "oom_killed": False}},
            "pod_peaks_samples": {"taken": 120, "failed": failed, "last_error": "x" if failed else None},
        }
        return json.dumps(
            {"scenario": "etl", "status": "ok", "measurements": [{"name": "initial_sales", "detail": detail}]}
        )

    clean, broken = tmp_path / "clean.json", tmp_path / "broken.json"
    clean.write_text(document(0), encoding="utf-8")
    broken.write_text(document(3), encoding="utf-8")

    assert "samples failed" not in summarize([clean])
    assert "Peaks may be too low. initial_sales: 3 of 120 samples failed." in summarize([broken])


def test_summary_shows_the_error_and_the_warning_without_pod_rows_and_nothing_without_pod_data(tmp_path: Path) -> None:
    def write(name: str, detail: dict[str, Any]) -> Path:
        path = tmp_path / name
        path.write_text(
            json.dumps(
                {"scenario": "etl", "status": "ok", "measurements": [{"name": "initial_sales", "detail": detail}]}
            ),
            encoding="utf-8",
        )
        return path

    broken = write(
        "broken.json",
        {
            "pod_peaks_error": "kubectl said no",
            "pod_peaks_samples": {"taken": 10, "failed": 4, "last_error": "kubectl said no"},
        },
    )
    empty = write("empty.json", {})

    table = summarize([broken])

    assert "Pod peaks could not be read: initial_sales: kubectl said no." in table
    assert "Peaks may be too low. initial_sales: 4 of 10 samples failed." in table
    assert "| Job | Part |" not in table
    assert "Pod peaks" not in summarize([empty])
