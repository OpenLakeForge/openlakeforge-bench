"""Peak memory and CPU of each pod a Dagster job starts, to measure OpenLakeForge's job sizes.

A job has up to three kinds of pod, told apart by their labels: the Floe Job
(`floe`, `app: floe-runner`), the pod of the op named `<product>_dbt_gold_assets`
(`dbt`, on engines other than Trino), and every other pod (`run`): the run pod
(dlt, and dbt on Trino) and, on engines other than Trino, the pod each other
step gets, labelled `dagster/op`. A size applies to each pod, so a part reports
its highest peak of one pod. All carry `dagster/run-id`.

Memory and CPU come from each pod's cgroup inside its kind node, read with one
`docker exec` per node and sample, so the sampling stays light. Memory is the
working set Kubernetes reports: `memory.current` less `inactive_file`. CPU is
the change in `cpu.stat` `usage_usec` between two samples. A pod is matched to
its cgroup by its UID, found under the node's cgroup tree, so the QoS folder
(`burstable`, `besteffort` or none) and the cgroup driver's naming do not matter.
A pod that lived between two samples has no reading, and is recorded as null.
Failed samples are counted per run (`pod_peaks_samples`); a sample that works
but finds no cgroup for a running pod is not counted.
"""

from __future__ import annotations

import json
import re
import subprocess
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from olf.infra.e2e._shell import E2EConfig, E2EError, kubectl

from olf_bench._record import BenchError
from olf_bench._resources import Runner, run_command
from olf_bench._silver_breakdown import FLOE_RUN_LABEL, _span, _time

PARTS = ("run", "floe", "dbt")
_QUANTITY = re.compile(r"(\d+(?:\.\d+)?)(Ki|Mi|Gi|Ti|k|M|G|T)?")
_SCALE = {"Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4, "k": 1000, "M": 1000**2, "G": 1000**3, "T": 1000**4}
# Run on a node with the pods' UIDs (dashes written as underscores, as in the cgroup names) as arguments.
# Prints "<uid> <memory.current> <inactive_file> <usage_usec>" for every pod whose cgroup it finds.
_READ_CGROUPS = """
for u in "$@"; do
  d=$(find /sys/fs/cgroup -maxdepth 5 -type d -name "*pod$u.slice" -print -quit 2>/dev/null)
  [ -n "$d" ] || continue
  echo "$u $(cat "$d/memory.current") $(awk '$1=="inactive_file"{print $2}' "$d/memory.stat")" \
    "$(awk '$1=="usage_usec"{print $2}' "$d/cpu.stat")"
done
"""


@dataclass
class _Pod:
    run_id: str
    part: str
    request: int | None = None
    limit: int | None = None
    seconds: float | None = None
    oom_killed: bool = False
    memory_peak: int | None = None
    cpu_peak: float | None = None
    last_cpu: tuple[float, int] | None = None


class PodPeaks:
    """Lists the job pods every `interval` seconds on a background thread and reads the running ones' cgroups."""

    def __init__(
        self,
        list_pods: Callable[[], str],
        *,
        run: Runner = run_command,
        interval: float = 2.0,
        now: Callable[[], float] = time.time,
    ) -> None:
        self._list_pods = list_pods
        self._run = run
        self._interval = interval
        self._now = now
        self._pods: dict[str, _Pod] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="olf-bench-pod-peaks", daemon=True)
        # Samples since the last `record`: how many ticks ran, how many failed, and the last failure.
        self._taken = self._failed = 0
        self._last_error: str | None = None

    @classmethod
    def for_stage(cls, cfg: E2EConfig, *, interval: float = 2.0) -> PodPeaks:
        return cls(
            lambda: kubectl(
                cfg, ["get", "pods", "-n", cfg.namespace, "-l", FLOE_RUN_LABEL, "-o", "json"], capture=True
            ),
            interval=interval,
        )

    def __enter__(self) -> PodPeaks:
        self._thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._stop.set()
        self._thread.join(timeout=self._interval + 60)

    def refresh(self) -> list[tuple[str, str | None, str | None]]:
        """Read every job pod's spec and status; returns (uid, node, phase) of each."""
        seen = []
        for item in json.loads(self._list_pods()).get("items") or []:
            metadata = item.get("metadata") or {}
            labels = metadata.get("labels") or {}
            uid = metadata.get("uid")
            if not uid or not labels.get(FLOE_RUN_LABEL):
                continue
            with self._lock:
                pod = self._pods.setdefault(uid, _Pod(labels[FLOE_RUN_LABEL], _part(labels)))
                pod.request, pod.limit = _memory(item, "requests"), _memory(item, "limits")
                pod.seconds = _seconds(item)
                pod.oom_killed = pod.oom_killed or _oom_killed(item)
            seen.append((uid, (item.get("spec") or {}).get("nodeName"), (item.get("status") or {}).get("phase")))
        return seen

    def tick(self) -> None:
        by_node: dict[str, list[str]] = {}
        for uid, node, phase in self.refresh():
            if node and phase == "Running":
                by_node.setdefault(node, []).append(uid)
        for node, uids in by_node.items():
            names = {uid.replace("-", "_"): uid for uid in uids}
            out = self._run(["docker", "exec", node, "sh", "-c", _READ_CGROUPS, "sh", *names])
            at = self._now()
            for line in out.splitlines():
                fields = line.split()
                if len(fields) == 4 and fields[0] in names:
                    self._record(names[fields[0]], at, int(fields[1]) - int(fields[2]), int(fields[3]))

    def by_run(self, run_id: str) -> dict[str, dict[str, Any]]:
        """Per part the run had: the pod with the highest memory peak, the part's pod count and any OOM kill."""
        with self._lock:
            pods = [pod for pod in self._pods.values() if pod.run_id == run_id]
        peaks: dict[str, dict[str, Any]] = {}
        for part in PARTS:
            group = [pod for pod in pods if pod.part == part]
            if not group:
                continue
            top = max(group, key=lambda pod: -1 if pod.memory_peak is None else pod.memory_peak)
            peaks[part] = {
                "pods": len(group),
                "memory_peak_bytes": top.memory_peak,
                "cpu_peak_cores": top.cpu_peak,
                "memory_request_bytes": top.request,
                "memory_limit_bytes": top.limit,
                "seconds": top.seconds,
                "oom_killed": any(pod.oom_killed for pod in group),
            }
        return peaks

    def record(self, detail: dict[str, Any]) -> None:
        """Add `pod_peaks` and `pod_peaks_samples` (or `pod_peaks_error`) to a run's `detail`; never raises."""
        if "run_id" not in detail:
            return
        try:
            self.refresh()  # the pods' final state: duration and OOM kills
            detail["pod_peaks"] = self.by_run(detail["run_id"])
        except Exception as exc:  # noqa: BLE001 - never hide the run's own error behind this one
            detail["pod_peaks_error"] = str(exc) or type(exc).__name__
        finally:
            detail["pod_peaks_samples"] = self._take_window()

    def _record(self, uid: str, at: float, memory: int, usage_usec: int) -> None:
        with self._lock:
            pod = self._pods[uid]
            pod.memory_peak = max(pod.memory_peak or 0, memory)
            if pod.last_cpu is not None and at > pod.last_cpu[0]:
                cores = (usage_usec - pod.last_cpu[1]) / 1e6 / (at - pod.last_cpu[0])
                pod.cpu_peak = round(max(pod.cpu_peak or 0.0, cores), 3)
            pod.last_cpu = (at, usage_usec)

    def sample(self) -> None:
        """One tick, counted; a failure is kept for the run's record, never raised."""
        try:
            self.tick()
        except (BenchError, E2EError, subprocess.TimeoutExpired, ValueError, KeyError) as exc:
            with self._lock:
                self._failed += 1
                self._last_error = str(exc) or type(exc).__name__
        with self._lock:
            self._taken += 1

    def _take_window(self) -> dict[str, Any]:
        with self._lock:
            window = {"taken": self._taken, "failed": self._failed, "last_error": self._last_error}
            self._taken = self._failed = 0
            self._last_error = None
        return window

    def _loop(self) -> None:
        while not self._stop.is_set():
            self.sample()
            self._stop.wait(self._interval)


def _part(labels: Mapping[str, str]) -> str:
    if labels.get("app") == "floe-runner":
        return "floe"
    return "dbt" if labels.get("dagster/op", "").endswith("_dbt_gold_assets") else "run"


def _quantity(value: str | None) -> int | None:
    match = _QUANTITY.fullmatch(value or "")
    return int(float(match.group(1)) * _SCALE.get(match.group(2) or "", 1)) if match else None


def _memory(pod: Mapping[str, Any], kind: str) -> int | None:
    """The pod's memory request or limit: the sum over its containers, null when none sets one."""
    values = [
        _quantity(((c.get("resources") or {}).get(kind) or {}).get("memory"))
        for c in (pod.get("spec") or {}).get("containers") or []
    ]
    present = [value for value in values if value is not None]
    return sum(present) if present else None


def _statuses(pod: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    status = pod.get("status") or {}
    return [*(status.get("initContainerStatuses") or []), *(status.get("containerStatuses") or [])]


def _oom_killed(pod: Mapping[str, Any]) -> bool:
    return any(
        ((container.get(key) or {}).get("terminated") or {}).get("reason") == "OOMKilled"
        for container in _statuses(pod)
        for key in ("state", "lastState")
    )


def _seconds(pod: Mapping[str, Any]) -> float | None:
    """From the pod's start to its last container's end; null while any container still runs."""
    ends = [_time(((c.get("state") or {}).get("terminated") or {}).get("finishedAt")) for c in _statuses(pod)]
    if not ends or None in ends:
        return None
    return _span(_time((pod.get("status") or {}).get("startTime")), max(end for end in ends if end is not None))
