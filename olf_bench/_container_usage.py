"""Peak memory and CPU of chosen containers, read from inside them with `kubectl exec`.

`_pod_peaks` reads cgroups through `docker exec` on the kind nodes, which a cloud cluster does not offer. This reads
each container's own cgroup v2 from a shell in the container, so the same figures come from kind, Scaleway and OVHcloud.
Shell builtins only: the Trino image has no `cat`. Memory is the working set (`memory.current` less `inactive_file`).
A container that lived between two samples has no reading, and is absent, never zero.
"""

from __future__ import annotations

import itertools
import json
import os
import subprocess
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from olf.infra.e2e._shell import E2EConfig, E2EError
from olf.infra.stage_run import _kubectl_adapter

from olf_bench._pod_peaks import _oom_killed, _part
from olf_bench._record import BenchError
from olf_bench._silver_breakdown import FLOE_RUN_LABEL

READ_TIMEOUT_SECONDS = 15.0
READ_CGROUP = (
    'cd /sys/fs/cgroup; read M < memory.current; while read K V; do [ "$K" = inactive_file ] && I=$V; '
    'done < memory.stat; while read K V; do [ "$K" = usage_usec ] && C=$V; done < cpu.stat; echo "$M $I $C"'
)


def _kubectl(cfg: E2EConfig, args: list[str]) -> str:
    """`olf`'s kubectl with a time limit: a connection the network dropped would stop the sampling for minutes."""
    argv = _kubectl_adapter(cfg.environ).argv(args, context=cfg.kube_context)
    env = {**os.environ, **(cfg.environ or {})}
    done = subprocess.run(argv, env=env, capture_output=True, text=True, timeout=READ_TIMEOUT_SECONDS, check=False)
    if done.returncode:
        raise BenchError(f"kubectl {args[0]} failed: {done.stderr.strip()}")
    return done.stdout


@dataclass(frozen=True)
class Container:
    """`pod` is what `kubectl exec` takes: a pod name or `deploy/<name>`. Containers of one `part` report together."""

    part: str
    namespace: str
    pod: str
    container: str = ""


@dataclass(frozen=True)
class Reading:
    at: float
    memory_bytes: int
    cpu_usec: int


class ContainerUsage:
    """Reads every listed container each `interval` seconds on a background thread."""

    def __init__(
        self,
        targets: Callable[[], Sequence[Container]],
        read: Callable[[Container], str],
        *,
        interval: float = 2.0,
        now: Callable[[], float] = time.time,
    ) -> None:
        self._targets = targets
        self._read = read
        self._interval = interval
        self._now = now
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="olf-bench-container-usage", daemon=True)
        self.readings: dict[Container, list[Reading]] = {}
        self.errors = 0
        self.last_error: str | None = None

    @classmethod
    def on(cls, cfg: E2EConfig, targets: Callable[[], Sequence[Container]], *, interval: float) -> ContainerUsage:
        def read(target: Container) -> str:
            chosen = ["-c", target.container] if target.container else []
            return _kubectl(cfg, ["exec", "-n", target.namespace, target.pod, *chosen, "--", "sh", "-c", READ_CGROUP])

        return cls(targets, read, interval=interval)

    def __enter__(self) -> ContainerUsage:
        self._thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._stop.set()
        self._thread.join(timeout=self._interval + 60)

    def sample(self) -> None:
        """Read every container once; a failed read is counted, never raised."""
        try:
            targets = self._targets()
        except (BenchError, E2EError, subprocess.TimeoutExpired, ValueError, KeyError) as exc:
            self._failed(exc)
            return
        for target in targets:
            try:
                memory, inactive, cpu = (int(value) for value in self._read(target).split())
            except (BenchError, E2EError, subprocess.TimeoutExpired, ValueError) as exc:
                self._failed(exc)
                continue
            self.readings.setdefault(target, []).append(Reading(self._now(), memory - inactive, cpu))

    def window(self, start: float, end: float) -> dict[str, Any]:
        """Per part, the highest memory of one container and the CPU all of them used between two moments."""
        parts: dict[str, dict[str, Any]] = {}
        for target, readings in list(self.readings.items()):
            inside = [reading for reading in list(readings) if start <= reading.at <= end]
            if not inside:
                continue
            part = parts.setdefault(
                target.part, {"containers": 0, "samples": 0, "memory_peak_bytes": 0, "cpu_seconds": None}
            )
            part["containers"] += 1
            part["samples"] += len(inside)
            part["memory_peak_bytes"] = max(part["memory_peak_bytes"], *(reading.memory_bytes for reading in inside))
            # From the first to the last sample, so it leaves out up to one interval at each end.
            # The counter starts again from zero when a container restarts or its pod is replaced.
            counters = [reading.cpu_usec for reading in inside]
            used = sum(b - a if b >= a else b for a, b in itertools.pairwise(counters)) / 1e6
            if len(inside) > 1:  # one sample says nothing about CPU: null, never zero
                part["cpu_seconds"] = round((part["cpu_seconds"] or 0.0) + used, 3)
        return parts

    def _failed(self, exc: BaseException) -> None:
        self.errors += 1
        self.last_error = (str(exc) or type(exc).__name__)[:500]

    def _loop(self) -> None:
        while not self._stop.is_set():
            self.sample()
            self._stop.wait(self._interval)


class JobPods:
    """The pods Dagster runs start, listed for `ContainerUsage`, and which of them ran out of memory."""

    def __init__(self, list_pods: Callable[[], str]) -> None:
        self._list_pods = list_pods
        self.oom_killed: dict[str, set[str]] = {}

    @classmethod
    def of(cls, cfg: E2EConfig) -> JobPods:
        return cls(lambda: _kubectl(cfg, ["get", "pods", "-n", cfg.namespace, "-l", FLOE_RUN_LABEL, "-o", "json"]))

    def running(self) -> list[Container]:
        found = []
        for item in json.loads(self._list_pods()).get("items") or []:
            metadata: Mapping[str, Any] = item.get("metadata") or {}
            labels = metadata.get("labels") or {}
            if _oom_killed(item):
                self.oom_killed.setdefault(labels.get(FLOE_RUN_LABEL, ""), set()).add(_part(labels))
            if (item.get("status") or {}).get("phase") == "Running":
                found.append(Container(_part(labels), metadata["namespace"], metadata["name"]))
        return found
