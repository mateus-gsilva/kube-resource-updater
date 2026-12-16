"""Metric catalog and a small facade over prometheus_client + OpenTelemetry.

One catalog (`CATALOG`) declares every metric the tool exposes: name, kind,
labels, help. A `Metrics` instance owns a private `prometheus_client` registry
(never the global default, so nothing leaks between components or tests) and,
once `attach_otel()` is called, mirrors every write to an OpenTelemetry meter.
That gives the two consumers what each needs from the same instrumentation:

  - the webhook is long-lived and is **scraped**: `render()` is its `/metrics`;
  - the sync is a short CronJob and is **pushed**: at the end of a run it is
    sent to an OTLP collector (the OTel mirror) and/or a Pushgateway
    (`push_to_gateway`: the run's metrics replace the group, and the last-success
    timestamp is POSTed to its own group, see `runstats._push_job`).

The sync's counts are therefore **gauges that describe the last run**, not
counters: a CronJob is a fresh process every time, so a counter would restart
from zero on each push and `rate()` over it would be meaningless.

Writes never raise. A bad label set is a programming error, and `strict=True`
(QA) turns it into one; in production it is dropped with a single DEBUG line.
"""
from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Callable, Iterable

from . import log as _log_module

_log = _log_module.get(__name__)

COUNTER, GAUGE, HISTOGRAM = "counter", "gauge", "histogram"

# Seconds. Admission latency is dominated by an in-memory lookup (sub-ms) with a
# long tail when the event loop is busy; Prometheus queries take 10 ms to 30 s.
_ADMISSION_KNOWN = (
    ("patched", ""), ("noop", "cache_unready"), ("noop", "namespace_not_enabled"),
    ("noop", "pod_skip_annotation"), ("noop", "no_patch_ops"), ("no_cr", "no_matching_override"),
    ("error", "invalid_review"), ("error", "cache_lookup_failed"), ("error", "patch_build_failed"),
    ("error", "unhandled"),
)
ADMISSION_BUCKETS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)
QUERY_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0)
GIT_BUCKETS = (0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0)

P = "resource_updater_"
PW = P + "webhook_"
PS = P + "sync_"
PC = P + "container_"


@dataclass(frozen=True)
class Spec:
    name: str                       # exposition name (counters end in `_total`)
    kind: str
    help: str
    labels: tuple[str, ...] = ()
    component: str = "sync"         # "sync" | "webhook"
    buckets: tuple[float, ...] | None = None
    callback: bool = False          # sampled at scrape time from a registered callable
    # Label values known up front. They are created at 0 so rate()/increase()
    # see the first event instead of a series that appears already incremented.
    known: tuple[tuple[str, ...], ...] = ()

    @property
    def base(self) -> str:
        """Name without the counter `_total` suffix (OTel and prometheus_client form)."""
        return self.name[:-len("_total")] if self.kind == COUNTER and self.name.endswith("_total") else self.name

    def exposition_names(self) -> tuple[str, ...]:
        """Every series name this metric can appear under in the Prometheus text format."""
        if self.kind == HISTOGRAM:
            return (self.name + "_bucket", self.name + "_sum", self.name + "_count")
        return (self.name,)


def _c(name, help, labels=(), component="webhook", known=()):
    return Spec(name, COUNTER, help, tuple(labels), component, known=tuple(known))


def _g(name, help, labels=(), component="sync", callback=False):
    return Spec(name, GAUGE, help, tuple(labels), component, callback=callback)


def _h(name, help, labels, buckets, component, known=()):
    return Spec(name, HISTOGRAM, help, tuple(labels), component, buckets, known=tuple(known))


_RES = ("namespace", "workload", "container", "resource", "unit")

CATALOG: tuple[Spec, ...] = (
    # ── webhook ──────────────────────────────────────────────────────────────
    _c(PW + "admission_requests_total",
       "Pod admission requests by outcome (patched | noop | no_cr | error) and reason.",
       ("outcome", "reason"), known=_ADMISSION_KNOWN),
    _h(PW + "admission_duration_seconds",
       "Time spent handling one pod admission request, by outcome.",
       ("outcome",), ADMISSION_BUCKETS, "webhook",
       known=(("patched",), ("noop",), ("no_cr",), ("error",))),
    _c(PW + "patch_operations_total",
       "JSON patch operations returned to the apiserver, by kind of patch (resources).",
       ("kind",), known=(("resources",),)),
    _c(PW + "validation_requests_total",
       "ResourceOverride validation requests by outcome (allowed | rejected | error).",
       ("outcome",), known=(("allowed",), ("rejected",), ("error",))),
    _g(PW + "cache_objects", "Objects held by an in-memory cache.", ("cache",), "webhook", True),
    _g(PW + "cache_age_seconds",
       "Seconds since the cache last completed a full list (bootstrap or reconnect).",
       ("cache",), "webhook", True),
    _g(PW + "cache_last_event_age_seconds",
       "Seconds since the cache last saw a watch event or completed a list. Grows on a quiet "
       "cluster: read it with cache_ready and watch_reconnects_total, not alone.",
       ("cache",), "webhook", True),
    _g(PW + "cache_ready", "1 when the cache finished its initial list, else 0.",
       ("cache",), "webhook", True),
    _c(PW + "watch_reconnects_total", "Watch loops restarted after a failure, by cache.", ("cache",),
       known=(("resourceoverrides",), ("namespaces",))),
    _g(PW + "cert_expiry_seconds",
       "Seconds until the webhook serving certificate expires (negative once expired).",
       (), "webhook", True),
    _g(PW + "rollout_queue_depth", "Workload restarts waiting for their debounce or a free slot.",
       (), "webhook", True),
    _g(PW + "rollout_in_flight", "Workload restarts started and not yet complete.",
       (), "webhook", True),
    _c(PW + "rollout_restarts_total", "Workload restarts issued by autoRollout, by workload kind.",
       ("kind",), known=(("Deployment",), ("StatefulSet",), ("DaemonSet",))),
    _c(PW + "rollout_deduplicated_total",
       "Workload restarts skipped because another webhook replica already issued them, by kind.",
       ("kind",), known=(("Deployment",), ("StatefulSet",), ("DaemonSet",))),
    _c(PW + "rollout_skipped_not_opted_in_total",
       "ResourceOverride changes that restarted nothing because the workload is not opted in to "
       "autoRollout (annotation / defaultEnabled), once per CR generation, by workload kind.",
       ("kind",), known=(("Deployment",), ("StatefulSet",), ("DaemonSet",))),
    _c(PW + "rollout_skipped_already_in_effect_total",
       "ResourceOverride changes that restarted nothing because the CR's values were already in "
       "effect on every running pod of the workload, by workload kind.",
       ("kind",), known=(("Deployment",), ("StatefulSet",), ("DaemonSet",))),
    _c(PW + "rollout_timeouts_total",
       "autoRollout restarts given up on after rolloutTimeoutSeconds.", ()),
    _g(PW + "inplace_resize_jobs", "Workloads waiting for or in the middle of an in-place resize.",
       (), "webhook", True),
    _g(PW + "inplace_resize_pods_in_flight", "Pods resized in place whose result the kubelet has not "
       "reported yet.", (), "webhook", True),
    _c(PW + "inplace_resized_total",
       "Pods handled by inPlaceResize, by result (applied | in_progress | deferred | infeasible | "
       "deduplicated | skipped | error).", ("result",),
       known=(("applied",), ("in_progress",), ("deferred",), ("infeasible",), ("deduplicated",),
              ("skipped",), ("error",))),
    _c(PW + "inplace_fallback_total",
       "Workload resizes that could not be completed in place and fell back to autoRollout (or to a "
       "warning when it is not enabled), by reason.", ("reason",),
       known=tuple((r,) for r in ("infeasible", "rejected", "unsupported_cluster", "qos_change",
                                  "restart_policy", "request_exceeds_limit", "limit_removal",
                                  "memory_limit_decrease", "unsupported_change", "pod_not_running",
                                  "api_error"))),
    _c(PW + "rollout_errors_total",
       "autoRollout failures by reason (restart_failed | status_read_errors).", ("reason",),
       known=(("restart_failed",), ("status_read_errors",))),
    _g(PW + "hpa_readmit_queue_depth",
       "ResourceOverrides whose autoscaler waits to be checked for re-admission.",
       (), "webhook", True),
    _c(PW + "hpa_readmitted_total",
       "Autoscalers touched after a ResourceOverride change and found carrying the CR's targets "
       "afterwards, by autoscaler kind.", ("kind",), known=(("HorizontalPodAutoscaler",),)),
    _c(PW + "hpa_readmit_still_differs_total",
       "Autoscalers touched after a ResourceOverride change whose targets still differed from the "
       "CR afterwards (admission did not apply them), once per CR generation, by autoscaler kind.",
       ("kind",), known=(("HorizontalPodAutoscaler",),)),
    _c(PW + "hpa_readmit_errors_total",
       "Autoscaler re-admissions that failed, by reason (not_found | forbidden | conflict | "
       "api_error).", ("reason",),
       known=(("not_found",), ("forbidden",), ("conflict",), ("api_error",))),

    # ── sync: run ────────────────────────────────────────────────────────────
    _g(PS + "run_success", "1 when the last sync run succeeded, 0 when it failed."),
    _g(PS + "last_run_timestamp_seconds", "Unix time the last sync run finished."),
    _g(PS + "last_success_timestamp_seconds",
       "Unix time the last SUCCESSFUL sync run finished (kept across failed runs)."),
    _g(PS + "run_duration_seconds", "Wall-clock duration of the last sync run."),
    _g(PS + "phase_duration_seconds", "Duration of a phase of the last run.", ("phase",)),
    _g(PS + "namespaces", "Opted-in namespaces seen by the last run."),
    # ── sync: workloads ──────────────────────────────────────────────────────
    _g(PS + "workloads_discovered", "Workloads discovered per namespace in the last run.",
       ("namespace",)),
    _g(PS + "workloads",
       "Workloads by outcome (updated | unchanged | held | skipped | error) and reason in the last run.",
       ("namespace", "outcome", "reason")),
    _g(PS + "clamps_fired",
       "Containers whose recommendation was changed by a guard/clamp stage in the last run.",
       ("namespace", "stage")),
    _g(PS + "hpa_workloads",
       "Workloads whose HPA-aware step ran, by outcome (unchanged | adjusted | bounded | clamped | "
       "raised_for_headroom | scale_out_floor | saturated_increase | skipped | unusable | held_unknown | other) in the "
       "last run. Workloads without an autoscaler in play are not counted.",
       ("namespace", "outcome")),
    _g(PS + "safety_signals",
       "Containers an opt-in safety feature evaluated in the last run, by signal (mem_peak | near_miss | "
       "oom_floor_decay | cpu_throttle | throttle_floor_decay) and what it did (a fixed vocabulary per "
       "signal: raised | covered | no_data | bumped | below_threshold | deduplicated | superseded | "
       "no_signal | suppressed | stepped | removed | waiting | no_event_time | at_ceiling | "
       "insufficient_samples | no_limit | low_usage | capped | not_applicable | other). Features that are off count nothing.",
       ("namespace", "signal", "result")),
    _g(PS + "namespace_issues",
       "Namespaces where discovery, the live-CR read or Prometheus queries failed in the last run.",
       ("namespace", "issue")),
    # ── sync: Prometheus ─────────────────────────────────────────────────────
    _g(PS + "prometheus_queries", "Prometheus instant queries issued in the last run.",
       ("kind", "result")),
    _h(PS + "prometheus_query_duration_seconds", "Prometheus instant query latency in the last run.",
       ("kind",), QUERY_BUCKETS, "sync"),
    # ── sync: write-back ─────────────────────────────────────────────────────
    _g(PS + "writeback_duration_seconds", "Duration of the write-back step (gitops | direct).",
       ("mode",)),
    _g(PS + "writeback_result", "Write-back outcome of the last run (1 on the label that applies).",
       ("mode", "outcome")),
    _g(PS + "git_operations", "Git/MR operations in the last run by operation and outcome.",
       ("op", "outcome")),
    _h(PS + "git_operation_duration_seconds", "Git/MR operation latency in the last run.",
       ("op",), GIT_BUCKETS, "sync"),
    _g(PS + "apply_results", "Direct-mode ResourceOverride results in the last run "
       "(applied | unchanged | failed | deleted | owner_conflicts).", ("result",)),
    # ── per-container decision gauges (opt-in: KRU_METRICS_PER_CONTAINER) ────
    _g(PC + "current_request", "Request pods are admitted with today (live ResourceOverride). "
       "cpu in cores, memory in bytes.", _RES),
    _g(PC + "current_limit", "Limit pods are admitted with today (live ResourceOverride).", _RES),
    _g(PC + "prometheus_request_raw",
       "Raw request percentile from Prometheus, before margin, bounds and guards.", _RES),
    _g(PC + "prometheus_limit_raw",
       "Raw limit maximum from Prometheus, before margin, bounds and guards.", _RES),
    _g(PC + "recommended_request", "Request this run decided on, after every guard.", _RES),
    _g(PC + "recommended_limit", "Limit this run decided on, after every guard.", _RES),
    _g(PC + "request_delta_ratio", "recommended / current - 1 for the request.", _RES),
    _g(PC + "limit_delta_ratio", "recommended / current - 1 for the limit.", _RES),
    _g(PC + "oom_bump_applied", "1 when an OOM bump raised this container's memory in the last run.",
       ("namespace", "workload", "container")),
)

SPECS: dict[str, Spec] = {s.name: s for s in CATALOG}


def all_exposition_names() -> set[str]:
    """Every series name the catalog can expose (used to validate dashboards)."""
    return {n for spec in CATALOG for n in spec.exposition_names()}


class Metrics:
    """Facade: record once, expose to Prometheus and (optionally) OpenTelemetry."""

    def __init__(self, component: str = "sync", *, strict: bool = False,
                 process_metrics: bool = False) -> None:
        from prometheus_client import (CollectorRegistry, GC_COLLECTOR, PLATFORM_COLLECTOR,
                                       PROCESS_COLLECTOR)
        self.component = component
        self.strict = strict
        self.registry = CollectorRegistry(auto_describe=True)
        self._lock = threading.Lock()
        self._prom: dict[str, Any] = {}
        self._otel: dict[str, Any] = {}
        self._meter: Any = None
        self._callbacks: dict[str, Callable[[], Iterable[tuple[dict[str, str], float]]]] = {}
        self._warned: set[str] = set()
        for spec in CATALOG:
            if spec.component != component or spec.callback or self._lazy(spec):
                continue
            self._create(spec)
        if process_metrics:
            # Cheap and useful for sizing the webhook itself (RSS, CPU, fds, GC).
            for collector in (PROCESS_COLLECTOR, PLATFORM_COLLECTOR, GC_COLLECTOR):
                try:
                    self.registry.register(collector)
                except ValueError:
                    pass   # already registered on this registry

    @staticmethod
    def _lazy(spec: Spec) -> bool:
        """An unlabelled sync gauge is created on its first write.

        prometheus_client exposes an unlabelled gauge at 0 from the moment it is
        created. For `last_success_timestamp` that would be pushed (and would
        overwrite the gateway's previous value) by a run that failed before
        ever setting it. Labelled families expose nothing until a child exists.
        """
        return spec.kind == GAUGE and not spec.labels and spec.component == "sync"

    def _create(self, spec: Spec) -> Any:
        from prometheus_client import Counter, Gauge, Histogram
        with self._lock:
            if spec.name in self._prom:
                return self._prom[spec.name]
            if spec.kind == COUNTER:
                obj = Counter(spec.base, spec.help, spec.labels, registry=self.registry)
            elif spec.kind == GAUGE:
                obj = Gauge(spec.name, spec.help, spec.labels, registry=self.registry)
            else:
                obj = Histogram(spec.name, spec.help, spec.labels, buckets=spec.buckets,
                                registry=self.registry)
            for values in spec.known:
                obj.labels(*values)
            self._prom[spec.name] = obj
            return obj

    # ── writes ───────────────────────────────────────────────────────────────

    def _fail(self, where: str, exc: BaseException) -> None:
        if self.strict:
            raise exc
        if where not in self._warned:
            self._warned.add(where)
            _log.debug("[metrics] %s dropped: %s", where, exc)

    def _labels(self, spec: Spec, labels: dict[str, Any]) -> dict[str, str]:
        if set(labels) != set(spec.labels):
            raise ValueError(f"{spec.name} takes labels {spec.labels}, got {tuple(labels)}")
        return {k: str(v) for k, v in labels.items()}

    def _write(self, name: str, kind: str, value: float, labels: dict[str, Any]) -> None:
        try:
            spec = SPECS[name]
            if spec.kind != kind:
                raise TypeError(f"{name} is a {spec.kind}, not a {kind}")
            if spec.component != self.component:
                raise KeyError(f"{name} belongs to the {spec.component} component")
            lab = self._labels(spec, labels)
            obj = self._prom.get(name) or self._create(spec)
            child = obj.labels(**lab) if lab else obj
            if kind == COUNTER:
                child.inc(value)
            elif kind == GAUGE:
                child.set(value)
            else:
                child.observe(value)
            self._mirror(spec, value, lab)
        except Exception as exc:   # noqa: BLE001 — metrics are best-effort
            self._fail(name, exc)

    def inc(self, name: str, value: float = 1.0, **labels: Any) -> None:
        self._write(name, COUNTER, value, labels)

    def set(self, name: str, value: float, **labels: Any) -> None:
        self._write(name, GAUGE, value, labels)

    def observe(self, name: str, value: float, **labels: Any) -> None:
        self._write(name, HISTOGRAM, value, labels)

    def callback_gauge(self, name: str,
                       fn: Callable[[], Iterable[tuple[dict[str, str], float]]]) -> None:
        """Sample `fn()` at scrape time. `fn` yields `(labels, value)` pairs."""
        try:
            from prometheus_client.core import GaugeMetricFamily
            spec = SPECS[name]
            if not spec.callback or spec.component != self.component:
                raise KeyError(f"{name} is not a {self.component} callback gauge")
            registry_ref = self

            class _Collector:
                def describe(self):
                    return [GaugeMetricFamily(spec.name, spec.help, labels=list(spec.labels))]

                def collect(self):
                    fam = GaugeMetricFamily(spec.name, spec.help, labels=list(spec.labels))
                    try:
                        for lab, val in fn():
                            fam.add_metric([str(lab.get(k, "")) for k in spec.labels], float(val))
                    except Exception as exc:   # noqa: BLE001
                        registry_ref._fail(f"callback:{name}", exc)
                    yield fam

            with self._lock:
                self._callbacks[name] = fn
                self.registry.register(_Collector())
            if self._meter is not None:
                self._observe_otel(spec, fn)
        except Exception as exc:   # noqa: BLE001
            self._fail(f"callback:{name}", exc)

    # ── OpenTelemetry mirror ─────────────────────────────────────────────────

    def attach_otel(self, meter: Any) -> None:
        """Mirror every future write (and every callback gauge) to `meter`."""
        try:
            with self._lock:
                self._meter = meter
                for spec in CATALOG:
                    if spec.component != self.component or spec.callback:
                        continue
                    if spec.kind == COUNTER:
                        self._otel[spec.name] = meter.create_counter(spec.base, description=spec.help)
                    elif spec.kind == GAUGE:
                        self._otel[spec.name] = meter.create_gauge(spec.name, description=spec.help)
                    else:
                        self._otel[spec.name] = meter.create_histogram(
                            spec.name, description=spec.help,
                            explicit_bucket_boundaries_advisory=list(spec.buckets or ()))
                callbacks = dict(self._callbacks)
            for name, fn in callbacks.items():
                self._observe_otel(SPECS[name], fn)
        except Exception as exc:   # noqa: BLE001
            self._fail("attach_otel", exc)

    def _observe_otel(self, spec: Spec, fn) -> None:
        from opentelemetry.metrics import Observation

        def _cb(_options):
            try:
                return [Observation(float(v), {k: str(lab.get(k, "")) for k in spec.labels})
                        for lab, v in fn()]
            except Exception as exc:   # noqa: BLE001
                self._fail(f"otel-callback:{spec.name}", exc)
                return []

        self._meter.create_observable_gauge(spec.name, callbacks=[_cb], description=spec.help)

    def _mirror(self, spec: Spec, value: float, labels: dict[str, str]) -> None:
        inst = self._otel.get(spec.name)
        if inst is None:
            return
        if spec.kind == COUNTER:
            inst.add(value, labels)
        elif spec.kind == GAUGE:
            inst.set(value, labels)
        else:
            inst.record(value, labels)

    # ── reads / push ─────────────────────────────────────────────────────────

    def render(self) -> bytes:
        """Prometheus text exposition of this component's registry."""
        from prometheus_client import generate_latest
        return generate_latest(self.registry)

    def push_to_gateway(self, gateway: str, job: str, grouping_key: dict[str, str] | None = None,
                        timeout: float = 5.0, username: str = "", password: str = "", *,
                        replace: bool = False, include: "set[str] | None" = None,
                        exclude: "set[str] | None" = None) -> bool:
        """Push (a view of) the registry to a Pushgateway. Bounded; returns success, never raises.

        `replace=True` is PUT: the whole group is replaced, so a family this push
        does not carry (a namespace that had workloads last run and none now)
        disappears from the gateway. `replace=False` is POST (add): only the
        families in the push change. `include` / `exclude` select families by
        name (the family name has no `_total` suffix for counters).
        """
        try:
            from prometheus_client import pushadd_to_gateway, push_to_gateway
            from prometheus_client.exposition import basic_auth_handler

            handler = None
            if username:
                def handler(url, method, timeout, headers, data):   # noqa: E306
                    return basic_auth_handler(url, method, timeout, headers, data, username, password)
            kwargs: dict[str, Any] = {"job": job, "registry": _View(self.registry, include, exclude),
                                      "grouping_key": grouping_key or {}, "timeout": timeout}
            if handler is not None:
                kwargs["handler"] = handler
            (push_to_gateway if replace else pushadd_to_gateway)(gateway, **kwargs)
            return True
        except Exception as exc:   # noqa: BLE001
            _log.warning("[metrics] push to Pushgateway %s failed (ignored): %s", gateway, exc)
            return False


class _View:
    """A registry-shaped filter: exposes only the chosen metric families."""

    def __init__(self, registry: Any, include: "set[str] | None", exclude: "set[str] | None") -> None:
        self._registry, self._include, self._exclude = registry, include, exclude

    def collect(self):
        for family in self._registry.collect():
            if self._include is not None and family.name not in self._include:
                continue
            if self._exclude is not None and family.name in self._exclude:
                continue
            yield family


LAST_SUCCESS = "resource_updater_sync_last_success_timestamp_seconds"


# --------------------------------------------------------------------------- #
# Process-wide instance                                                        #
# --------------------------------------------------------------------------- #

_instance: Metrics | None = None
_instance_lock = threading.Lock()
_component = "sync"


def configure(component: str, *, strict: bool = False) -> Metrics:
    """Create the process-wide instance for `component` (replaces any prior one)."""
    global _instance, _component
    with _instance_lock:
        _component = component
        _instance = Metrics(component, strict=strict, process_metrics=(component == "webhook"))
        return _instance


def get() -> Metrics:
    """The process-wide instance (a `sync` one until `configure()` says otherwise)."""
    global _instance
    with _instance_lock:
        if _instance is None:
            _instance = Metrics(_component, process_metrics=(_component == "webhook"))
        return _instance


def ensure(component: str) -> Metrics:
    """The process-wide instance, (re)created if it belongs to another component."""
    with _instance_lock:
        current = _instance
    if current is not None and current.component == component:
        return current
    return configure(component)


# Module-level shorthands: `metrics.inc("name", outcome="x")` at a call site is
# one line and goes to whichever component this process is running as.

def inc(name: str, value: float = 1.0, **labels: Any) -> None:
    get().inc(name, value, **labels)


def gauge(name: str, value: float, **labels: Any) -> None:
    get().set(name, value, **labels)


def observe(name: str, value: float, **labels: Any) -> None:
    get().observe(name, value, **labels)
