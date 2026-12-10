"""Per-run accounting for the sync: spans, outcome counts and the final metric push.

The sync is a CronJob, so everything it reports is about *one run*. This module
collects that as the run goes (workload outcomes, Prometheus query timings,
write-back and git timings, guard stages that fired) and, at the end, writes it
to the metric facade, pushes it, and ends the trace.

Call sites elsewhere are single lines against module-level functions here.
Every one of them is a no-op when no run is active (tests, `explain`, the
webhook) and none can raise: observing a run must never change its result.

Span tree of a run:

    kru.sync.run
      kru.sync.discovery | kru.sync.recommend | kru.sync.result   (log phases)
        kru.sync.namespace                    one per namespace, in `recommend`
          kru.sync.workload                   one per workload
            kru.prometheus.query              PromQL, duration, series count
        kru.writeback.gitops | kru.writeback.direct
          kru.git.<clone|commit|push|...>     argv is never recorded (tokens)
          kru.git.mr                          opening / updating the MR
"""
from __future__ import annotations

import os
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Callable

from . import log as _log_module
from . import metrics as _metrics
from . import telemetry as _telemetry

_log = _log_module.get(__name__)

_TRUE = ("1", "true", "yes", "on")
DEFAULT_PER_CONTAINER_MAX = 2000

# Workload outcome vocabulary (metric label values and span attributes).
UPDATED, UNCHANGED, HELD, SKIPPED, ERROR = "updated", "unchanged", "held", "skipped", "error"


# Safety-signal vocabulary (label values of `resource_updater_sync_safety_signals`): the
# opt-in memory-safety and throttle features, and what each did for one container in the
# run. Anything else is counted as `other`, so the label set stays bounded.
_DECAY_RESULTS = ("stepped", "removed", "waiting", "no_event_time", "not_applicable")
SAFETY_SIGNALS: dict[str, tuple[str, ...]] = {
    # memPeakWindow: the limit was raised to the peak bound / was already above it / no data
    "mem_peak": ("raised", "covered", "no_data", "not_applicable"),
    # memNearMissPercent: a soft OOM took the bump / the sticky floor already covered it /
    # the peak stayed below the threshold / the same near-miss was already handled /
    # a real OOM of the same container took precedence / no limit series or timestamp /
    # the bump was taken back (shrinkOnly, the runaway-bump cap) / not applicable
    "near_miss": ("bumped", "covered", "below_threshold", "deduplicated", "superseded",
                  "no_signal", "suppressed", "not_applicable"),
    "oom_floor_decay": _DECAY_RESULTS,
    # cpuThrottleThresholdPercent
    # low_usage: throttled while using well under the limit; capped: cpuThrottleMaxBumps reached
    "cpu_throttle": ("bumped", "covered", "at_ceiling", "below_threshold", "insufficient_samples",
                     "no_signal", "no_limit", "low_usage", "capped", "suppressed", "not_applicable"),
    "throttle_floor_decay": _DECAY_RESULTS,
}


def _env_true(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    return default if raw is None else raw.strip().lower() in _TRUE


# --------------------------------------------------------------------------- #
# Accumulators                                                                 #
# --------------------------------------------------------------------------- #

@dataclass
class ContainerSummary:
    """What the per-container gauges need from one finished decision."""
    namespace: str
    workload: str
    container: str
    resource: str                   # cpu | memory
    current_request: float | None
    current_limit: float | None
    raw_request: float | None
    raw_limit: float | None
    recommended_request: float | None
    recommended_limit: float | None
    oom_bump_applied: bool
    unit: str                       # core | byte; values are stored in those units


@dataclass
class RunStats:
    run_id: str
    started: float = field(default_factory=time.monotonic)
    writeback_mode: str = ""
    dry_run: bool = False
    namespaces: int = 0
    discovered: Counter = field(default_factory=Counter)            # ns -> workloads
    workloads: Counter = field(default_factory=Counter)             # (ns, outcome, reason)
    clamps: Counter = field(default_factory=Counter)                # (ns, stage)
    hpa: Counter = field(default_factory=Counter)                   # (ns, outcome)
    safety: Counter = field(default_factory=Counter)                # (ns, signal, result)
    issues: Counter = field(default_factory=Counter)                # (ns, issue)
    queries: Counter = field(default_factory=Counter)               # (kind, result)
    query_seconds: list = field(default_factory=list)               # (kind, seconds)
    git_ops: Counter = field(default_factory=Counter)               # (op, outcome)
    git_seconds: list = field(default_factory=list)                 # (op, seconds)
    apply_results: Counter = field(default_factory=Counter)         # result
    phase_seconds: dict = field(default_factory=dict)
    writeback: tuple | None = None                                  # (mode, seconds, outcome)
    containers: list = field(default_factory=list)                  # ContainerSummary
    # ── scope state (one namespace span, one workload span at a time) ──
    _ns_span: Any = None
    _ns_name: str = ""
    _wl_span: Any = None
    _wl_ns: str = ""
    _wl_name: str = ""
    _wl_skip: str = ""
    _wl_error: str = ""
    _wl_decisions: list = field(default_factory=list)
    _phase_spans: list = field(default_factory=list)


_current: RunStats | None = None


def current() -> RunStats | None:
    return _current


def _safe(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Telemetry bookkeeping must never raise into the sync."""
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            return fn(*args, **kwargs)
        except Exception as exc:   # noqa: BLE001
            _telemetry._swallow(fn.__name__, exc)
            return None
    wrapper.__name__ = fn.__name__
    wrapper.__doc__ = fn.__doc__
    return wrapper


# --------------------------------------------------------------------------- #
# Run lifecycle                                                                #
# --------------------------------------------------------------------------- #

def observed_sync(fn: Callable[[], int]) -> int:
    """Run `fn` (the sync) as one observed run and return its exit code."""
    global _current
    _telemetry.init("sync")
    run_id = _telemetry.new_run_id()
    _log_module.set_run_id(run_id)
    stats = RunStats(run_id=run_id)
    _current = stats
    _log_module.add_phase_hook(_phase_hook)
    root = _telemetry.span("kru.sync.run", kru__run_id=run_id)   # first, so [run] carries the trace id
    _log.info("[run] id=%s", run_id)
    rc = 1
    try:
        rc = fn()
        return rc
    except BaseException as exc:
        root.error(exc)
        raise
    finally:
        status = "success" if rc == 0 else "failed"
        _safe(_close_run)(stats, root, status)
        _current = None
        _log_module.clear_phase_hooks()
        _log_module.set_run_id(None)


def _close_run(stats: RunStats, root, status: str) -> None:
    end_workload()
    _end_namespace(stats)
    for sp in reversed(stats._phase_spans):
        sp.end()
    duration = time.monotonic() - stats.started
    root.set(kru__outcome=status, kru__writeback__mode=stats.writeback_mode or None,
             kru__namespaces=stats.namespaces,
             kru__workloads=sum(stats.discovered.values()),
             kru__duration_seconds=round(duration, 3))
    _safe(_publish)(stats, status, duration)
    # Logged while the root span is still current, so it carries the run's trace id.
    _log.info("[run-summary] %s",
              _summary_line(stats, status, duration),
              extra=_summary_fields(stats, status, duration))
    root.end()
    push = _safe(_push_job)(status)
    # One shared deadline for the Pushgateway push and every OTLP flush/shutdown.
    _telemetry.shutdown(extra=[("pushgateway", push)] if push else None)


def _outcome_totals(stats: RunStats) -> dict[str, int]:
    totals: Counter = Counter()
    for (_ns, outcome, _reason), n in stats.workloads.items():
        totals[outcome] += n
    return dict(totals)


def _summary_fields(stats: RunStats, status: str, duration: float) -> dict[str, Any]:
    return {"status": status, "duration_seconds": round(duration, 3),
            "namespaces": stats.namespaces, "workloads_discovered": sum(stats.discovered.values()),
            "workload_outcomes": _outcome_totals(stats),
            "prometheus_queries": sum(stats.queries.values()),
            "prometheus_query_errors": sum(n for (_k, r), n in stats.queries.items() if r == "error"),
            "owner_conflicts": stats.apply_results.get("owner_conflicts", 0)}


def _summary_line(stats: RunStats, status: str, duration: float) -> str:
    totals = _outcome_totals(stats)
    parts = " ".join(f"{k}={v}" for k, v in sorted(totals.items())) or "no workloads"
    return (f"{status} in {duration:.1f}s: {stats.namespaces} ns, "
            f"{sum(stats.discovered.values())} workloads ({parts}), "
            f"{sum(stats.queries.values())} Prometheus queries"
            + (f", {stats.apply_results['owner_conflicts']} owner conflict(s)"
               if stats.apply_results.get("owner_conflicts") else ""))


@_safe
def configure_run(*, writeback_mode: str = "", dry_run: bool = False) -> None:
    if _current is not None:
        _current.writeback_mode = writeback_mode
        _current.dry_run = dry_run


# ── phases (driven by log.phase_ctx) ─────────────────────────────────────────

def _phase_hook(event: str, name: str) -> None:
    stats = _current
    if stats is None:
        return
    try:
        if event == "enter":
            stats._phase_spans.append(_PhaseSpan(name, _telemetry.span(f"kru.sync.{name}")))
        elif stats._phase_spans:
            ph = stats._phase_spans.pop()
            if ph.name == "recommend":
                end_workload()
                _end_namespace(stats)
            ph.close(stats)
    except Exception as exc:   # noqa: BLE001
        _telemetry._swallow("phase-hook", exc)


class _PhaseSpan:
    def __init__(self, name: str, span) -> None:
        self.name, self.span, self.t0 = name, span, time.monotonic()

    def close(self, stats: RunStats) -> None:
        stats.phase_seconds[self.name] = stats.phase_seconds.get(self.name, 0.0) + (time.monotonic() - self.t0)
        self.span.end()

    def end(self) -> None:   # used when the run closes with a phase still open
        self.span.end()


# --------------------------------------------------------------------------- #
# Discovery-side counts                                                        #
# --------------------------------------------------------------------------- #

@_safe
def note_namespaces(count: int) -> None:
    if _current is not None:
        _current.namespaces = count


@_safe
def note_discovered(workloads) -> None:
    """`workloads`: iterable of objects with a `.namespace`."""
    if _current is not None:
        for w in workloads:
            _current.discovered[w.namespace] += 1


@_safe
def namespace_issue(namespace: str, issue: str) -> None:
    if _current is not None:
        _current.issues[(namespace, issue)] += 1


@_safe
def workload_skipped(namespace: str, reason: str) -> None:
    """A workload dropped before any computation (counted as outcome `skipped`)."""
    if _current is not None:
        _current.workloads[(namespace, SKIPPED, reason)] += 1


# --------------------------------------------------------------------------- #
# Workload / namespace scopes (called from the build loop)                     #
# --------------------------------------------------------------------------- #

@_safe
def begin_workload(rec) -> None:
    """Open this workload's span (closing the previous one, and its namespace if it changed)."""
    stats = _current
    if stats is None:
        return
    end_workload()
    if rec.namespace != stats._ns_name:
        _end_namespace(stats)
        stats._ns_name = rec.namespace
        stats._ns_span = _telemetry.span("kru.sync.namespace", k8s__namespace__name=rec.namespace)
    stats._wl_ns, stats._wl_name, stats._wl_skip = rec.namespace, rec.target_name, ""
    stats._wl_error = ""
    stats._wl_decisions = []
    stats._wl_span = _telemetry.span(
        "kru.sync.workload", k8s__namespace__name=rec.namespace,
        k8s__workload__name=rec.target_name, k8s__workload__kind=rec.target_kind,
        kru__containers=len(getattr(rec, "containers", []) or []))


@_safe
def skip_workload(reason: str) -> None:
    """Record why the current workload produced nothing (first reason wins)."""
    if _current is not None and not _current._wl_skip:
        _current._wl_skip = reason


@_safe
def workload_failed(exc: BaseException | None = None, reason: str = "workload_error") -> None:
    """The current workload's computation raised (outcome `error`, reason `workload_error`).

    Counted apart from `skipped` and from a failed Prometheus query. The span is
    marked with the exception TYPE only (the message may carry a secret).
    """
    stats = _current
    if stats is None:
        return
    stats._wl_error = reason
    if exc is not None and stats._wl_span is not None:
        stats._wl_span.error(exc)


@_safe
def register_decision(decision) -> None:
    if _current is not None:
        _current._wl_decisions.append(decision)


@_safe
def hpa_outcome(namespace: str, outcome: str) -> None:
    """Count what the HPA-aware step did for one workload (workloads with no
    autoscaler in play are not counted). `outcome` is mapped onto the fixed
    vocabulary `hpa.HPA_OUTCOMES`, so the label set stays bounded."""
    from .hpa import HPA_OUTCOMES
    if _current is None or outcome in ("none", "ignore"):
        return
    _current.hpa[(namespace, outcome if outcome in HPA_OUTCOMES else "other")] += 1


@_safe
def safety_signal(namespace: str, signal: str, result: str) -> None:
    """Count what one safety feature did for one container (fixed vocabulary
    `SAFETY_SIGNALS`; an unknown signal is ignored, an unknown result is `other`)."""
    if _current is None or signal not in SAFETY_SIGNALS:
        return
    _current.safety[(namespace, signal, result if result in SAFETY_SIGNALS[signal] else "other")] += 1


@_safe
def end_workload() -> None:
    """Classify the current workload, count it, end its span. Idempotent."""
    stats = _current
    if stats is None or stats._wl_span is None:
        return
    outcome, reason = classify_workload(stats._wl_decisions, stats._wl_skip, stats._wl_error)
    ns = stats._wl_ns
    stats.workloads[(ns, outcome, reason)] += 1
    for d in stats._wl_decisions:
        if d.outcome == "error":
            continue   # an aborted decision describes no applied guard
        for stage in d.fired_stages():
            stats.clamps[(ns, stage)] += 1
        stats.containers.extend(d.summaries())
    stats._wl_span.set(kru__outcome=outcome, kru__reason=reason or None)
    stats._wl_span.end()
    stats._wl_span = None
    stats._wl_decisions = []
    stats._wl_skip = ""
    stats._wl_error = ""


@_safe
def end_scopes() -> None:
    """End the current workload span AND its namespace span (call when a build loop is done,
    so whatever runs next, e.g. write-back, is a child of the phase and not of a namespace)."""
    end_workload()
    if _current is not None:
        _end_namespace(_current)
        _current._ns_name = ""


def _end_namespace(stats: RunStats) -> None:
    if stats._ns_span is not None:
        stats._ns_span.end()
        stats._ns_span = None


def classify_workload(decisions: list, forced_skip: str = "",
                      forced_error: str = "") -> tuple[str, str]:
    """Workload outcome from its container decisions (see module docstring of `decisions`).

    Priority: a workload-level error > an explicit skip reason > emitted-and-changed
    (updated) > held (a sample-quality hold, or `apply_threshold` when the deadband
    kept the live values) >
    emitted-and-equal (unchanged) > every container omitted (error when a
    Prometheus query failed, else skipped).
    """
    if forced_error:
        return ERROR, forced_error
    if forced_skip and not decisions:
        return SKIPPED, forced_skip
    if not decisions:
        return SKIPPED, "no_containers"
    emitted = [d for d in decisions if d.outcome == "emitted"]
    held = [d for d in decisions if d.outcome == "held"]
    if any(d.changed for d in emitted):
        return UPDATED, ""
    if held:
        return HELD, held[0].reason
    if emitted:
        return UNCHANGED, ""
    reasons = [d.reason for d in decisions]
    if "prometheus_query_failed" in reasons:
        return ERROR, "prometheus_query_failed"
    return SKIPPED, reasons[0] if reasons else "no_containers"


# --------------------------------------------------------------------------- #
# Prometheus queries                                                           #
# --------------------------------------------------------------------------- #

class _QueryObs:
    __slots__ = ("kind", "namespace", "container", "t0", "span")

    def __init__(self, kind: str, namespace: str, container: str, promql: str) -> None:
        self.kind, self.namespace, self.container = kind, namespace, container
        self.t0 = time.perf_counter()
        self.span = _telemetry.span(
            "kru.prometheus.query", db__system="prometheus", db__statement=promql,
            kru__query__kind=kind, k8s__namespace__name=namespace or None,
            k8s__container__name=container or None)

    def finish(self, *, series: int | None = None, error: BaseException | None = None) -> None:
        elapsed = time.perf_counter() - self.t0
        result = "error" if error is not None else ("empty" if not series else "ok")
        try:
            self.span.set(kru__query__series=series, kru__query__result=result,
                          kru__query__duration_ms=round(elapsed * 1000, 1))
            if error is not None:
                self.span.error(error)
            self.span.end()
            stats = _current
            if stats is not None:
                stats.queries[(self.kind, result)] += 1
                stats.query_seconds.append((self.kind, elapsed))
            from . import decisions as _decisions
            _decisions.note_query(self.kind, result, elapsed, series)
        except Exception as exc:   # noqa: BLE001
            _telemetry._swallow("query-finish", exc)


def observe_query(kind: str, namespace: str, container: str, promql: str) -> _QueryObs:
    """Start observing one Prometheus instant query. Never raises."""
    try:
        return _QueryObs(kind, namespace, container, promql)
    except Exception as exc:   # noqa: BLE001
        _telemetry._swallow("observe-query", exc)
        return _NullQuery()   # type: ignore[return-value]


class _NullQuery:
    def finish(self, **_kwargs: Any) -> None:
        return None


# --------------------------------------------------------------------------- #
# Write-back and git                                                           #
# --------------------------------------------------------------------------- #

class _WritebackObs:
    def __init__(self, mode: str) -> None:
        self.mode, self.outcome = mode, "error"
        self.t0 = time.monotonic()
        self.span = _telemetry.span(f"kru.writeback.{mode}", kru__writeback__mode=mode)

    def result(self, value):
        """Record the outcome from the write-back's return value and pass it through."""
        self.outcome = "applied" if value else "noop"
        return value

    def __enter__(self) -> "_WritebackObs":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        try:
            elapsed = time.monotonic() - self.t0
            if exc is None and self.outcome == "error":
                self.outcome = "noop"
            self.span.set(kru__outcome=self.outcome)
            if exc is not None:
                self.span.error(exc)
            self.span.end()
            if _current is not None:
                _current.writeback = (self.mode, elapsed, self.outcome)
        except Exception as inner:   # noqa: BLE001
            _telemetry._swallow("writeback-exit", inner)
        return False


def writeback(mode: str) -> _WritebackObs:
    """`with runstats.writeback("gitops") as wb: return wb.result(...)`."""
    return _WritebackObs(mode)


def git_operation_name(argv: list[str]) -> str:
    """The git subcommand of `argv` (`clone`, `commit`, ...), never the arguments.

    `-C <dir>` and `-c <k=v>` are skipped. Anything that is not git is `other`;
    argv itself is deliberately not recorded anywhere: it can carry a token.
    """
    if not argv or os.path.basename(str(argv[0])) != "git":
        return "other"
    i = 1
    while i < len(argv):
        tok = str(argv[i])
        if tok in ("-C", "-c"):
            i += 2
        elif tok.startswith("-"):
            i += 1
        else:
            return tok if tok.isalnum() or tok.replace("-", "").isalnum() else "other"
    return "other"


# Exit codes that ANSWER a question instead of reporting a failure, per command:
# `git diff --quiet` / `--exit-code` exit 1 when there are differences,
# `ls-remote --exit-code` 2 when the ref is absent, `show-ref` / `rev-parse --verify`
# 1 / 128 when it does not exist. Anything else non-zero is a real failure.
def _expected_exit_codes(op: str, argv: list[str]) -> set[int]:
    flags = {str(a) for a in argv}
    if op == "diff" and flags & {"--quiet", "--exit-code"}:
        return {0, 1}
    if op == "ls-remote" and "--exit-code" in flags:
        return {0, 2}
    if op == "show-ref" and flags & {"--verify", "--quiet", "--exists"}:
        return {0, 1}
    if op == "rev-parse" and "--verify" in flags and "--quiet" in flags:
        return {0, 1}
    return {0}


class _GitObs:
    def __init__(self, op: str, argv: list[str] | None = None) -> None:
        self.op, self.outcome = op, "error"
        self._expected = _expected_exit_codes(op, argv or [])
        self.t0 = time.monotonic()
        self.span = _telemetry.span(f"kru.git.{op}", kru__git__op=op)

    def result(self, completed):
        rc = getattr(completed, "returncode", 0)
        self.outcome = "ok" if rc in self._expected else "nonzero"
        return completed

    def __enter__(self) -> "_GitObs":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        try:
            elapsed = time.monotonic() - self.t0
            if exc is None and self.outcome == "error":
                self.outcome = "ok"
            self.span.set(kru__outcome=self.outcome)
            if exc is not None:
                self.span.error(type(exc).__name__)
            self.span.end()
            if _current is not None:
                _current.git_ops[(self.op, self.outcome)] += 1
                _current.git_seconds.append((self.op, elapsed))
        except Exception as inner:   # noqa: BLE001
            _telemetry._swallow("git-exit", inner)
        return False


def git_op(argv: list[str] | None = None, *, op: str | None = None) -> _GitObs:
    """`with runstats.git_op(argv) as g: return g.result(subprocess.run(...))`."""
    return _GitObs(op or git_operation_name(argv or []), argv)


@_safe
def note_apply_results(*, applied: int, unchanged: int, failed: int, deleted: int,
                       owner_conflicts: int = 0) -> None:
    if _current is not None:
        for name, n in (("applied", applied), ("unchanged", unchanged),
                        ("failed", failed), ("deleted", deleted),
                        ("owner_conflicts", owner_conflicts)):
            _current.apply_results[name] += n


# --------------------------------------------------------------------------- #
# Publishing                                                                   #
# --------------------------------------------------------------------------- #

def per_container_enabled() -> bool:
    return _env_true("KRU_METRICS_PER_CONTAINER", False)


def _per_container_max() -> int:
    try:
        return max(0, int(os.environ.get("KRU_METRICS_PER_CONTAINER_MAX", DEFAULT_PER_CONTAINER_MAX)))
    except ValueError:
        return DEFAULT_PER_CONTAINER_MAX


def _publish(stats: RunStats, status: str, duration: float) -> None:
    m = _metrics.ensure("sync")
    now = time.time()
    m.set("resource_updater_sync_run_success", 1.0 if status == "success" else 0.0)
    m.set("resource_updater_sync_last_run_timestamp_seconds", now)
    if status == "success":
        m.set("resource_updater_sync_last_success_timestamp_seconds", now)
    m.set("resource_updater_sync_run_duration_seconds", duration)
    for phase, secs in sorted(stats.phase_seconds.items()):
        m.set("resource_updater_sync_phase_duration_seconds", secs, phase=phase)
    m.set("resource_updater_sync_namespaces", stats.namespaces)
    for ns, n in sorted(stats.discovered.items()):
        m.set("resource_updater_sync_workloads_discovered", n, namespace=ns)
    for (ns, outcome, reason), n in sorted(stats.workloads.items()):
        m.set("resource_updater_sync_workloads", n, namespace=ns, outcome=outcome, reason=reason)
    for (ns, stage), n in sorted(stats.clamps.items()):
        m.set("resource_updater_sync_clamps_fired", n, namespace=ns, stage=stage)
    for (ns, outcome), n in sorted(stats.hpa.items()):
        m.set("resource_updater_sync_hpa_workloads", n, namespace=ns, outcome=outcome)
    for (ns, signal, result), n in sorted(stats.safety.items()):
        m.set("resource_updater_sync_safety_signals", n, namespace=ns, signal=signal, result=result)
    try:
        from . import prometheus as _prom
        for ns in sorted(_prom.query_error_namespaces()):
            stats.issues[(ns, "prometheus_query_failed")] += 1
    except Exception as exc:   # noqa: BLE001
        _telemetry._swallow("query-error-namespaces", exc)
    for (ns, issue), n in sorted(stats.issues.items()):
        m.set("resource_updater_sync_namespace_issues", n, namespace=ns, issue=issue)
    for (kind, result), n in sorted(stats.queries.items()):
        m.set("resource_updater_sync_prometheus_queries", n, kind=kind, result=result)
    for kind, secs in stats.query_seconds:
        m.observe("resource_updater_sync_prometheus_query_duration_seconds", secs, kind=kind)
    if stats.writeback is not None:
        mode, secs, outcome = stats.writeback
        m.set("resource_updater_sync_writeback_duration_seconds", secs, mode=mode)
        m.set("resource_updater_sync_writeback_result", 1.0, mode=mode, outcome=outcome)
    for (op, outcome), n in sorted(stats.git_ops.items()):
        m.set("resource_updater_sync_git_operations", n, op=op, outcome=outcome)
    for op, secs in stats.git_seconds:
        m.observe("resource_updater_sync_git_operation_duration_seconds", secs, op=op)
    for result, n in sorted(stats.apply_results.items()):
        m.set("resource_updater_sync_apply_results", n, result=result)
    if per_container_enabled():
        _publish_containers(m, stats)


def _publish_containers(m, stats: RunStats) -> None:
    """Publish per-container gauges, capped by CONTAINERS (both resources of a kept
    container stay together), in a deterministic order: namespace, workload, container."""
    limit = _per_container_max()
    keys = sorted({(r.namespace, r.workload, r.container) for r in stats.containers})
    if len(keys) > limit:
        _log.warning("[metrics] %d containers exceed KRU_METRICS_PER_CONTAINER_MAX=%d; publishing "
                     "the first %d in namespace/workload/container order (raise the cap or disable "
                     "the switch)", len(keys), limit, limit)
        keep = set(keys[:limit])
        rows = [r for r in stats.containers if (r.namespace, r.workload, r.container) in keep]
    else:
        rows = stats.containers
    res_labels = ("namespace", "workload", "container", "resource", "unit")
    for r in rows:
        lab = dict(zip(res_labels, (r.namespace, r.workload, r.container, r.resource, r.unit)))
        for name, val in (("current_request", r.current_request), ("current_limit", r.current_limit),
                          ("prometheus_request_raw", r.raw_request), ("prometheus_limit_raw", r.raw_limit),
                          ("recommended_request", r.recommended_request),
                          ("recommended_limit", r.recommended_limit)):
            if val is not None:
                m.set(f"resource_updater_container_{name}", val, **lab)
        if r.current_request and r.recommended_request is not None:
            m.set("resource_updater_container_request_delta_ratio",
                  r.recommended_request / r.current_request - 1, **lab)
        if r.current_limit and r.recommended_limit is not None:
            m.set("resource_updater_container_limit_delta_ratio",
                  r.recommended_limit / r.current_limit - 1, **lab)
        if r.resource == "memory":
            m.set("resource_updater_container_oom_bump_applied", 1.0 if r.oom_bump_applied else 0.0,
                  namespace=r.namespace, workload=r.workload, container=r.container)


def _push_job(status: str) -> "Callable[[], bool] | None":
    """The Pushgateway push as a job for `telemetry.shutdown(extra=...)`, or None.

    Two groups, so the gateway only ever describes the latest run:
      - the run's metrics are PUT (replace the whole group): a family the run did
        not produce (no workloads this time) is cleared, not left stale;
      - `last_success_timestamp_seconds` is POSTed to its own group
        (`kind="last_success"`), and only when the run succeeded, so a failed or
        early-return run never erases it.
    """
    url = (os.environ.get("KRU_PUSHGATEWAY_URL") or "").strip()
    if not url:
        return None
    grouping = {}
    for pair in (os.environ.get("KRU_PUSHGATEWAY_GROUPING") or "").split(","):
        if "=" in pair:
            k, _, v = pair.partition("=")
            if k.strip():
                grouping[k.strip()] = v.strip()
    try:
        timeout = float(os.environ.get("KRU_PUSHGATEWAY_TIMEOUT_SECONDS", "5"))
    except ValueError:
        timeout = 5.0
    settings = _telemetry._state.settings
    budget = settings.flush_timeout_s if settings else _telemetry.DEFAULT_FLUSH_TIMEOUT_S
    timeout = min(timeout, budget)   # a request never outlives the shared exit budget
    job = os.environ.get("KRU_PUSHGATEWAY_JOB") or "kube-resource-updater"
    auth = {"username": os.environ.get("KRU_PUSHGATEWAY_USERNAME", ""),
            "password": os.environ.get("KRU_PUSHGATEWAY_PASSWORD", "")}
    m = _metrics.ensure("sync")

    def push() -> bool:
        ok = m.push_to_gateway(url, job, grouping, timeout=timeout, replace=True,
                               exclude={_metrics.LAST_SUCCESS}, **auth)
        if ok and status == "success":
            ok = m.push_to_gateway(url, job, {**grouping, "kind": "last_success"}, timeout=timeout,
                                   include={_metrics.LAST_SUCCESS}, **auth)
        _log.info("[metrics] Pushgateway push %s", "ok" if ok else "failed (ignored)")
        return ok
    return push
