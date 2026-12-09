"""Optional OpenTelemetry wiring: traces and an OTLP metrics push.

Everything here is **off unless configured**, and **never fatal**. A sync or an
admission must not fail, slow down or change its outcome because a collector is
down, misconfigured or missing, so:

  - With no OTLP endpoint in the environment the SDK is never imported, never
    started and no exporter is built. `span()` is a no-op context manager.
  - Every call into the SDK is wrapped; a telemetry error is logged once at
    DEBUG and swallowed. Exceptions raised by the *caller's* code inside a
    `span()` block pass through untouched.
  - Exports are bounded: the OTLP exporters get a short timeout (default 5 s,
    `OTEL_EXPORTER_OTLP_TIMEOUT` wins) and `shutdown()` joins them in a daemon
    thread with a hard deadline, so a dead collector delays the end of a sync by
    at most `KRU_TELEMETRY_FLUSH_TIMEOUT_SECONDS` (default 5).

Configuration is the standard OpenTelemetry environment contract, so no new
`config.*` keys exist:

  OTEL_SDK_DISABLED                 "true" turns every signal off
  OTEL_EXPORTER_OTLP_ENDPOINT       base URL of an OTLP/HTTP collector (turns traces
                                    and metrics on); `..._TRACES_ENDPOINT` and
                                    `..._METRICS_ENDPOINT` select one signal
  OTEL_TRACES_EXPORTER / OTEL_METRICS_EXPORTER   "none" turns that signal off
  OTEL_SERVICE_NAME, OTEL_RESOURCE_ATTRIBUTES    resource identity
  OTEL_TRACES_SAMPLER(_ARG)         sampling (read by the SDK itself)
  OTEL_EXPORTER_OTLP_HEADERS / _TIMEOUT / _CERTIFICATE ...   read by the exporter
  OTEL_METRIC_EXPORT_INTERVAL       webhook metric push period (default 60 s)

Only OTLP over HTTP/protobuf is supported (the SDK exporter shipped here).
"""
from __future__ import annotations

import os
import secrets
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping

from . import log as _log_module

_log = _log_module.get(__name__)

DEFAULT_EXPORT_TIMEOUT_S = 5.0
DEFAULT_FLUSH_TIMEOUT_S = 5.0
# A sync is one short process: push metrics once, at the end. The reader's own
# periodic timer must therefore never fire first.
_SYNC_METRIC_INTERVAL_MS = 3_600_000
_WEBHOOK_METRIC_INTERVAL_MS = 60_000

_TRUE = ("1", "true", "yes", "on")


# --------------------------------------------------------------------------- #
# Settings                                                                     #
# --------------------------------------------------------------------------- #

@dataclass(frozen=True)
class Settings:
    """Telemetry switches resolved from the environment."""
    component: str
    service_name: str
    traces: bool
    metrics: bool
    export_timeout_s: float
    flush_timeout_s: float
    notes: tuple[str, ...] = field(default_factory=tuple)


def _truthy(value: str | None) -> bool:
    return (value or "").strip().lower() in _TRUE


def _float(value: str | None, default: float) -> float:
    try:
        parsed = float(value) if value not in (None, "") else default
    except ValueError:
        return default
    return parsed if parsed > 0 else default


def env_settings(component: str, environ: Mapping[str, str] | None = None) -> Settings:
    """Resolve which signals are on. Pure: reads only `environ`."""
    env = os.environ if environ is None else environ
    notes: list[str] = []
    disabled = _truthy(env.get("OTEL_SDK_DISABLED"))
    base = (env.get("OTEL_EXPORTER_OTLP_ENDPOINT") or "").strip()
    traces_ep = (env.get("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") or "").strip() or base
    metrics_ep = (env.get("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT") or "").strip() or base
    traces_exp = (env.get("OTEL_TRACES_EXPORTER") or "otlp").strip().lower()
    metrics_exp = (env.get("OTEL_METRICS_EXPORTER") or "otlp").strip().lower()
    for signal, exporter in (("traces", traces_exp), ("metrics", metrics_exp)):
        if exporter not in ("otlp", "none", ""):
            notes.append(f"OTEL_{signal.upper()}_EXPORTER={exporter!r} is not supported "
                         "(only 'otlp' and 'none'); that signal stays off")
    proto = (env.get("OTEL_EXPORTER_OTLP_PROTOCOL") or "http/protobuf").strip().lower()
    if proto not in ("http/protobuf", ""):
        notes.append(f"OTEL_EXPORTER_OTLP_PROTOCOL={proto!r} is not supported; "
                     "using http/protobuf (point the endpoint at the collector's HTTP port)")
    default_name = f"kube-resource-updater-{component}"
    return Settings(
        component=component,
        service_name=(env.get("OTEL_SERVICE_NAME") or "").strip() or default_name,
        traces=(not disabled) and bool(traces_ep) and traces_exp in ("otlp", ""),
        metrics=(not disabled) and bool(metrics_ep) and metrics_exp in ("otlp", ""),
        export_timeout_s=(_float(env.get("OTEL_EXPORTER_OTLP_TIMEOUT"), DEFAULT_EXPORT_TIMEOUT_S * 1000) / 1000
                          if env.get("OTEL_EXPORTER_OTLP_TIMEOUT") else DEFAULT_EXPORT_TIMEOUT_S),
        flush_timeout_s=_float(env.get("KRU_TELEMETRY_FLUSH_TIMEOUT_SECONDS"), DEFAULT_FLUSH_TIMEOUT_S),
        notes=tuple(notes),
    )


# --------------------------------------------------------------------------- #
# Process state                                                                #
# --------------------------------------------------------------------------- #

class _State:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.reset()

    def reset(self) -> None:
        self.initialized = False
        self.settings: Settings | None = None
        self.tracer: Any = None
        self.tracer_provider: Any = None
        self.meter_provider: Any = None
        self.otel: dict[str, Any] = {}      # lazily imported SDK symbols
        self.debug_logged: set[str] = set()


_state = _State()


def _swallow(where: str, exc: BaseException) -> None:
    """Telemetry errors are logged once per call site at DEBUG and dropped."""
    if where not in _state.debug_logged:
        _state.debug_logged.add(where)
        _log.debug("[telemetry] %s failed (ignored, telemetry is best-effort): %s", where, exc)


def is_enabled() -> bool:
    return _state.initialized and (_state.tracer is not None or _state.meter_provider is not None)


def tracing_enabled() -> bool:
    return _state.tracer is not None


def _import_otel() -> dict[str, Any]:
    """Import the SDK pieces we need. Raises ImportError when absent."""
    from opentelemetry import context as otel_context
    from opentelemetry import trace as otel_trace
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader

    return {
        "context": otel_context, "trace": otel_trace, "Resource": Resource,
        "TracerProvider": TracerProvider, "BatchSpanProcessor": BatchSpanProcessor,
        "SimpleSpanProcessor": SimpleSpanProcessor, "MeterProvider": MeterProvider,
        "PeriodicExportingMetricReader": PeriodicExportingMetricReader,
    }


def _resource(otel: dict[str, Any], settings: Settings, environ: Mapping[str, str]):
    attrs: dict[str, Any] = {"service.name": settings.service_name}
    declared = environ.get("OTEL_RESOURCE_ATTRIBUTES") or ""
    # A value the operator already set wins; only fill in what is missing.
    if "service.instance.id" not in declared:
        attrs["service.instance.id"] = environ.get("HOSTNAME") or f"{settings.component}-{secrets.token_hex(3)}"
    return otel["Resource"].create(attrs)


def init(
    component: str,
    *,
    environ: Mapping[str, str] | None = None,
    span_exporter: Any = None,
    metric_reader: Any = None,
) -> Settings:
    """Start telemetry for this process. Idempotent; never raises.

    `span_exporter` / `metric_reader` inject in-memory backends (tests). When
    given they enable that signal regardless of the environment.
    """
    env = os.environ if environ is None else environ
    settings = env_settings(component, env)
    with _state.lock:
        if _state.initialized:
            return _state.settings or settings
        _state.initialized = True
        _state.settings = settings
        for note in settings.notes:
            _log.warning("[telemetry] %s", note)
        want_traces = settings.traces or span_exporter is not None
        want_metrics = settings.metrics or metric_reader is not None
        if not (want_traces or want_metrics):
            _log_module.register_context_provider(current_ids)
            return settings
        try:
            otel = _import_otel()
        except ImportError as exc:
            _log.warning("[telemetry] an OTLP endpoint is configured but the OpenTelemetry "
                         "packages are not installed (%s); telemetry stays off", exc)
            return settings
        _state.otel = otel
        try:
            resource = _resource(otel, settings, env)
        except Exception as exc:   # noqa: BLE001 — never fatal
            _swallow("resource", exc)
            return settings
        if want_traces:
            _init_traces(otel, settings, resource, span_exporter)
        if want_metrics:
            _init_metrics(otel, settings, resource, metric_reader, component)
        _log_module.register_context_provider(current_ids)
        if is_enabled():
            _log.info("[telemetry] enabled for %s: traces=%s metrics=%s service=%s",
                      component, tracing_enabled(), _state.meter_provider is not None,
                      settings.service_name)
        return settings


def _init_traces(otel, settings: Settings, resource, span_exporter) -> None:
    try:
        # Sampler comes from OTEL_TRACES_SAMPLER. The SDK's own atexit shutdown is
        # off: `shutdown()` below owns the flush and bounds it.
        provider = otel["TracerProvider"](resource=resource, shutdown_on_exit=False)
        if span_exporter is not None:
            provider.add_span_processor(otel["SimpleSpanProcessor"](span_exporter))
        else:
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
            exporter = OTLPSpanExporter(timeout=settings.export_timeout_s)
            timeout_ms = int(settings.export_timeout_s * 1000)
            provider.add_span_processor(otel["BatchSpanProcessor"](
                exporter, export_timeout_millis=timeout_ms))
        _state.tracer_provider = provider
        _state.tracer = provider.get_tracer("kube-resource-updater")
    except Exception as exc:   # noqa: BLE001
        _swallow("init-traces", exc)
        _state.tracer = None


def _init_metrics(otel, settings: Settings, resource, metric_reader, component: str) -> None:
    try:
        if metric_reader is None:
            from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
            exporter = OTLPMetricExporter(timeout=settings.export_timeout_s)
            default_ms = _SYNC_METRIC_INTERVAL_MS if component == "sync" else _WEBHOOK_METRIC_INTERVAL_MS
            try:
                interval = int(os.environ.get("OTEL_METRIC_EXPORT_INTERVAL", default_ms))
            except ValueError:
                interval = default_ms
            metric_reader = otel["PeriodicExportingMetricReader"](
                exporter, export_interval_millis=interval,
                export_timeout_millis=int(settings.export_timeout_s * 1000))
        provider = otel["MeterProvider"](resource=resource, metric_readers=[metric_reader],
                                         shutdown_on_exit=False)
        _state.meter_provider = provider
        from . import metrics as _metrics
        _metrics.ensure(component).attach_otel(provider.get_meter("kube-resource-updater"))
    except Exception as exc:   # noqa: BLE001
        _swallow("init-metrics", exc)
        _state.meter_provider = None


def _bounded(fn: Callable[[], Any], timeout_s: float, name: str) -> None:
    """Run `fn` in a daemon thread and give up after `timeout_s`."""
    def _run() -> None:
        try:
            fn()
        except Exception as exc:   # noqa: BLE001
            _swallow(name, exc)

    t = threading.Thread(target=_run, name=f"kru-telemetry-{name}", daemon=True)
    t.start()
    t.join(timeout_s)
    if t.is_alive():
        _log.warning("[telemetry] %s did not finish within %.1fs; dropping the rest "
                     "(is the collector reachable?)", name, timeout_s)


def flush_metrics(timeout_s: float | None = None) -> None:
    """Push the OTLP metric reader now (the sync does this once, at the end)."""
    provider = _state.meter_provider
    if provider is None:
        return
    t = timeout_s if timeout_s is not None else (_state.settings.flush_timeout_s
                                                  if _state.settings else DEFAULT_FLUSH_TIMEOUT_S)
    _bounded(lambda: provider.force_flush(int(t * 1000)), t + 1.0, "metrics-flush")


def shutdown(timeout_s: float | None = None,
             extra: "list[tuple[str, Callable[[], Any]]] | None" = None) -> None:
    """Flush and stop every provider. Bounded, never raises, idempotent.

    Everything runs **in parallel** under ONE deadline (`timeout_s`, default
    `KRU_TELEMETRY_FLUSH_TIMEOUT_SECONDS` = 5 s): a hanging trace collector
    cannot eat the metrics' share, and the total time telemetry can add to the
    end of a process is that budget plus a fraction of a second, whatever the
    number of backends. `extra` are additional `(name, fn)` jobs (the sync's
    Pushgateway push) that share the same deadline.
    """
    with _state.lock:
        if not _state.initialized:
            return
        tp, mp = _state.tracer_provider, _state.meter_provider
        t = timeout_s if timeout_s is not None else (_state.settings.flush_timeout_s
                                                      if _state.settings else DEFAULT_FLUSH_TIMEOUT_S)
        _state.tracer = None
        _state.tracer_provider = None
        _state.meter_provider = None
    jobs: list[tuple[str, Callable[[], Any]]] = list(extra or [])
    for provider, name in ((tp, "traces"), (mp, "metrics")):
        if provider is not None:
            jobs.append((f"{name}-shutdown",
                         lambda p=provider: (p.force_flush(int(t * 1000)), p.shutdown())))
    _run_parallel(jobs, t)
    with _state.lock:
        _state.initialized = False


def _run_parallel(jobs: "list[tuple[str, Callable[[], Any]]]", timeout_s: float) -> None:
    """Run every job in its own daemon thread; give up on stragglers at the deadline."""
    threads = []
    for name, fn in jobs:
        def _run(fn=fn, name=name) -> None:
            try:
                fn()
            except Exception as exc:   # noqa: BLE001
                _swallow(name, exc)
        t = threading.Thread(target=_run, name=f"kru-telemetry-{name}", daemon=True)
        t.start()
        threads.append((name, t))
    deadline = time.monotonic() + timeout_s
    for name, t in threads:
        t.join(max(0.0, deadline - time.monotonic()))
        if t.is_alive():
            _log.warning("[telemetry] %s did not finish within %.1fs; dropping the rest "
                         "(is the backend reachable?)", name, timeout_s)


def reset_for_tests() -> None:
    """Drop all process state without exporting (QA only)."""
    with _state.lock:
        _state.reset()
    _log_module.clear_context_providers()


# --------------------------------------------------------------------------- #
# Spans                                                                        #
# --------------------------------------------------------------------------- #

class SpanHandle:
    """A started span. Safe to use when telemetry is off (every method no-ops)."""

    __slots__ = ("_span", "_token", "_ended")

    def __init__(self, span: Any = None, token: Any = None) -> None:
        self._span = span
        self._token = token
        self._ended = False

    def set(self, **attributes: Any) -> "SpanHandle":
        if self._span is not None:
            for key, value in attributes.items():
                if value is None:
                    continue
                try:
                    self._span.set_attribute(key.replace("__", "."), _attr(value))
                except Exception as exc:   # noqa: BLE001
                    _swallow("set-attribute", exc)
        return self

    def set_attributes(self, attributes: Mapping[str, Any]) -> "SpanHandle":
        return self.set(**{k.replace(".", "__"): v for k, v in attributes.items()})

    def error(self, exc: BaseException | str) -> None:
        """Mark the span errored with the exception TYPE only.

        `str(exc)` of an arbitrary exception can carry a credential (a failed
        subprocess echoes its argv; an HTTP error echoes a URL), and a span
        outlives the process in someone else's backend. Only exception classes
        that declare `telemetry_safe = True` (redacted by construction) keep
        their message. A plain string is taken to be written by us.
        """
        if self._span is None:
            return
        try:
            from opentelemetry.trace import Status, StatusCode
            if isinstance(exc, BaseException):
                kind = type(exc).__qualname__
                safe = getattr(exc, "telemetry_safe", False)
                text = f"{kind}: {str(exc)[:200]}" if safe else kind
                self._span.add_event("exception", {"exception.type": kind,
                                                   **({"exception.message": str(exc)[:200]} if safe else {})})
            else:
                text = str(exc)[:200]
            self._span.set_status(Status(StatusCode.ERROR, text))
        except Exception as inner:   # noqa: BLE001
            _swallow("span-error", inner)

    def end(self) -> None:
        if self._ended:
            return
        self._ended = True
        if self._span is None:
            return
        try:
            if self._token is not None:
                _state.otel["context"].detach(self._token)
        except Exception as exc:   # noqa: BLE001
            _swallow("detach", exc)
        try:
            self._span.end()
        except Exception as exc:   # noqa: BLE001
            _swallow("span-end", exc)

    def __enter__(self) -> "SpanHandle":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc is not None:
            self.error(exc)
        self.end()
        return False


_NOOP = SpanHandle()


def _attr(value: Any) -> Any:
    if isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        return _log_module.scrub_text(value)
    if isinstance(value, (list, tuple, set)):
        return [_log_module.scrub_text(str(v)) for v in value]
    return _log_module.scrub_text(str(value))


def start_span(name: str, **attributes: Any) -> SpanHandle:
    """Start a span and make it current. Pair with `.end()`, or use `span()`.

    Attribute keys use `__` for dots (`kru__run_id` -> `kru.run_id`) so they can
    be keyword arguments.
    """
    tracer = _state.tracer
    if tracer is None:
        return _NOOP
    try:
        otel = _state.otel
        sp = tracer.start_span(name)
        token = otel["context"].attach(otel["trace"].set_span_in_context(sp))
        handle = SpanHandle(sp, token)
    except Exception as exc:   # noqa: BLE001
        _swallow("start-span", exc)
        return _NOOP
    return handle.set(**attributes)


def span(name: str, **attributes: Any) -> SpanHandle:
    """`with span("kru.x", k8s__namespace__name=ns) as sp: ...` — no-op when off."""
    return start_span(name, **attributes)


def current_ids() -> dict[str, str]:
    """`{trace_id, span_id}` of the current span, or `{}` (log correlation)."""
    if _state.tracer is None:
        return {}
    try:
        ctx = _state.otel["trace"].get_current_span().get_span_context()
        if not ctx.is_valid:
            return {}
        return {"trace_id": format(ctx.trace_id, "032x"), "span_id": format(ctx.span_id, "016x")}
    except Exception as exc:   # noqa: BLE001
        _swallow("current-ids", exc)
        return {}


def new_run_id() -> str:
    return secrets.token_hex(6)
