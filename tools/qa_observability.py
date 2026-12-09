"""QA sections for the observability layer (metrics, traces, decision records).

Kept in its own module so the sections can be reviewed and rebased independently
of the very large `qa_params.py`; `qa_params.main()` runs `run()` once and folds
the failure count into its own. Each section is written fail-first like the rest
of the suite: it references the contract before the code satisfying it exists.
"""
from __future__ import annotations

import io
import json
import logging
import os
import re
import sys
import time
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from src import log as _log_module  # noqa: E402

_failures = 0
_PASS = "\033[32mPASS\033[0m"
_FAIL = "\033[31mFAIL\033[0m"
_SKIP = "\033[33mSKIP\033[0m"


def _check(label: str, got, expected) -> None:
    global _failures
    ok = got == expected
    if not ok:
        _failures += 1
    print(f"  [{_PASS if ok else _FAIL}] {label}")
    if not ok:
        print(f"      expected: {expected!r}")
        print(f"      got:      {got!r}")


def _section(title: str) -> None:
    print()
    print("=" * 80)
    print(title.center(80))
    print("=" * 80)


def _capture_json_logs():
    """Install the JSON formatter on a string buffer; returns (buffer, restore)."""
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(_log_module._JsonFormatter())
    handler.addFilter(_log_module._ContextFilter())
    root = logging.getLogger()
    prev_level, prev_handlers = root.level, list(root.handlers)
    root.handlers = [handler]
    root.setLevel(logging.DEBUG)

    def restore() -> None:
        root.handlers = prev_handlers
        root.setLevel(prev_level)

    return buf, restore


def _reset_telemetry() -> None:
    from src import metrics, telemetry
    telemetry.reset_for_tests()
    metrics.configure("sync", strict=True)
    _log_module.set_run_id(None)
    _log_module.clear_phase_hooks()


# --------------------------------------------------------------------------- #
# Telemetry core                                                               #
# --------------------------------------------------------------------------- #

def section_telemetry_settings() -> None:
    _section("telemetry — environment contract (OTEL_* honoured, off by default)")
    from src.telemetry import env_settings

    s = env_settings("sync", {})
    _check("[otel-env] no endpoint: traces off", s.traces, False)
    _check("[otel-env] no endpoint: metrics off", s.metrics, False)
    _check("[otel-env] default service name carries the component",
           s.service_name, "kube-resource-updater-sync")
    s = env_settings("webhook", {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://otel:4318"})
    _check("[otel-env] base endpoint turns traces on", s.traces, True)
    _check("[otel-env] base endpoint turns metrics on", s.metrics, True)
    s = env_settings("sync", {"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://t:4318/v1/traces"})
    _check("[otel-env] traces-only endpoint: traces on", s.traces, True)
    _check("[otel-env] traces-only endpoint: metrics off", s.metrics, False)
    s = env_settings("sync", {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://otel:4318",
                              "OTEL_SDK_DISABLED": "true"})
    _check("[otel-env] OTEL_SDK_DISABLED wins over an endpoint (traces)", s.traces, False)
    _check("[otel-env] OTEL_SDK_DISABLED wins over an endpoint (metrics)", s.metrics, False)
    s = env_settings("sync", {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://otel:4318",
                              "OTEL_TRACES_EXPORTER": "none"})
    _check("[otel-env] OTEL_TRACES_EXPORTER=none turns traces off", s.traces, False)
    _check("[otel-env] OTEL_TRACES_EXPORTER=none leaves metrics on", s.metrics, True)
    s = env_settings("sync", {"OTEL_SERVICE_NAME": "acme-kru"})
    _check("[otel-env] OTEL_SERVICE_NAME wins over the default", s.service_name, "acme-kru")
    s = env_settings("sync", {"OTEL_EXPORTER_OTLP_TIMEOUT": "1500"})
    _check("[otel-env] OTEL_EXPORTER_OTLP_TIMEOUT (ms) bounds the export", s.export_timeout_s, 1.5)
    _check("[otel-env] export timeout defaults to a short, bounded value",
           env_settings("sync", {}).export_timeout_s, 5.0)
    s = env_settings("sync", {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://o:4317",
                              "OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"})
    _check("[otel-env] unsupported protocol is called out, not silently ignored",
           any("grpc" in n for n in s.notes), True)


def section_telemetry_disabled_is_inert() -> None:
    _section("telemetry — disabled means zero exporter calls")
    from src import telemetry
    _reset_telemetry()
    span_exp = MagicMock(name="OTLPSpanExporter")
    metric_exp = MagicMock(name="OTLPMetricExporter")
    with patch("opentelemetry.exporter.otlp.proto.http.trace_exporter.OTLPSpanExporter", span_exp), \
         patch("opentelemetry.exporter.otlp.proto.http.metric_exporter.OTLPMetricExporter", metric_exp):
        telemetry.init("sync", environ={})
        with telemetry.span("kru.sync.run", kru__run_id="r1") as sp:
            sp.set(k8s__namespace__name="acme")
        telemetry.flush_metrics()
        telemetry.shutdown()
    _check("[otel-off] no span exporter constructed", span_exp.call_count, 0)
    _check("[otel-off] no metric exporter constructed", metric_exp.call_count, 0)
    _check("[otel-off] is_enabled() is False", telemetry.is_enabled(), False)
    _check("[otel-off] span() yields a usable no-op handle", sp.set(a=1) is sp, True)
    _check("[otel-off] no trace ids leak into logs", telemetry.current_ids(), {})

    _reset_telemetry()
    span_exp.reset_mock()
    with patch("opentelemetry.exporter.otlp.proto.http.trace_exporter.OTLPSpanExporter", span_exp):
        telemetry.init("sync", environ={"OTEL_EXPORTER_OTLP_ENDPOINT": "http://x:4318",
                                        "OTEL_SDK_DISABLED": "true"})
    _check("[otel-off] OTEL_SDK_DISABLED=true builds no exporter even with an endpoint",
           span_exp.call_count, 0)

    _reset_telemetry()
    with patch.object(telemetry, "_import_otel", side_effect=ImportError("not installed")):
        telemetry.init("sync", environ={"OTEL_EXPORTER_OTLP_ENDPOINT": "http://x:4318"})
        with telemetry.span("kru.x"):
            pass
    _check("[otel-off] missing SDK packages degrade to a no-op, not a crash",
           telemetry.is_enabled(), False)
    _reset_telemetry()


def section_telemetry_spans_and_correlation() -> None:
    _section("telemetry — spans nest, carry attributes, and correlate with logs")
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    from src import telemetry

    _reset_telemetry()
    exporter = InMemorySpanExporter()
    telemetry.init("sync", environ={}, span_exporter=exporter)
    _log_module.set_run_id("run-abc")
    buf, restore = _capture_json_logs()
    try:
        with telemetry.span("kru.sync.run", kru__run_id="run-abc") as root:
            with telemetry.span("kru.sync.workload", k8s__namespace__name="acme",
                                k8s__workload__name="api") as wl:
                ids_inside = telemetry.current_ids()
                logging.getLogger("t").info("hello")
                wl.set(kru__outcome="updated")
            root.set(kru__sync__workloads=1)
        try:
            with telemetry.span("kru.boom"):
                raise RuntimeError("caller bug")
        except RuntimeError:
            raised = True
        else:
            raised = False
    finally:
        restore()
    spans = {s.name: s for s in exporter.get_finished_spans()}
    _check("[otel-span] three spans exported", sorted(spans),
           ["kru.boom", "kru.sync.run", "kru.sync.workload"])
    child, parent = spans["kru.sync.workload"], spans["kru.sync.run"]
    _check("[otel-span] child is parented on the run span",
           child.parent.span_id, parent.context.span_id)
    _check("[otel-span] child shares the run's trace id",
           child.context.trace_id, parent.context.trace_id)
    _check("[otel-span] dotted attribute keys via __",
           child.attributes.get("k8s.namespace.name"), "acme")
    _check("[otel-span] attribute set after start is kept", child.attributes.get("kru.outcome"), "updated")
    _check("[otel-span] service.name defaults per component",
           parent.resource.attributes.get("service.name"), "kube-resource-updater-sync")
    _check("[otel-span] a caller's exception propagates through span()", raised, True)
    _check("[otel-span] ...and marks the span as errored",
           spans["kru.boom"].status.status_code.name, "ERROR")
    line = json.loads(buf.getvalue().strip().splitlines()[0])
    _check("[otel-log] log line carries run_id", line.get("run_id"), "run-abc")
    _check("[otel-log] log line carries the active trace_id", line.get("trace_id"), ids_inside["trace_id"])
    _check("[otel-log] log line carries the active span_id", line.get("span_id"), ids_inside["span_id"])
    _check("[otel-log] trace_id is 32 hex chars", bool(re.fullmatch(r"[0-9a-f]{32}", line["trace_id"])), True)
    _check("[otel-log] no trace ids after the spans closed", telemetry.current_ids(), {})
    telemetry.shutdown()
    _reset_telemetry()


def section_telemetry_failure_isolation() -> None:
    _section("telemetry — a broken or unreachable collector never fails the work")
    from opentelemetry.sdk.trace.export import SpanExporter
    from src import telemetry

    class Exploding(SpanExporter):
        def export(self, spans):
            raise RuntimeError("collector exploded")

        def shutdown(self):
            raise RuntimeError("collector exploded on shutdown")

    _reset_telemetry()
    telemetry.init("sync", environ={}, span_exporter=Exploding())
    result = []
    with telemetry.span("kru.work") as sp:
        result.append(42)
        sp.set(ok=True)
    telemetry.shutdown()
    _check("[otel-fail] work inside the span ran and returned", result, [42])
    _check("[otel-fail] exporter raising on export/shutdown did not propagate", True, True)

    # Real OTLP exporters pointed at a closed port: must not raise and must be bounded.
    _reset_telemetry()
    env = {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:9", "OTEL_EXPORTER_OTLP_TIMEOUT": "400",
           "KRU_TELEMETRY_FLUSH_TIMEOUT_SECONDS": "2"}
    t0 = time.monotonic()
    telemetry.init("sync", environ=env)
    _check("[otel-fail] endpoint set -> tracing active", telemetry.tracing_enabled(), True)
    with telemetry.span("kru.sync.run"):
        pass
    from src import metrics
    metrics.get().set("resource_updater_sync_run_duration_seconds", 1.0)
    telemetry.flush_metrics()
    telemetry.shutdown()
    elapsed = time.monotonic() - t0
    _check("[otel-fail] unreachable collector: init+flush+shutdown returned without raising", True, True)
    _check("[otel-fail] unreachable collector: bounded (< 8s with a 2s flush budget)", elapsed < 8.0, True)
    _reset_telemetry()

    # A failing span start (SDK raising) must not break the caller.
    _reset_telemetry()
    telemetry.init("sync", environ={}, span_exporter=MagicMock())
    from src.telemetry import _state
    _state.tracer = MagicMock()
    _state.tracer.start_span.side_effect = RuntimeError("tracer broke")
    out = []
    with telemetry.span("kru.x"):
        out.append(1)
    _check("[otel-fail] tracer raising on start_span is swallowed", out, [1])
    _reset_telemetry()


# --------------------------------------------------------------------------- #
# Metrics                                                                      #
# --------------------------------------------------------------------------- #

def _series(text: str) -> list[str]:
    return [ln for ln in text.splitlines() if ln and not ln.startswith("#")]


def section_metrics_catalog() -> None:
    _section("metrics — catalog, labels, exposition")
    from src import metrics

    names = {s.name for s in metrics.CATALOG}
    expected_webhook = [
        "resource_updater_webhook_admission_requests_total",
        "resource_updater_webhook_admission_duration_seconds",
        "resource_updater_webhook_patch_operations_total",
        "resource_updater_webhook_cache_objects",
        "resource_updater_webhook_cache_age_seconds",
        "resource_updater_webhook_watch_reconnects_total",
        "resource_updater_webhook_cert_expiry_seconds",
        "resource_updater_webhook_rollout_queue_depth",
        "resource_updater_webhook_rollout_restarts_total",
        "resource_updater_webhook_rollout_timeouts_total",
    ]
    for n in expected_webhook:
        _check(f"[metrics-catalog] {n}", n in names, True)
    expected_sync = [
        "resource_updater_sync_run_duration_seconds",
        "resource_updater_sync_last_success_timestamp_seconds",
        "resource_updater_sync_workloads",
        "resource_updater_sync_prometheus_queries",
        "resource_updater_sync_prometheus_query_duration_seconds",
        "resource_updater_sync_git_operations",
        "resource_updater_container_recommended_request",
        "resource_updater_container_oom_bump_applied",
    ]
    for n in expected_sync:
        _check(f"[metrics-catalog] {n}", n in names, True)
    _check("[metrics-catalog] every metric uses the resource_updater_ prefix",
           all(n.startswith("resource_updater_") for n in names), True)
    _check("[metrics-catalog] counters end in _total, nothing else does",
           all(s.name.endswith("_total") == (s.kind == "counter") for s in metrics.CATALOG), True)
    _check("[metrics-catalog] metric names are unique", len(names), len(metrics.CATALOG))
    _check("[metrics-catalog] per-container gauges carry namespace/workload/container/resource",
           metrics.SPECS["resource_updater_container_recommended_request"].labels,
           ("namespace", "workload", "container", "resource", "unit"))

    m = metrics.Metrics("webhook", strict=True)
    m.inc("resource_updater_webhook_admission_requests_total", outcome="patched", reason="")
    m.inc("resource_updater_webhook_admission_requests_total", 2, outcome="error", reason="patch_build_failed")
    m.observe("resource_updater_webhook_admission_duration_seconds", 0.004, outcome="patched")
    text = m.render().decode()
    _check("[metrics-expo] labelled counter rendered with its labels",
           'resource_updater_webhook_admission_requests_total{outcome="patched",reason=""} 1.0' in text, True)
    _check("[metrics-expo] counter increments accumulate",
           'resource_updater_webhook_admission_requests_total{outcome="error",reason="patch_build_failed"} 2.0' in text, True)
    _check("[metrics-expo] histogram buckets + sum + count rendered",
           all(f"resource_updater_webhook_admission_duration_seconds_{x}" in text
               for x in ("bucket", "sum", "count")), True)
    _check("[metrics-expo] webhook registry carries no sync metrics",
           "resource_updater_sync_" in text, False)
    _check("[metrics-expo] runtime (gc) metrics exposed when requested",
           "python_gc_objects_collected_total" in metrics.Metrics("webhook", process_metrics=True).render().decode(), True)
    _check("[metrics-expo] ...and absent by default",
           "python_gc_objects_collected_total" in metrics.Metrics("webhook").render().decode(), False)
    for bad, call in (
        ("unknown label", lambda: m.inc("resource_updater_webhook_admission_requests_total", outcome="x")),
        ("wrong kind", lambda: m.set("resource_updater_webhook_admission_requests_total", 1, outcome="x", reason="")),
        ("other component", lambda: m.set("resource_updater_sync_run_duration_seconds", 1)),
        ("unknown metric", lambda: m.inc("resource_updater_nope_total")),
    ):
        try:
            call()
            raised = False
        except Exception:
            raised = True
        _check(f"[metrics-strict] strict mode rejects {bad}", raised, True)
    lenient = metrics.Metrics("webhook", strict=False)
    lenient.inc("resource_updater_webhook_admission_requests_total", outcome="x")
    _check("[metrics-lenient] production mode drops a bad write instead of raising", True, True)

    # Callback gauges are sampled at scrape time.
    box = {"n": 3}
    m.callback_gauge("resource_updater_webhook_cache_objects", lambda: [({"cache": "resourceoverrides"}, box["n"])])
    _check("[metrics-callback] gauge sampled at scrape (3)",
           'resource_updater_webhook_cache_objects{cache="resourceoverrides"} 3.0' in m.render().decode(), True)
    box["n"] = 9
    _check("[metrics-callback] gauge re-sampled at next scrape (9)",
           'resource_updater_webhook_cache_objects{cache="resourceoverrides"} 9.0' in m.render().decode(), True)

    # OTel mirror: every write also reaches the meter.
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    sm = metrics.Metrics("sync", strict=True)
    sm.attach_otel(provider.get_meter("t"))
    sm.set("resource_updater_sync_workloads", 4, namespace="acme", outcome="updated", reason="")
    sm.observe("resource_updater_sync_prometheus_query_duration_seconds", 0.2, kind="cpu_request")
    data = reader.get_metrics_data()
    seen = {m_.name for rm in data.resource_metrics for sm_ in rm.scope_metrics for m_ in sm_.metrics}
    _check("[metrics-otel] gauge mirrored to OTLP", "resource_updater_sync_workloads" in seen, True)
    _check("[metrics-otel] histogram mirrored to OTLP",
           "resource_updater_sync_prometheus_query_duration_seconds" in seen, True)
    provider.shutdown()

    # Pushgateway: add-semantics, bounded, never raises.
    with patch("prometheus_client.pushadd_to_gateway") as push:
        ok = sm.push_to_gateway("http://pgw:9091", "kru", {"cluster": "c1"}, timeout=2)
    _check("[metrics-push] pushes with add semantics (POST) to the gateway", push.call_count, 1)
    _check("[metrics-push] success reported", ok, True)
    with patch("prometheus_client.pushadd_to_gateway", side_effect=OSError("connection refused")):
        ok = sm.push_to_gateway("http://127.0.0.1:9", "kru")
    _check("[metrics-push] an unreachable gateway returns False instead of raising", ok, False)


def run() -> int:
    """Run every observability section; returns the failure count."""
    section_telemetry_settings()
    section_telemetry_disabled_is_inert()
    section_telemetry_spans_and_correlation()
    section_telemetry_failure_isolation()
    section_metrics_catalog()
    return _failures


if __name__ == "__main__":
    sys.exit(1 if run() else 0)
