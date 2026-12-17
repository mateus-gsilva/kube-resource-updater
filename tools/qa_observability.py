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
import subprocess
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

    calls = {"export": 0, "shutdown": 0}

    class Exploding(SpanExporter):
        def export(self, spans):
            calls["export"] += 1
            raise RuntimeError("collector exploded")

        def shutdown(self):
            calls["shutdown"] += 1
            raise RuntimeError("collector exploded on shutdown")

    _reset_telemetry()
    logging.getLogger("opentelemetry").setLevel(logging.CRITICAL)   # expected exporter noise
    telemetry.init("sync", environ={}, span_exporter=Exploding())
    result, escaped = [], None
    try:
        with telemetry.span("kru.work") as sp:
            result.append(42)
            sp.set(ok=True)
        telemetry.shutdown()
    except BaseException as exc:   # noqa: BLE001
        escaped = exc
    _check("[otel-fail] work inside the span ran and returned", result, [42])
    _check("[otel-fail] the exporter really was exercised (export and shutdown both called and raised)",
           (calls["export"] >= 1, calls["shutdown"] >= 1), (True, True))
    _check("[otel-fail] ...and nothing escaped into the caller", escaped, None)

    # Real OTLP exporters pointed at a closed port: must not raise and must be bounded.
    _reset_telemetry()
    env = {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:9", "OTEL_EXPORTER_OTLP_TIMEOUT": "400",
           "KRU_TELEMETRY_FLUSH_TIMEOUT_SECONDS": "2"}
    t0 = time.monotonic()
    escaped = None
    try:
        with patch.dict(os.environ, env):
            telemetry.init("sync", environ=env)
            _check("[otel-fail] endpoint set -> tracing active", telemetry.tracing_enabled(), True)
            with telemetry.span("kru.sync.run"):
                pass
            from src import metrics
            metrics.get().set("resource_updater_sync_run_duration_seconds", 1.0)
            telemetry.flush_metrics()
            telemetry.shutdown()
    except BaseException as exc:   # noqa: BLE001
        escaped = exc
    elapsed = time.monotonic() - t0
    _check("[otel-fail] unreachable collector: init+flush+shutdown raised nothing", escaped, None)
    _check("[otel-fail] unreachable collector: bounded (< 8s with a 2s flush budget)", elapsed < 8.0, True)
    _reset_telemetry()

    # Real OTLP/HTTP wire: spans and metrics reach a collector, with the configured headers.
    import http.server
    import threading
    got: list = []

    class Collector(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            n = int(self.headers.get("Content-Length", 0))
            got.append((self.path, self.headers.get("X-Scope-OrgID"), self.headers.get("Content-Type"),
                        len(self.rfile.read(n))))
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *a):
            pass

    srv = http.server.HTTPServer(("127.0.0.1", 0), Collector)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    _reset_telemetry()
    env = {"OTEL_EXPORTER_OTLP_ENDPOINT": f"http://127.0.0.1:{srv.server_port}",
           "OTEL_EXPORTER_OTLP_HEADERS": "X-Scope-OrgID=acme", "OTEL_EXPORTER_OTLP_TIMEOUT": "2000"}
    with patch.dict(os.environ, env):   # the exporters read their own OTEL_* variables
        telemetry.init("sync", environ=env)
        with telemetry.span("kru.sync.run"):
            pass
        metrics.get().set("resource_updater_sync_run_duration_seconds", 1.5)
        telemetry.flush_metrics()
        telemetry.shutdown()
    srv.shutdown()
    paths = sorted({g[0] for g in got})
    _check("[otel-wire] traces and metrics both reach the collector over OTLP/HTTP",
           paths, ["/v1/metrics", "/v1/traces"])
    _check("[otel-wire] OTEL_EXPORTER_OTLP_HEADERS (tenant header) is sent", {g[1] for g in got}, {"acme"})
    _check("[otel-wire] payload is protobuf", {g[2] for g in got}, {"application/x-protobuf"})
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


def section_telemetry_collector_down_is_one_warning() -> None:
    _section("telemetry — an unreachable collector costs one WARNING, never an ERROR")
    from src import telemetry

    class _Keep(logging.Handler):
        def __init__(self) -> None:
            super().__init__(logging.DEBUG)
            self.records: list[logging.LogRecord] = []

        def emit(self, record: logging.LogRecord) -> None:
            self.records.append(record)

    def _run(component: str, env: dict) -> list:
        keep = _Keep()
        root = logging.getLogger()
        prev_level, prev_handlers = root.level, list(root.handlers)
        root.handlers, root.level = [keep], logging.DEBUG
        # An earlier section parks the SDK logger at CRITICAL; start from a clean one.
        logging.getLogger("opentelemetry").setLevel(logging.NOTSET)
        _reset_telemetry()
        try:
            with patch.dict(os.environ, env):
                telemetry.init(component, environ=env)
                with telemetry.span("kru.sync.run"):
                    pass
                from src import metrics
                metrics.get().set("resource_updater_sync_run_duration_seconds", 1.0)
                telemetry.flush_metrics()
                telemetry.shutdown()
        finally:
            root.handlers, root.level = prev_handlers, prev_level
        return keep.records

    secret = "s3cr3t-header-value-0123"
    base = {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:9", "OTEL_EXPORTER_OTLP_TIMEOUT": "400",
            "KRU_TELEMETRY_FLUSH_TIMEOUT_SECONDS": "2",
            "OTEL_EXPORTER_OTLP_HEADERS": f"Authorization=Bearer {secret}"}

    recs = _run("sync", base)
    errors = [r for r in recs if r.levelno >= logging.ERROR]
    warns = [r for r in recs if r.levelno == logging.WARNING]
    _check("[otel-down] no ERROR-level record reaches the root logger (alerting keys on ERROR)",
           [r.getMessage() for r in errors], [])
    _check("[otel-down] nothing from the SDK loggers reaches the root logger above DEBUG",
           [r.name for r in recs if r.name.startswith("opentelemetry") and r.levelno > logging.DEBUG], [])
    _check("[otel-down] exactly one WARNING for the whole run", len(warns), 1)
    msg = warns[0].getMessage() if warns else ""
    _check("[otel-down] the warning names the signals and the collector, and counts the drops",
           bool(re.fullmatch(r"\[telemetry\] traces and metrics not exported: collector "
                             r"http://127\.0\.0\.1:9 unreachable \(\d+ batches dropped\)", msg)), True)
    _check("[otel-down] the warning never carries a header value",
           secret in "\n".join(r.getMessage() for r in recs), False)
    _check("[otel-down] the SDK's own detail is still available at DEBUG",
           any(r.levelno == logging.DEBUG and "Failed to export" in r.getMessage() for r in recs), True)

    recs = _run("sync", {**base, "OTEL_METRICS_EXPORTER": "none"})
    warns = [r.getMessage() for r in recs if r.levelno == logging.WARNING]
    _check("[otel-down] traces-only run: one warning that says traces", len(warns), 1)
    _check("[otel-down] traces-only run: wording",
           bool(re.fullmatch(r"\[telemetry\] traces not exported: collector http://127\.0\.0\.1:9 "
                             r"unreachable \(\d+ batch(es)? dropped\)", warns[0] if warns else "")), True)
    _check("[otel-down] traces-only run: still no ERROR",
           [r for r in recs if r.levelno >= logging.ERROR], [])

    # A reachable collector that rejects the export (wrong tenant / token) is not "unreachable".
    import http.server
    import threading

    class Deny(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            self.send_response(401)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *a):
            pass

    srv = http.server.HTTPServer(("127.0.0.1", 0), Deny)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    recs = _run("sync", {**base, "OTEL_EXPORTER_OTLP_ENDPOINT": f"http://127.0.0.1:{srv.server_port}",
                         "OTEL_METRICS_EXPORTER": "none"})
    srv.shutdown()
    warns = [r.getMessage() for r in recs if r.levelno == logging.WARNING]
    _check("[otel-down] a collector answering 401: one warning, no ERROR",
           (len(warns), [r for r in recs if r.levelno >= logging.ERROR]), (1, []))
    _check("[otel-down] ...that reports the HTTP status instead of 'unreachable'",
           bool(warns) and "returned HTTP 401" in warns[0] and "unreachable" not in warns[0], True)

    # Credentials in the endpoint URL never reach the warning.
    recs = _run("sync", {**base, "OTEL_EXPORTER_OTLP_ENDPOINT": "http://user:pw-9f8e7d@127.0.0.1:9/v1?k=tok-123",
                         "OTEL_METRICS_EXPORTER": "none"})
    text = "\n".join(r.getMessage() for r in recs if r.levelno >= logging.WARNING)
    _check("[otel-down] endpoint userinfo / query never reach the warning",
           ("pw-9f8e7d" in text, "tok-123" in text), (False, False))

    # Healthy collector: no warning at all.
    import http.server as _hs

    class Ok(_hs.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *a):
            pass

    srv = _hs.HTTPServer(("127.0.0.1", 0), Ok)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    recs = _run("sync", {**base, "OTEL_EXPORTER_OTLP_ENDPOINT": f"http://127.0.0.1:{srv.server_port}"})
    srv.shutdown()
    _check("[otel-down] a healthy collector: no WARNING and no ERROR",
           [r.getMessage() for r in recs if r.levelno >= logging.WARNING], [])

    # Webhook: long-lived, so at most one warning per hour, with the count since the last one.
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    keep = _Keep()
    root = logging.getLogger()
    prev_level, prev_handlers = root.level, list(root.handlers)
    root.handlers, root.level = [keep], logging.DEBUG
    clock = [1000.0]
    try:
        _reset_telemetry()
        with patch.object(telemetry, "_now", lambda: clock[0]):
            telemetry.init("webhook", environ={"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318",
                                               "OTEL_METRICS_EXPORTER": "none"},
                           span_exporter=InMemorySpanExporter())
            sdk = logging.getLogger("opentelemetry.exporter.otlp.proto.http.trace_exporter")
            fail = "Failed to export span batch due to timeout, max retries or shutdown."

            def _warn_texts() -> list:
                return [r.getMessage() for r in keep.records if r.levelno == logging.WARNING]

            sdk.error(fail)
            sdk.error(fail)
            _check("[otel-down] webhook: first failure warns once", len(_warn_texts()), 1)
            clock[0] += 1800
            sdk.error(fail)
            _check("[otel-down] webhook: still one warning 30 min later", len(_warn_texts()), 1)
            clock[0] += 1801
            sdk.error(fail)
            texts = _warn_texts()
            _check("[otel-down] webhook: a second warning after an hour, counting only the new drops",
                   (len(texts), "(3 batches dropped)" in texts[-1] if texts else None), (2, True))
            _check("[otel-down] webhook: no ERROR-level record at any point",
                   [r for r in keep.records if r.levelno >= logging.ERROR], [])
            clock[0] += 10
            sdk.error(fail)
            telemetry.shutdown(timeout_s=1)
            _check("[otel-down] webhook: shutdown inside the hour adds no third warning",
                   len(_warn_texts()), 2)
    finally:
        root.handlers, root.level = prev_handlers, prev_level
    _reset_telemetry()
    _check("[otel-down] reset removes the SDK log bridge (propagation restored)",
           logging.getLogger("opentelemetry").propagate, True)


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
    try:
        lenient.inc("resource_updater_webhook_admission_requests_total", outcome="x")
        lenient.inc("resource_updater_no_such_metric_total")
        raised = False
    except Exception:
        raised = True
    lenient.inc("resource_updater_webhook_admission_requests_total", outcome="patched", reason="")
    ltext = lenient.render().decode()
    _check("[metrics-lenient] production mode drops a bad write instead of raising", raised, False)
    _check("[metrics-lenient] ...the bad write left no series, and the next good write still counts",
           ('outcome="x"' in ltext,
            'resource_updater_webhook_admission_requests_total{outcome="patched",reason=""} 1.0' in ltext),
           (False, True))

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


# --------------------------------------------------------------------------- #
# Webhook instrumentation                                                      #
# --------------------------------------------------------------------------- #

def _review(ns="acme", labels=None, annotations=None, dry_run=False, uid="u1"):
    meta = {"namespace": ns, "name": "api-pod-1", "labels": labels or {"app": "api"}}
    if annotations:
        meta["annotations"] = annotations
    return {"apiVersion": "admission.k8s.io/v1", "kind": "AdmissionReview",
            "request": {"uid": uid, "namespace": ns, "dryRun": dry_run,
                        "object": {"metadata": meta,
                                   "spec": {"containers": [{"name": "api",
                                                            "resources": {"requests": {"cpu": "10m"}}}]}}}}


def _admit(handler, review):
    import asyncio
    from unittest.mock import AsyncMock
    req = MagicMock()
    if isinstance(review, Exception):
        req.json = AsyncMock(side_effect=review)
    else:
        req.json = AsyncMock(return_value=review)
    resp = asyncio.run(handler(req))
    return json.loads(resp.text)


def _counter(m, name, **labels):
    """Value of a counter/gauge sample in the facade's registry (0.0 when absent)."""
    sample = m.registry.get_sample_value(name, {k: str(v) for k, v in labels.items()})
    return sample or 0.0


def section_webhook_metrics_and_spans() -> None:
    _section("webhook — admission outcomes, latency, patch ops, spans")
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    from src import metrics, telemetry
    from src.webhook_cache import ContainerOverride, ResourceOverride
    from src.webhook_server import _Metrics, _make_mutate_handler, _make_validate_handler

    _reset_telemetry()
    exporter = InMemorySpanExporter()
    telemetry.init("webhook", environ={}, span_exporter=exporter)
    m = metrics.configure("webhook", strict=True)

    ro = ResourceOverride("acme", "api", {"app": "api"},
                          (ContainerOverride("api", {"cpu": "100m", "memory": "128Mi"}, {"memory": "256Mi"}),))
    cr_cache, ns_cache = MagicMock(), MagicMock()
    cr_cache.ready.return_value = True
    ns_cache.ready.return_value = True
    ns_cache.is_enabled.return_value = True
    cr_cache.lookup.return_value = [ro]
    handler = _make_mutate_handler(cr_cache, ns_cache, _Metrics(), None)
    REQ = "resource_updater_webhook_admission_requests_total"

    body = _admit(handler, _review())
    _check("[wh-metric] patched admission still returns allowed", body["response"]["allowed"], True)
    _check("[wh-metric] outcome=patched counted", _counter(m, REQ, outcome="patched", reason=""), 1.0)
    ops = _counter(m, "resource_updater_webhook_patch_operations_total", kind="resources")
    _check("[wh-metric] patch operations counted by kind (>0)", ops > 0, True)
    _check("[wh-metric] latency histogram observed for the outcome",
           _counter(m, "resource_updater_webhook_admission_duration_seconds_count", outcome="patched"), 1.0)

    cr_cache.lookup.return_value = []
    _admit(handler, _review())
    _check("[wh-metric] no matching CR -> outcome=no_cr",
           _counter(m, REQ, outcome="no_cr", reason="no_matching_override"), 1.0)

    cr_cache.lookup.return_value = [ro]
    ns_cache.is_enabled.return_value = False
    _admit(handler, _review())
    _check("[wh-metric] namespace not opted in -> outcome=noop",
           _counter(m, REQ, outcome="noop", reason="namespace_not_enabled"), 1.0)
    ns_cache.is_enabled.return_value = True

    _admit(handler, _review(annotations={"kube-resource-updater.skip": "true"}))
    _check("[wh-metric] pod skip annotation -> outcome=noop",
           _counter(m, REQ, outcome="noop", reason="pod_skip_annotation"), 1.0)

    cr_cache.ready.return_value = False
    _admit(handler, _review())
    _check("[wh-metric] cache not ready -> outcome=noop",
           _counter(m, REQ, outcome="noop", reason="cache_unready"), 1.0)
    cr_cache.ready.return_value = True

    cr_cache.lookup.return_value = [ResourceOverride("acme", "other", {"app": "api"},
                                                     (ContainerOverride("sidecar", {"cpu": "1m"}, {}),))]
    _admit(handler, _review())
    _check("[wh-metric] CR matched but no container overlaps -> outcome=noop (no_patch_ops)",
           _counter(m, REQ, outcome="noop", reason="no_patch_ops"), 1.0)
    cr_cache.lookup.return_value = [ro]

    _admit(handler, ValueError("bad json"))
    _check("[wh-metric] unparseable review -> outcome=error",
           _counter(m, REQ, outcome="error", reason="invalid_review"), 1.0)
    cr_cache.lookup.side_effect = RuntimeError("boom")
    _admit(handler, _review())
    _check("[wh-metric] cache lookup raising -> outcome=error",
           _counter(m, REQ, outcome="error", reason="cache_lookup_failed"), 1.0)
    cr_cache.lookup.side_effect = None
    with patch("src.webhook_server.build_patches", side_effect=RuntimeError("bad patch")):
        body = _admit(handler, _review())
    _check("[wh-metric] patch build raising -> outcome=error and still allowed",
           (_counter(m, REQ, outcome="error", reason="patch_build_failed"), body["response"]["allowed"]),
           (1.0, True))
    total = sum(s.value for fam in m.registry.collect() if fam.name == "resource_updater_webhook_admission_requests"
                for s in fam.samples if s.name.endswith("_total"))
    _check("[wh-metric] every request counted exactly once", total, 9.0)

    # Validation path
    vh = _make_validate_handler(cr_cache, _Metrics())
    with patch("src.webhook_validate.validate",
               return_value={"response": {"uid": "u", "allowed": False}}):
        _admit(vh, {"request": {"uid": "u"}})
    _check("[wh-metric] rejected validation counted",
           _counter(m, "resource_updater_webhook_validation_requests_total", outcome="rejected"), 1.0)

    # Spans
    names = [sp.name for sp in exporter.get_finished_spans()]
    _check("[wh-span] one span per admission request", names.count("kru.webhook.admission"), 9)
    patched = [sp for sp in exporter.get_finished_spans()
               if sp.name == "kru.webhook.admission" and sp.attributes.get("kru.outcome") == "patched"][0]
    _check("[wh-span] span carries the namespace", patched.attributes.get("k8s.namespace.name"), "acme")
    _check("[wh-span] span names the CR matched", list(patched.attributes.get("kru.override.names")), ["api"])
    _check("[wh-span] span carries the patch op count", patched.attributes.get("kru.patch.ops", 0) > 0, True)
    _check("[wh-span] nothing external is propagated: admission spans are roots",
           all(sp.parent is None for sp in exporter.get_finished_spans()
               if sp.name == "kru.webhook.admission"), True)

    # Telemetry failure must never change the admission answer.
    from opentelemetry.sdk.trace.export import SpanExporter

    class Exploding(SpanExporter):
        def export(self, spans):
            raise RuntimeError("collector exploded")

    logging.getLogger("opentelemetry").setLevel(logging.CRITICAL)   # expected exporter noise
    telemetry.shutdown()
    _reset_telemetry()
    telemetry.init("webhook", environ={}, span_exporter=Exploding())
    m = metrics.configure("webhook", strict=True)
    body = _admit(handler, _review())
    _check("[wh-fail] a span exporter raising on every export does not change the admission answer",
           (body["response"]["allowed"], "patch" in body["response"]), (True, True))
    _check("[wh-fail] ...and the request is still counted",
           _counter(m, REQ, outcome="patched", reason=""), 1.0)
    broken = MagicMock()
    broken.labels.side_effect = RuntimeError("registry exploded")
    m2 = metrics.Metrics("webhook", strict=False)
    m2._prom = {k: broken for k in m2._prom}
    with patch("src.metrics.get", return_value=m2):
        body = _admit(handler, _review())
    _check("[wh-fail] a broken metrics registry does not change the admission answer",
           (body["response"]["allowed"], "patch" in body["response"]), (True, True))
    telemetry.shutdown()
    _reset_telemetry()


def section_webhook_metrics_endpoint() -> None:
    _section("webhook — /metrics serves legacy counters + the new registry")
    import asyncio
    from src import metrics
    from src.webhook_server import _Metrics, _make_metrics_handler

    _reset_telemetry()
    m = metrics.configure("webhook", strict=True)
    m.inc("resource_updater_webhook_watch_reconnects_total", cache="namespaces")
    legacy = _Metrics()
    legacy.admissions_total = 4
    resp = asyncio.run(_make_metrics_handler(legacy)(None))
    text = resp.body.decode()
    _check("[wh-endpoint] legacy counter names unchanged",
           "resource_updater_webhook_admissions_total 4" in text, True)
    _check("[wh-endpoint] new labelled metrics present",
           'resource_updater_webhook_watch_reconnects_total{cache="namespaces"} 1.0' in text, True)
    _check("[wh-endpoint] content type unchanged",
           resp.headers.get("Content-Type"), "text/plain; version=0.0.4; charset=utf-8")
    names = re.findall(r"^# TYPE (\S+) ", text, re.M)
    _check("[wh-endpoint] no metric family is exposed twice", len(names), len(set(names)))
    _reset_telemetry()


def section_webhook_subsystem_metrics() -> None:
    _section("webhook — cache size/age, reconnects, cert expiry, autoRollout")
    import datetime
    from src import metrics
    from src.webhook_cache import NamespaceCache, ResourceOverrideCache
    from src.webhook_rollout import RolloutTrigger

    _reset_telemetry()
    m = metrics.configure("webhook", strict=True)

    api = MagicMock()
    api.list_cluster_custom_object.return_value = {"metadata": {"resourceVersion": "1"}, "items": [
        {"metadata": {"namespace": "acme", "name": "a"},
         "spec": {"selector": {"matchLabels": {"app": "a"}}, "containers": [{"name": "c", "requests": {"cpu": "1m"}}]}},
        {"metadata": {"namespace": "globex", "name": "b"},
         "spec": {"selector": {"matchLabels": {"app": "b"}}, "containers": [{"name": "c", "requests": {"cpu": "1m"}}]}},
    ]}
    cache = ResourceOverrideCache(api)
    cache._initial_list()
    objects, listed_at = cache.stats()
    _check("[wh-cache] CR cache reports its object count", objects, 2)
    _check("[wh-cache] CR cache records when it last listed", listed_at is not None and listed_at > 0, True)
    m.callback_gauge("resource_updater_webhook_cache_objects",
                     lambda: [({"cache": "resourceoverrides"}, cache.stats()[0])])
    _check("[wh-cache] cache_objects gauge exposes the size",
           _counter(m, "resource_updater_webhook_cache_objects", cache="resourceoverrides"), 2.0)

    nsapi = MagicMock()
    ns_cache = NamespaceCache(nsapi)
    nsapi.list_namespace.return_value = MagicMock(metadata=MagicMock(resource_version="1"), items=[])
    ns_cache._initial_list()
    _check("[wh-cache] namespace cache exposes the same stats", ns_cache.stats()[0], 0)

    # Reconnect counter: a watch that raises triggers a re-list and is counted.
    cache._stop.clear()
    calls = {"n": 0}

    def _watch_once():
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("watch broke")
        cache._stop.set()

    with patch.object(cache, "_watch_loop", side_effect=_watch_once):
        cache._ready.set()
        cache._run()
    _check("[wh-cache] interrupted watch counted as a reconnect",
           _counter(m, "resource_updater_webhook_watch_reconnects_total", cache="resourceoverrides"), 1.0)

    # autoRollout
    apps = MagicMock()
    trig = RolloutTrigger(apps_api=apps, ns_cache=MagicMock(), helm_default_enabled=False,
                          debounce_seconds=1, max_concurrent=1, min_interval_seconds=0,
                          rollout_timeout_seconds=1)
    depth, in_flight = trig.stats()
    _check("[wh-rollout] queue depth starts at 0", (depth, in_flight), (0, 0))
    key = ("acme", "Deployment", "api")
    entry = MagicMock(cr_names={"api"}, attempt=0)
    trig._restart_workload(key, entry)
    _check("[wh-rollout] successful restart counted by kind",
           _counter(m, "resource_updater_webhook_rollout_restarts_total", kind="Deployment"), 1.0)
    _check("[wh-rollout] in-flight tracked", trig.stats()[1], 1)
    trig._in_flight[key] = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=30)
    trig._refresh_in_flight(datetime.datetime.now(datetime.timezone.utc))
    _check("[wh-rollout] timeout counted", _counter(m, "resource_updater_webhook_rollout_timeouts_total"), 1.0)
    apps.patch_namespaced_deployment.side_effect = RuntimeError("pdb blocked")
    trig._restart_workload(key, MagicMock(cr_names={"api"}, attempt=0))
    _check("[wh-rollout] failed restart counted",
           _counter(m, "resource_updater_webhook_rollout_errors_total", reason="restart_failed"), 1.0)

    # Cert expiry
    from src.webhook_cert import CertReconciler
    rec = CertReconciler(secret_name="s", namespace="n", service_name="svc",
                         webhook_configuration_name="mwc", cert_dir="/tmp/x",
                         core_v1=MagicMock(), admission_v1=MagicMock())
    _check("[wh-cert] unknown expiry yields no sample", rec.expiry_seconds(), None)
    rec.cert_expires_at = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=100)
    secs = rec.expiry_seconds()
    _check("[wh-cert] seconds until expiry (~100 days)", 99 * 86400 < secs < 101 * 86400, True)

    # Scrape-time wiring used by run(): everything lands on /metrics.
    from src.webhook_server import _register_metric_callbacks
    m = metrics.configure("webhook", strict=True)
    _register_metric_callbacks(cache, ns_cache, trig, rec.expiry_seconds)
    text = m.render().decode()
    for series in ('resource_updater_webhook_cache_objects{cache="resourceoverrides"} 2.0',
                   'resource_updater_webhook_cache_objects{cache="namespaces"} 0.0',
                   'resource_updater_webhook_cache_ready{cache="resourceoverrides"} 1.0',
                   "resource_updater_webhook_rollout_queue_depth 1.0",
                   "resource_updater_webhook_cert_expiry_seconds "):
        _check(f"[wh-wiring] /metrics exposes {series.split('{')[0].split(' ')[0]}", series in text, True)
    _check("[wh-wiring] cache age exposed once a list completed",
           "resource_updater_webhook_cache_age_seconds{cache=\"resourceoverrides\"}" in text, True)
    _reset_telemetry()


# --------------------------------------------------------------------------- #
# Decision records                                                             #
# --------------------------------------------------------------------------- #

def _cfg(**rc_kw):
    from src.config import Config, CrWritebackConfig, ResourceConfig
    grow_only = rc_kw.pop("grow_only", False)
    shrink_only = rc_kw.pop("shrink_only", False)
    return Config(
        gitlab_url="", gitlab_token="", gitlab_username="", git_author_name="kru",
        git_author_email="kru@example", dry_run=False, create_mr=True, min_cpu_limit_m=0,
        min_memory_limit_mi=0, prometheus_url="http://prom:9090", resource=ResourceConfig(**rc_kw),
        cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides"),
        grow_only=grow_only, shrink_only=shrink_only,
    )


def _wl(ns="acme", name="api", containers=("web",)):
    from src.workload import ContainerRecommendation, WorkloadRecommendation
    return WorkloadRecommendation(
        name=name, namespace=ns, target_kind="Deployment", target_name=name,
        containers=[ContainerRecommendation(container_name=c) for c in containers])


def _prom(cpu_req=22, cpu_lim=88, mem_req=115343360, mem_lim=230686720, raw=None):
    from src.writeback import PromValues
    return PromValues(cpu_request_m=cpu_req, memory_request_bytes=mem_req, cpu_limit_m=cpu_lim,
                      memory_limit_bytes=mem_lim,
                      raw=raw or {"cpu_request": 20, "cpu_limit": 80,
                                  "memory_request": 104857600, "memory_limit": 209715200})


def _decide(cfg, live=None, oom_state_extra=None, prom=None, events=None, rec=None, **kw):
    """Run the real payload builder for one workload; returns (payload, records)."""
    from src import decisions
    from src.writeback_webhook import _build_containers_payload
    rec = rec or _wl()
    oom_state = None
    if live is not None or oom_state_extra:
        oom_state = {"containers": live or {}, **(oom_state_extra or {})}
    from src.health import NOT_HELD
    with decisions.capture() as sink, \
         patch("src.writeback_webhook._query_prom_values", return_value=prom if prom is not False else None), \
         patch("src.writeback_webhook.assess_container", return_value=kw.pop("verdict", NOT_HELD)):
        payload, _ann, held = _build_containers_payload(rec, cfg, oom_state=oom_state,
                                                        oom_events=events, **kw)
    return payload, list(sink)


def _rec(records, resource, container="web"):
    return [r for r in records if r["resource"] == resource and r["container"] == container][0]


def _stage(record, name):
    return [s for s in record["stages"] if s["stage"] == name][0]


def section_decision_record_schema() -> None:
    _section("decision records — inputs, every guard in order with before/after, final value")
    from src.decisions import SCHEMA, STAGES

    live = {"web": {"requests": {"cpu": "400m", "memory": "512Mi"},
                    "limits": {"cpu": "800m", "memory": "1Gi"}}}
    cfg = _cfg(min_cpu_request_m=50, emit_cpu_limits=False, grow_only=True)
    payload, recs = _decide(cfg, live=live, prom=_prom())
    _check("[decision] one record per container per resource", len(recs), 2)
    cpu, mem = _rec(recs, "cpu"), _rec(recs, "memory")
    _check("[decision] schema id is versioned", cpu["schema"], SCHEMA)
    _check("[decision] identity fields are top-level",
           (cpu["namespace"], cpu["workload"], cpu["container"], cpu["kind"], cpu["resource"]),
           ("acme", "api", "web", "Deployment", "cpu"))
    _check("[decision] units: cpu millicores, memory bytes", (cpu["unit"], mem["unit"]), ("m", "By"))
    for r in (cpu, mem):
        _check(f"[decision] {r['resource']}: every canonical stage present, in pipeline order",
               [s["stage"] for s in r["stages"]], list(STAGES))
        _check(f"[decision] {r['resource']}: record is JSON-serializable", bool(json.dumps(r)), True)
    _check("[decision] inputs: raw Prometheus value before margin",
           cpu["inputs"]["prometheus"]["raw"], {"request": 20, "limit": 80})
    _check("[decision] inputs: value after margin",
           cpu["inputs"]["prometheus"]["after_margin"], {"request": 22, "limit": 88})
    _check("[decision] inputs: margin applied", cpu["inputs"]["prometheus"]["margins"]["request"], 0.10)
    _check("[decision] inputs: live CR values", cpu["inputs"]["current"], {"request": 400, "limit": 800})
    _check("[decision] config: window + percentile of this resource",
           (cpu["config"]["cpu_percentile"], cpu["config"]["cpu_request_window"]), (0.9, "3d"))
    _check("[decision] config: the other resource's settings are not repeated",
           any("mem" in k for k in cpu["config"]), False)
    _check("[decision] flags carry the policy switches",
           (cpu["flags"]["grow_only"], cpu["flags"]["shrink_only"]), (True, False))

    src = _stage(cpu, "source")
    _check("[decision] source stage names where values came from", src["detail"]["source"], "prometheus")
    _check("[decision] source stage: Prometheus value after margin", src["after"], {"request": 22, "limit": 88})
    bi = _stage(cpu, "bounds_initial")
    _check("[decision] bounds_initial fired: cpu floor 22m -> 50m",
           (bi["fired"], bi["before"]["request"], bi["after"]["request"]), (True, 22, 50))
    gs = _stage(cpu, "grow_shrink")
    _check("[decision] grow_shrink fired: growOnly kept the live 400m / 800m",
           (gs["fired"], gs["before"], gs["after"]),
           (True, {"request": 50, "limit": 88}, {"request": 400, "limit": 800}))
    cl = _stage(cpu, "cpu_limit_policy")
    _check("[decision] cpu_limit_policy fired: limits.cpu dropped",
           (cl["fired"], cl["before"]["limit"], cl["after"]["limit"]), (True, 800, None))
    for name in ("oom_bump", "oom_floor", "max_change"):
        _check(f"[decision] {name} not applicable -> evaluated=false, fired=false",
               (_stage(cpu, name)["evaluated"], _stage(cpu, name)["fired"]), (False, False))
    _check("[decision] final value equals what is written to the CR",
           (cpu["recommended_request"], cpu["recommended_limit"]), (400, None))
    _check("[decision] emitted strings equal the payload",
           (cpu["emitted"], payload[0]["requests"]["cpu"]), ({"request": "400m", "limit": None}, "400m"))
    _check("[decision] request delta ratio vs live CR", cpu["request_delta_ratio"], 0.0)
    _check("[decision] changed: cpu limit dropped vs live (True), memory identical to live (False)",
           (cpu["outcome"], cpu["changed"], mem["changed"]), ("emitted", True, False))
    _check("[decision] memory: growOnly kept the live 512Mi",
           (_stage(mem, "grow_shrink")["fired"], mem["recommended_request"]), (True, 512 * 1024 * 1024))

    # maxChangePercent fires on its own stage
    cfg2 = _cfg(max_change_percent=50)
    _p, recs2 = _decide(cfg2, live=live, prom=_prom(cpu_req=1000, cpu_lim=4000))
    mc = _stage(_rec(recs2, "cpu"), "max_change")
    _check("[decision] max_change fired: 1000m capped to +50% of 400m = 600m",
           (mc["evaluated"], mc["fired"], mc["before"]["request"], mc["after"]["request"]),
           (True, True, 1000, 600))
    _check("[decision] ...and is the first guard to change the value (bounds_initial did not)",
           _stage(_rec(recs2, "cpu"), "bounds_initial")["fired"], False)

    # final floors restore a value shrinkOnly dragged below the floor
    cfg3 = _cfg(min_cpu_request_m=50, shrink_only=True)
    _p, recs3 = _decide(cfg3, live={"web": {"requests": {"cpu": "30m"}, "limits": {"cpu": "60m"}}},
                        prom=_prom(cpu_req=45, cpu_lim=90))
    c3 = _rec(recs3, "cpu")
    _check("[decision] shrinkOnly pulls the request to the live 30m",
           (_stage(c3, "grow_shrink")["fired"], _stage(c3, "grow_shrink")["after"]["request"]), (True, 30))
    _check("[decision] floors_final fired: back up to the 50m floor",
           (_stage(c3, "floors_final")["fired"], _stage(c3, "floors_final")["before"]["request"],
            _stage(c3, "floors_final")["after"]["request"]), (True, 30, 50))
    order_fired = [s["stage"] for s in c3["stages"] if s["fired"] and s["stage"] not in ("source",)]
    _check("[decision] guards that fired are listed in execution order",
           order_fired, ["bounds_initial", "grow_shrink", "floors_final"])


def section_decision_record_baseline() -> None:
    _section("decision records — baseline (live CR, else pod template) and the max-change wording")
    from src.workload import ContainerRecommendation, WorkloadRecommendation

    def _with_template(template):
        return WorkloadRecommendation(
            name="api", namespace="acme", target_kind="Deployment", target_name="api",
            containers=[ContainerRecommendation(container_name="web", template_resources=template)])

    tpl = {"requests": {"cpu": "100m", "memory": "128Mi"}, "limits": {"cpu": "200m", "memory": "256Mi"}}
    live = {"web": {"requests": {"cpu": "400m", "memory": "512Mi"},
                    "limits": {"cpu": "800m", "memory": "1Gi"}}}

    # First write: no live CR, the pod template is the baseline.
    _p, recs = _decide(_cfg(), live=None, prom=_prom(cpu_req=150, cpu_lim=300), rec=_with_template(tpl))
    cpu, mem = _rec(recs, "cpu"), _rec(recs, "memory")
    _check("[baseline] first write: current_* stay null (there is no live CR)",
           (cpu["current_request"], cpu["current_limit"]), (None, None))
    _check("[baseline] first write: baseline comes from the pod template",
           (cpu["baseline_source"], cpu["baseline_request"], cpu["baseline_limit"]), ("template", 100, 200))
    _check("[baseline] first write: memory baseline is in bytes",
           (mem["baseline_request"], mem["baseline_limit"]), (128 * 1024 * 1024, 256 * 1024 * 1024))
    _check("[baseline] first write: request_delta_ratio is computed against the template",
           cpu["request_delta_ratio"], round(cpu["recommended_request"] / 100 - 1, 4))
    _check("[baseline] first write: limit_delta_ratio is computed against the template",
           cpu["limit_delta_ratio"], round(cpu["recommended_limit"] / 200 - 1, 4))
    _check("[baseline] first write: the ratios are really there (not null)",
           (cpu["request_delta_ratio"] is not None, cpu["limit_delta_ratio"] is not None), (True, True))
    _check("[baseline] the record stays JSON-serializable and on kru.decision/v1",
           (bool(json.dumps(cpu)), cpu["schema"]), (True, "kru.decision/v1"))

    # A live CR wins over the template.
    _p, recs = _decide(_cfg(), live=live, prom=_prom(cpu_req=500, cpu_lim=900), rec=_with_template(tpl))
    cpu = _rec(recs, "cpu")
    _check("[baseline] live CR present: it is the baseline, the template is ignored",
           (cpu["baseline_source"], cpu["baseline_request"], cpu["baseline_limit"]), ("live_cr", 400, 800))
    _check("[baseline] live CR present: baseline equals current_*",
           (cpu["baseline_request"], cpu["baseline_limit"]), (cpu["current_request"], cpu["current_limit"]))
    _check("[baseline] live CR present: ratio against the live value (unchanged semantics)",
           cpu["request_delta_ratio"], round(cpu["recommended_request"] / 400 - 1, 4))

    # Neither: nothing to compare against.
    _p, recs = _decide(_cfg(), live=None, prom=_prom(), rec=_wl())
    cpu = _rec(recs, "cpu")
    _check("[baseline] no live CR and no template: source none, everything null",
           (cpu["baseline_source"], cpu["baseline_request"], cpu["baseline_limit"],
            cpu["request_delta_ratio"], cpu["limit_delta_ratio"]), ("none", None, None, None, None))

    # An omitted container (no Prometheus data) still says where its baseline would come from.
    _p, recs = _decide(_cfg(), live=None, prom=False, rec=_with_template(tpl))
    cpu = _rec(recs, "cpu")
    _check("[baseline] omitted container: baseline reported, ratios null (nothing recommended)",
           (cpu["outcome"], cpu["baseline_source"], cpu["baseline_request"], cpu["request_delta_ratio"]),
           ("omitted", "template", 100, None))

    # ── [max-change] wording: wanted -> capped, then the current values ──────
    class _Keep(logging.Handler):
        def __init__(self) -> None:
            super().__init__(logging.DEBUG)
            self.lines: list[str] = []

        def emit(self, record: logging.LogRecord) -> None:
            self.lines.append(record.getMessage())

    keep = _Keep()
    lg = logging.getLogger("src.writeback_webhook")
    prev = lg.level
    lg.addHandler(keep)
    lg.setLevel(logging.DEBUG)
    try:
        _decide(_cfg(max_change_percent=50), live=live, prom=_prom(cpu_req=1000, cpu_lim=4000))
    finally:
        lg.removeHandler(keep)
        lg.setLevel(prev)
    line = next((x for x in keep.lines if "[max-change]" in x), "")
    _check("[max-change] the line is emitted", bool(line), True)
    _check("[max-change] it labels wanted, capped and current explicitly",
           bool(re.search(r"\(wanted req=\S+ lim=\S+ → capped req=\S+ lim=\S+, current req=\S+ lim=\S+\)", line)),
           True)
    _check("[max-change] the values are the right ones (wanted 1000m, capped 600m, current 400m)",
           ("wanted req=1000m/" in line, "capped req=600m/" in line, "current req=400m/" in line),
           (True, True, True))
    _check("[max-change] the old 'req=<wanted> → req=<capped>' shape that reads as current -> new is gone",
           bool(re.search(r"\(req=\S+ lim=\S+ → req=", line)), False)


def section_decision_record_paths() -> None:
    _section("decision records — cooldown, health hold, OOM, no data")
    import datetime
    from src.health import HoldVerdict
    from src.writeback_webhook import LAST_CHANGED_ANNOTATION, OomEvent

    live = {"web": {"requests": {"cpu": "400m", "memory": "512Mi"},
                    "limits": {"cpu": "800m", "memory": "1Gi"}}}

    # cooldown
    recent = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    _p, recs = _decide(_cfg(cooldown_hours=24), live=live, prom=_prom(),
                       oom_state_extra={"annotations": {LAST_CHANGED_ANNOTATION: recent}})
    c = _rec(recs, "cpu")
    _check("[decision-cooldown] source is the live CR (cooldown)", _stage(c, "source")["detail"]["source"], "cooldown")
    _check("[decision-cooldown] Prometheus bounds stage not evaluated", _stage(c, "bounds_initial")["evaluated"], False)
    _check("[decision-cooldown] values kept", (c["recommended_request"], c["outcome"], c["changed"]),
           (400, "emitted", False))

    # health hold with a committed CR: values preserved, reason + facts recorded
    verdict = HoldVerdict(True, "restarts", "5 container restart(s) in 8d (max 3)",
                          facts={"restarts": 5, "max_restarts": 3, "restart_window": "8d"})
    _p, recs = _decide(_cfg(), live=live, prom=_prom(), verdict=verdict)
    c = _rec(recs, "cpu")
    _check("[decision-hold] outcome held with the gate's reason", (c["outcome"], c["reason"]), ("held", "restarts"))
    _check("[decision-hold] health_gate stage fired", _stage(c, "health_gate")["fired"], True)
    _check("[decision-hold] gate facts (restarts) are in the inputs", c["inputs"]["health"]["restarts"], 5)
    _check("[decision-hold] preserved values are the live CR's", c["recommended_request"], 400)
    _check("[decision-hold] source = health_hold", _stage(c, "source")["detail"]["source"], "health_hold")

    # held with nothing committed: omitted from the CR
    payload, recs = _decide(_cfg(), live=None, prom=_prom(), verdict=verdict)
    c = _rec(recs, "cpu")
    _check("[decision-hold] nothing committed: container omitted from the payload", payload, [])
    _check("[decision-hold] ...and the record says held, with no recommended value",
           (c["outcome"], c["recommended_request"]), ("held", None))

    # no Prometheus data
    payload, recs = _decide(_cfg(), live=None, prom=_prom(cpu_req=None, cpu_lim=None, mem_req=None, mem_lim=None, raw={}))
    c = _rec(recs, "cpu")
    _check("[decision-nodata] no data: omitted, reason no_prometheus_data",
           (payload, c["outcome"], c["reason"]), ([], "omitted", "no_prometheus_data"))

    # OOM bump
    ev = OomEvent("acme", "api", "web", "2026-12-01T10:00:00Z", 1024 * 1024 * 1024)
    _p, recs = _decide(_cfg(), live=live, prom=_prom(), events={"web": ev})
    m = _rec(recs, "memory")
    ob = _stage(m, "oom_bump")
    _check("[decision-oom] oom_bump evaluated and fired", (ob["evaluated"], ob["fired"]), (True, True))
    _check("[decision-oom] bump detail: trap limit and target",
           (ob["detail"]["trap_limit_bytes"], ob["detail"]["target_bytes"]),
           (1024 * 1024 * 1024, int(1024 * 1024 * 1024 * 1.5)))
    _check("[decision-oom] oom_bump_applied flagged", m["oom_bump_applied"], True)
    _check("[decision-oom] the event is part of the inputs", m["inputs"]["oom"]["event"]["trap_limit_bytes"],
           1024 * 1024 * 1024)
    _check("[decision-oom] cpu record is not marked as OOM-bumped", _rec(recs, "cpu")["oom_bump_applied"], None)

    # sticky floor
    _p, recs = _decide(_cfg(), live=live, prom=_prom(),
                       oom_state_extra={"floor": {"web": 2 * 1024 * 1024 * 1024}})
    m = _rec(recs, "memory")
    _check("[decision-oom] sticky floor fired oom_floor", _stage(m, "oom_floor")["fired"], True)
    _check("[decision-oom] floor value in inputs", m["inputs"]["oom"]["prior_floor_bytes"], 2 * 1024 * 1024 * 1024)

    # A failed query is distinguished from an absent series.
    from src import prometheus
    for cache in (prometheus._cache, prometheus._mem_cache, prometheus._req_cpu_cache,
                  prometheus._req_mem_cache):
        cache.clear()
    with patch("src.prometheus.requests.get", side_effect=ConnectionError("prometheus down")):
        payload, recs = _decide(_cfg(), live=None, prom=None, rec=_wl(name="flaky"))
    # `_decide(prom=None)` patches _query_prom_values to None (no data); run the real one:
    from src import decisions
    from src.health import NOT_HELD
    from src.writeback_webhook import _build_containers_payload
    for cache in (prometheus._cache, prometheus._mem_cache, prometheus._req_cpu_cache,
                  prometheus._req_mem_cache):
        cache.clear()
    with decisions.capture() as sink, \
         patch("src.prometheus.requests.get", side_effect=ConnectionError("prometheus down")), \
         patch("src.writeback_webhook.assess_container", return_value=NOT_HELD):
        payload, _a, _h = _build_containers_payload(_wl(name="flaky2"), _cfg(), oom_state=None)
    c = _rec(list(sink), "cpu")
    _check("[decision-nodata] query errors recorded in the inputs",
           {q["result"] for q in c["inputs"]["queries"]}, {"error"})
    _check("[decision-nodata] ...and the reason says the query failed, not that data is absent",
           (payload, c["outcome"], c["reason"]), ([], "omitted", "prometheus_query_failed"))
    for cache in (prometheus._cache, prometheus._mem_cache, prometheus._req_cpu_cache,
                  prometheus._req_mem_cache):
        cache.clear()
    prometheus.reset_query_errors()


def section_decision_record_logging() -> None:
    _section("decision records — one JSON line each, flat identity fields, run/trace ids")
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    from src import decisions, telemetry

    _reset_telemetry()
    telemetry.init("sync", environ={}, span_exporter=InMemorySpanExporter())
    _log_module.set_run_id("run-7")
    _log_module._json_format = True
    buf, restore = _capture_json_logs()
    live = {"web": {"requests": {"cpu": "400m", "memory": "512Mi"}, "limits": {"cpu": "800m", "memory": "1Gi"}}}
    try:
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("KRU_DECISION_RECORDS", None)
            with telemetry.span("kru.sync.workload"):
                from src.writeback_webhook import _build_containers_payload
                from src.health import NOT_HELD
                with patch("src.writeback_webhook._query_prom_values", return_value=_prom()), \
                     patch("src.writeback_webhook.assess_container", return_value=NOT_HELD):
                    _build_containers_payload(_wl(), _cfg(), oom_state={"containers": live})
            off_lines = [ln for ln in buf.getvalue().splitlines() if '"decision"' in ln or "[decision]" in ln]
            _check("[decision-log] disabled by default: no decision lines", off_lines, [])
            os.environ["KRU_DECISION_RECORDS"] = "true"
            with telemetry.span("kru.sync.workload"):
                with patch("src.writeback_webhook._query_prom_values", return_value=_prom()), \
                     patch("src.writeback_webhook.assess_container", return_value=NOT_HELD):
                    _build_containers_payload(_wl(), _cfg(), oom_state={"containers": live})
            os.environ.pop("KRU_DECISION_RECORDS", None)
    finally:
        restore()
        _log_module._json_format = False
    lines = [json.loads(ln) for ln in buf.getvalue().splitlines() if "[decision]" in ln]
    _check("[decision-log] enabled: one line per container per resource", len(lines), 2)
    one = lines[0]
    for key in ("namespace", "workload", "container", "resource", "run_id", "trace_id", "span_id",
                "outcome", "recommended_request", "stages", "schema"):
        _check(f"[decision-log] top-level field {key}", key in one, True)
    _check("[decision-log] run_id is the run's", one["run_id"], "run-7")
    _check("[decision-log] tag extracted for log pipelines", one.get("tag"), "decision")
    _check("[decision-log] the line is self-contained JSON with the full stage list",
           [s["stage"] for s in one["stages"]], list(decisions.STAGES))
    _check("[decision-log] human summary in the message",
           one["message"].startswith("[decision] acme/api/web cpu emitted"), True)
    telemetry.shutdown()
    _reset_telemetry()


# --------------------------------------------------------------------------- #
# Sync run: metrics, spans, push                                               #
# --------------------------------------------------------------------------- #

def _clear_prom_caches() -> None:
    from src import prometheus
    for name in ("_cache", "_mem_cache", "_req_cpu_cache", "_req_mem_cache", "_restart_cache",
                 "_restart_status", "_sample_count_cache", "_load_cache"):
        getattr(prometheus, name).clear()
    prometheus.reset_query_errors()


def _gauge(m, name, **labels):
    return m.registry.get_sample_value(name, {k: str(v) for k, v in labels.items()})


def _fresh_sync(per_container=False, extra_env=None):
    """New sync Metrics + a span exporter; returns (metrics, exporter)."""
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    from src import metrics, telemetry
    _reset_telemetry()
    _clear_prom_caches()
    exporter = InMemorySpanExporter()
    telemetry.init("sync", environ={}, span_exporter=exporter)
    return metrics.configure("sync", strict=True), exporter


def section_sync_run_metrics() -> None:
    _section("sync run — outcome gauges, last-success, spans, Pushgateway")
    from src import runstats, telemetry
    from src.health import HoldVerdict, NOT_HELD
    from src.writeback_webhook import _build_entries

    m, exporter = _fresh_sync()
    live = {("acme", "api"): {"containers": {"web": {"requests": {"cpu": "400m", "memory": "512Mi"},
                                                      "limits": {"cpu": "800m", "memory": "1Gi"}}}},
            ("acme", "same"): {"containers": {"web": {"requests": {"cpu": "22m", "memory": "110Mi"},
                                                      "limits": {"cpu": "88m", "memory": "220Mi"}}}}}
    pairs = [(_wl(name="api"), _cfg()), (_wl(name="same"), _cfg()), (_wl(name="held"), _cfg()),
             (_wl(name="nodata"), _cfg()), (_wl(name="x" * 64), _cfg()), (_wl(ns="globex", name="new"), _cfg())]
    held_verdict = HoldVerdict(True, "restarts", "5 restarts", facts={})

    def fake_prom(c, rec, url, rc):
        if rec.target_name == "nodata":
            return None
        return _prom()

    def fake_assess(url, ns, container, target, rc):
        return held_verdict if target == "held" else NOT_HELD

    def sync_body() -> int:
        with _log_module.phase_ctx("recommend"):
            with patch("src.writeback_webhook._query_prom_values", side_effect=fake_prom), \
                 patch("src.writeback_webhook.assess_container", side_effect=fake_assess):
                _build_entries(pairs, oom_state_lookup=live)
        return 0

    with patch.dict(os.environ, {"OTEL_SDK_DISABLED": "true"}):
        rc = runstats.observed_sync(sync_body)
    _check("[sync-run] exit code passes through", rc, 0)
    W = "resource_updater_sync_workloads"
    _check("[sync-run] updated: live CR differs from the recommendation",
           _gauge(m, W, namespace="acme", outcome="updated", reason=""), 1.0)
    _check("[sync-run] unchanged: recommendation equals the live CR",
           _gauge(m, W, namespace="acme", outcome="unchanged", reason=""), 1.0)
    _check("[sync-run] held: gate reason becomes the reason label",
           _gauge(m, W, namespace="acme", outcome="held", reason="restarts"), 1.0)
    _check("[sync-run] skipped: workload with no Prometheus data",
           (_gauge(m, W, namespace="acme", outcome="skipped", reason="no_prometheus_data")), 1.0)
    _check("[sync-run] skipped: CR name too long",
           _gauge(m, W, namespace="acme", outcome="skipped", reason="cr_name_too_long"), 1.0)
    _check("[sync-run] first write counts as updated (no live CR)",
           _gauge(m, W, namespace="globex", outcome="updated", reason=""), 1.0)
    _check("[sync-run] run_success=1 on exit code 0", _gauge(m, "resource_updater_sync_run_success"), 1.0)
    _check("[sync-run] last_success timestamp set on success",
           (_gauge(m, "resource_updater_sync_last_success_timestamp_seconds") or 0) > 1e9, True)
    _check("[sync-run] run duration recorded",
           (_gauge(m, "resource_updater_sync_run_duration_seconds") or -1) >= 0, True)
    _check("[sync-run] recommend phase duration recorded",
           _gauge(m, "resource_updater_sync_phase_duration_seconds", phase="recommend") is not None, True)
    _check("[sync-run] clamps_fired only lists stages that changed a value (bounds_initial never did here)",
           _gauge(m, "resource_updater_sync_clamps_fired", namespace="acme", stage="bounds_initial") or 0, 0.0)
    _check("[sync-run] per-container gauges are off by default",
           any(ln.startswith("resource_updater_container_") for ln in _series(m.render().decode())), False)

    # A failing run keeps the previous success timestamp out of its own push and reports 0.
    m, exporter = _fresh_sync()
    rc = runstats.observed_sync(lambda: 1)
    _check("[sync-run] failed run: exit code passes through", rc, 1)
    _check("[sync-run] failed run: run_success=0", _gauge(m, "resource_updater_sync_run_success"), 0.0)
    _check("[sync-run] failed run: last_success is NOT written",
           _gauge(m, "resource_updater_sync_last_success_timestamp_seconds"), None)
    _check("[sync-run] failed run: last_run timestamp still written",
           (_gauge(m, "resource_updater_sync_last_run_timestamp_seconds") or 0) > 1e9, True)

    # An exception propagates, and the run is still closed and published.
    m, exporter = _fresh_sync()

    def boom() -> int:
        raise RuntimeError("sync blew up")
    try:
        runstats.observed_sync(boom)
        raised = False
    except RuntimeError:
        raised = True
    _check("[sync-run] exception propagates unchanged", raised, True)
    _check("[sync-run] ...and the run is published as failed", _gauge(m, "resource_updater_sync_run_success"), 0.0)
    root = [sp for sp in exporter.get_finished_spans() if sp.name == "kru.sync.run"]
    _check("[sync-run] ...with an errored root span", [sp.status.status_code.name for sp in root], ["ERROR"])

    # Spans: run -> phase -> namespace -> workload
    m, exporter = _fresh_sync()
    runstats.observed_sync(sync_body)
    by_name: dict = {}
    for sp in exporter.get_finished_spans():
        by_name.setdefault(sp.name, []).append(sp)
    run_sp = by_name["kru.sync.run"][0]
    phase = by_name["kru.sync.recommend"][0]
    _check("[sync-span] recommend phase is a child of the run", phase.parent.span_id, run_sp.context.span_id)
    namespaces = {sp.attributes["k8s.namespace.name"]: sp for sp in by_name["kru.sync.namespace"]}
    _check("[sync-span] one namespace span per namespace", sorted(namespaces), ["acme", "globex"])
    _check("[sync-span] namespace span is a child of the phase",
           namespaces["acme"].parent.span_id, phase.context.span_id)
    workloads = {sp.attributes["k8s.workload.name"]: sp for sp in by_name["kru.sync.workload"]}
    _check("[sync-span] one workload span per workload", len(workloads), 6)
    _check("[sync-span] workload span is a child of its namespace",
           workloads["api"].parent.span_id, namespaces["acme"].context.span_id)
    _check("[sync-span] workload span carries outcome", workloads["api"].attributes["kru.outcome"], "updated")
    _check("[sync-span] workload span carries the skip reason",
           workloads["nodata"].attributes["kru.reason"], "no_prometheus_data")
    _check("[sync-span] root span carries the run id and outcome",
           (bool(run_sp.attributes["kru.run_id"]), run_sp.attributes["kru.outcome"]), (True, "success"))
    _check("[sync-span] all spans share one trace",
           len({sp.context.trace_id for sp in exporter.get_finished_spans()}), 1)
    _check("[sync-run] run id is cleared from logs after the run", _log_module.get_run_id(), None)

    # Pushgateway: only when configured; the run's group is replaced (PUT), last success is added (POST).
    m, exporter = _fresh_sync()
    with patch("prometheus_client.pushadd_to_gateway") as add, patch("prometheus_client.push_to_gateway") as put:
        runstats.observed_sync(lambda: 0)
    _check("[sync-push] no Pushgateway configured: nothing pushed", (add.call_count, put.call_count), (0, 0))
    m, exporter = _fresh_sync()
    with patch.dict(os.environ, {"KRU_PUSHGATEWAY_URL": "http://pgw:9091", "KRU_PUSHGATEWAY_JOB": "kru",
                                 "KRU_PUSHGATEWAY_GROUPING": "cluster=c1, env=prod"}), \
         patch("prometheus_client.pushadd_to_gateway") as add, patch("prometheus_client.push_to_gateway") as put:
        runstats.observed_sync(lambda: 0)
    _check("[sync-push] configured: the run is replaced once and last success added once",
           (put.call_count, add.call_count), (1, 1))
    kwargs = put.call_args.kwargs
    _check("[sync-push] job + grouping key honoured",
           (put.call_args.args[0], kwargs["job"], kwargs["grouping_key"]),
           ("http://pgw:9091", "kru", {"cluster": "c1", "env": "prod"}))
    _check("[sync-push] last success has its own group", add.call_args.kwargs["grouping_key"],
           {"cluster": "c1", "env": "prod", "kind": "last_success"})
    _check("[sync-push] push is bounded by a timeout", kwargs["timeout"], 5.0)
    m, exporter = _fresh_sync()
    with patch.dict(os.environ, {"KRU_PUSHGATEWAY_URL": "http://127.0.0.1:9"}), \
         patch("prometheus_client.push_to_gateway", side_effect=OSError("refused")):
        rc = runstats.observed_sync(lambda: 0)
    _check("[sync-push] an unreachable Pushgateway does not fail the run", rc, 0)
    # A span exporter that raises on every export and on shutdown: the sync still
    # computes, publishes its metrics and returns the same exit code.
    from opentelemetry.sdk.trace.export import SpanExporter

    class Exploding(SpanExporter):
        def export(self, spans):
            raise RuntimeError("collector exploded")

        def shutdown(self):
            raise RuntimeError("collector exploded on shutdown")

    logging.getLogger("opentelemetry").setLevel(logging.CRITICAL)   # expected exporter noise
    _reset_telemetry()
    _clear_prom_caches()
    telemetry.init("sync", environ={}, span_exporter=Exploding())
    from src import metrics
    m = metrics.configure("sync", strict=True)
    rc = runstats.observed_sync(sync_body)
    _check("[sync-fail] exploding span exporter: the sync's exit code is unchanged", rc, 0)
    _check("[sync-fail] ...and its metrics were still published",
           _gauge(m, "resource_updater_sync_workloads", namespace="globex", outcome="updated", reason=""), 1.0)
    telemetry.shutdown()
    _reset_telemetry()


def section_sync_prometheus_and_writeback() -> None:
    _section("sync run — Prometheus query spans/metrics, git + write-back timing, per-container gauges")
    from src import prometheus, runstats, telemetry
    from src.writeback_webhook import WebhookEntry, _run, write_back_webhook_all

    # ── Prometheus queries ──────────────────────────────────────────────────
    m, exporter = _fresh_sync()

    class Resp:
        def __init__(self, result):
            self._r = result

        def raise_for_status(self):
            return None

        def json(self):
            return {"data": {"result": self._r}}

    answers = iter([Resp([{"value": [0, "0.25"]}, {"value": [0, "0.30"]}]), Resp([]),
                    ConnectionError("down")])

    def fake_get(url, params=None, timeout=None, **_kw):
        a = next(answers)
        if isinstance(a, Exception):
            raise a
        return a

    def body() -> int:
        with patch("src.prometheus.requests.get", side_effect=fake_get):
            prometheus.query_cpu_request_m("http://prom:9090", "acme", "web", "api", 0.9, "3d")
            prometheus.query_mem_request_bytes("http://prom:9090", "acme", "web", "api", 0.9, "8d")
            prometheus.query_cpu_max_m("http://prom:9090", "acme", "web", "api", "7d", "15s")
        return 0

    runstats.observed_sync(body)
    Q = "resource_updater_sync_prometheus_queries"
    _check("[sync-prom] ok result counted by kind", _gauge(m, Q, kind="cpu_request", result="ok"), 1.0)
    _check("[sync-prom] empty result (no series) counted", _gauge(m, Q, kind="mem_request", result="empty"), 1.0)
    _check("[sync-prom] failed query counted as error", _gauge(m, Q, kind="cpu_limit", result="error"), 1.0)
    _check("[sync-prom] query latency histogram observed per kind",
           _gauge(m, "resource_updater_sync_prometheus_query_duration_seconds_count", kind="cpu_request"), 1.0)
    _check("[sync-prom] a namespace with a failed query is flagged",
           _gauge(m, "resource_updater_sync_namespace_issues", namespace="acme",
                  issue="prometheus_query_failed"), 1.0)
    q_spans = [sp for sp in exporter.get_finished_spans() if sp.name == "kru.prometheus.query"]
    _check("[sync-prom] one span per query", len(q_spans), 3)
    cpu = [sp for sp in q_spans if sp.attributes["kru.query.kind"] == "cpu_request"][0]
    _check("[sync-prom] span carries the PromQL", "quantile_over_time(0.9" in cpu.attributes["db.statement"], True)
    _check("[sync-prom] span carries the series count", cpu.attributes["kru.query.series"], 2)
    _check("[sync-prom] span carries the duration", cpu.attributes["kru.query.duration_ms"] >= 0, True)
    _check("[sync-prom] failed query span is errored",
           [sp.status.status_code.name for sp in q_spans if sp.attributes["kru.query.kind"] == "cpu_limit"],
           ["ERROR"])
    _check("[sync-prom] db.system marks it as Prometheus", cpu.attributes["db.system"], "prometheus")
    _clear_prom_caches()

    # ── git operation naming never leaks the argv ─────────────────────────
    names = {
        "clone": ["git", "clone", "--depth", "1", "https://u:tok@h/r.git", "d"],
        "commit": ["git", "-C", "/w", "commit", "-m", "x"],
        "push": ["git", "-c", "http.extraheader=t", "push", "origin", "b"],
        "other": ["sh", "-c", "true"],
    }
    for want, argv in names.items():
        _check(f"[sync-git] operation name for {want}", runstats.git_operation_name(argv), want)

    m, exporter = _fresh_sync()
    done = MagicMock(returncode=0, stdout="", stderr="")

    def git_body() -> int:
        with patch("src.writeback_webhook.subprocess.run", return_value=done):
            _run(["git", "clone", "https://u:SECRETTOKEN@h/r.git", "d"])
            _run(["git", "-C", "d", "push", "origin", "b"])
        return 0

    runstats.observed_sync(git_body)
    _check("[sync-git] clone counted ok", _gauge(m, "resource_updater_sync_git_operations", op="clone", outcome="ok"), 1.0)
    _check("[sync-git] push counted ok", _gauge(m, "resource_updater_sync_git_operations", op="push", outcome="ok"), 1.0)
    _check("[sync-git] git latency histogram observed",
           _gauge(m, "resource_updater_sync_git_operation_duration_seconds_count", op="clone"), 1.0)
    dump = json.dumps([(sp.name, dict(sp.attributes)) for sp in exporter.get_finished_spans()])
    _check("[sync-git] spans exist per git subcommand",
           sorted(sp.name for sp in exporter.get_finished_spans() if sp.name.startswith("kru.git.")),
           ["kru.git.clone", "kru.git.push"])
    _check("[sync-git] the clone URL / token never reaches a span", "SECRETTOKEN" in dump or "tok@" in dump, False)

    # ── write-back (direct) timing + apply results ────────────────────────
    m, exporter = _fresh_sync()
    entry = WebhookEntry(namespace="acme", cr_name="api", selector_labels={"app": "api"},
                         containers=[{"name": "web", "requests": {"cpu": "200m", "memory": "256Mi"},
                                      "limits": {"memory": "512Mi"}}])
    api = MagicMock()
    api.list_namespaced_custom_object.return_value = {"items": []}

    def wb_body() -> int:
        from src.writeback_webhook import PruneScope
        with patch("src.writeback_webhook._build_entries", return_value=([entry], [])), \
             patch("src.writeback_webhook._ssa_apply", return_value={"metadata": {"uid": "u", "resourceVersion": "1"}}), \
             patch("src.writeback_webhook._emit_change_event"), \
             patch("src.writeback_webhook._prune_orphan_crs", return_value=[]):
            write_back_webhook_all([(_wl(), _cfg())], MagicMock(), None, "a", "a@b", writeback_mode="direct",
                                   custom_objects_api=api, core_v1_api=MagicMock(),
                                   prune_scope=PruneScope())
        return 0

    runstats.observed_sync(wb_body)
    _check("[sync-wb] direct write-back duration recorded",
           _gauge(m, "resource_updater_sync_writeback_duration_seconds", mode="direct") is not None, True)
    _check("[sync-wb] direct write-back outcome applied",
           _gauge(m, "resource_updater_sync_writeback_result", mode="direct", outcome="applied"), 1.0)
    _check("[sync-wb] apply results counted", _gauge(m, "resource_updater_sync_apply_results", result="applied"), 1.0)
    wb = [sp for sp in exporter.get_finished_spans() if sp.name == "kru.writeback.direct"]
    _check("[sync-wb] a write-back span exists", len(wb), 1)
    _check("[sync-wb] ...carrying its outcome", wb[0].attributes["kru.outcome"], "applied")

    # ── per-container gauges: off by default, switchable, bounded ──────────
    from src.writeback_webhook import _build_entries
    live = {("acme", "api"): {"containers": {"web": {"requests": {"cpu": "400m", "memory": "512Mi"},
                                                      "limits": {"cpu": "800m", "memory": "1Gi"}},
                                             "side": {"requests": {"cpu": "10m", "memory": "64Mi"},
                                                      "limits": {"cpu": "20m", "memory": "128Mi"}}}}}
    from src.health import NOT_HELD

    def pc_body() -> int:
        with _log_module.phase_ctx("recommend"):
            with patch("src.writeback_webhook._query_prom_values", return_value=_prom()), \
                 patch("src.writeback_webhook.assess_container", return_value=NOT_HELD):
                _build_entries([(_wl(containers=("web", "side")), _cfg())], oom_state_lookup=live)
        return 0

    m, exporter = _fresh_sync()
    runstats.observed_sync(pc_body)
    _check("[sync-percontainer] default off: no per-container series",
           any(ln.startswith("resource_updater_container_") for ln in _series(m.render().decode())), False)
    m, exporter = _fresh_sync()
    with patch.dict(os.environ, {"KRU_METRICS_PER_CONTAINER": "true"}):
        runstats.observed_sync(pc_body)
    lab = dict(namespace="acme", workload="api", container="web", resource="cpu", unit="core")
    _check("[sync-percontainer] on: current request in cores",
           _gauge(m, "resource_updater_container_current_request", **lab), 0.4)
    _check("[sync-percontainer] on: raw Prometheus request in cores (before margin)",
           _gauge(m, "resource_updater_container_prometheus_request_raw", **lab), 0.02)
    _check("[sync-percontainer] on: recommended request after every guard",
           _gauge(m, "resource_updater_container_recommended_request", **lab), 0.022)
    _check("[sync-percontainer] on: delta ratio vs current",
           round(_gauge(m, "resource_updater_container_request_delta_ratio", **lab), 3), -0.945)
    mem = dict(namespace="acme", workload="api", container="web", resource="memory", unit="byte")
    _check("[sync-percontainer] memory in bytes",
           _gauge(m, "resource_updater_container_current_request", **mem), 512 * 1024 * 1024)
    _check("[sync-percontainer] oom_bump_applied gauge present (0)",
           _gauge(m, "resource_updater_container_oom_bump_applied", namespace="acme", workload="api",
                  container="web"), 0.0)
    labels_seen = {tuple(sorted(s.labels)) for fam in m.registry.collect()
                   if fam.name == "resource_updater_container_recommended_request" for s in fam.samples}
    _check("[sync-percontainer] labels are exactly namespace/workload/container/resource/unit",
           labels_seen, {("container", "namespace", "resource", "unit", "workload")})
    m, exporter = _fresh_sync()
    with patch.dict(os.environ, {"KRU_METRICS_PER_CONTAINER": "true", "KRU_METRICS_PER_CONTAINER_MAX": "2"}):
        runstats.observed_sync(pc_body)
    series = {s.labels["container"] for fam in m.registry.collect()
              if fam.name == "resource_updater_container_recommended_request" for s in fam.samples}
    _check("[sync-percontainer] cardinality cap honoured (cap 2 = both containers)", series, {"web", "side"})
    m, exporter = _fresh_sync()
    with patch.dict(os.environ, {"KRU_METRICS_PER_CONTAINER": "true", "KRU_METRICS_PER_CONTAINER_MAX": "1"}):
        runstats.observed_sync(pc_body)
    series = {s.labels["container"] for fam in m.registry.collect()
              if fam.name == "resource_updater_container_recommended_request" for s in fam.samples}
    _check("[sync-percontainer] cap 1 keeps one container (sorted: side), not one row", series, {"side"})
    telemetry.shutdown()
    _reset_telemetry()


# --------------------------------------------------------------------------- #
# kru explain                                                                  #
# --------------------------------------------------------------------------- #

def section_explain() -> None:
    _section("explain — read-only single-workload computation, human + JSON output")
    import contextlib
    import main as _main
    from src import explain
    from src.health import NOT_HELD
    from src.workload import ContainerRecommendation, WorkloadRecommendation

    def wl(name="api", kind="Deployment"):
        return WorkloadRecommendation(name=name, namespace="acme", target_kind=kind, target_name=name,
                                      containers=[ContainerRecommendation(container_name="web")])

    live = {("acme", "api"): {"containers": {"web": {"requests": {"cpu": "400m", "memory": "512Mi"},
                                                      "limits": {"cpu": "800m", "memory": "1Gi"}}},
                              "annotations": {}}}
    apps, batch, core, custom = MagicMock(), MagicMock(), MagicMock(), MagicMock()
    core.read_namespace.return_value = MagicMock(
        metadata=MagicMock(annotations={"kube-resource-updater.enabled": "true"}))

    def run(target, discovered, json_out=False, ns_annotations=None, cfg=None):
        if ns_annotations is not None:
            core.read_namespace.return_value = MagicMock(metadata=MagicMock(annotations=ns_annotations))
        out = io.StringIO()
        with patch("src.explain.list_workloads", return_value=discovered), \
             patch("src.explain.fetch_oom_state", return_value=live), \
             patch("src.explain.detect_oom_events", return_value={}), \
             patch("src.explain.probe_data_access", return_value=(True, "1 series", False)), \
             patch("src.writeback_webhook._query_prom_values", return_value=_prom()), \
             patch("src.writeback_webhook.assess_container", return_value=NOT_HELD), \
             contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            rc = explain.run_explain(target, cfg or _cfg(min_cpu_request_m=50, grow_only=True),
                                     apps_api=apps, batch_api=batch, core_api=core, custom_api=custom,
                                     as_json=json_out)
        return rc, out.getvalue()

    rc, text = run("acme/api", [wl()])
    _check("[explain] exit 0 for a known workload", rc, 0)
    _check("[explain] names the workload and says nothing is written",
           "acme/api" in text and "read-only" in text.lower(), True)
    _check("[explain] lists the container and both resources",
           all(x in text for x in ("Container web", "cpu", "memory")), True)
    _check("[explain] prints raw Prometheus value and the margin",
           "20m" in text and "+10%" in text, True)
    _check("[explain] prints the live CR value", "400m" in text, True)
    from src import decisions as _decisions_mod
    for stage in _decisions_mod.STAGES:
        _check(f"[explain] stage {stage} shown", stage in text, True)
    _check("[explain] the guard that fired shows before -> after",
           "22m -> 50m" in text.replace("→", "->"), True)
    _check("[explain] final value and what would be written",
           "emitted" in text and "400m" in text, True)
    write_verbs = ("create", "patch", "replace", "delete", "apply")
    called = [c[0] for mock in (apps, batch, core, custom) for c in mock.method_calls]
    _check("[explain] zero write calls against the cluster",
           [c for c in called if c.split(".")[0].startswith(write_verbs)], [])

    rc, jtext = run("acme/api", [wl()], json_out=True)
    rows = [json.loads(ln) for ln in jtext.strip().splitlines()]
    _check("[explain] --json prints one record per container per resource", len(rows), 2)
    _check("[explain] --json rows use the decision schema",
           {r["schema"] for r in rows}, {"kru.decision/v1"})

    rc, text = run("acme/missing", [wl()])
    _check("[explain] unknown workload: exit 1 with a message", (rc, "not found" in text.lower()), (1, True))
    rc, text = run("acme/api", [wl(), wl(kind="StatefulSet")])
    _check("[explain] same name under two kinds: exit 1, asks for ns/kind/name",
           (rc, "kind" in text.lower()), (1, True))
    rc, text = run("acme/statefulset/api", [wl(), wl(kind="StatefulSet")])
    _check("[explain] ns/kind/name disambiguates", (rc, "StatefulSet" in text), (0, True))
    rc, text = run("acme/api", [wl()], ns_annotations={})
    _check("[explain] namespace not opted in: computed anyway, with a warning",
           (rc, "not opted in" in text), (0, True))
    rc, text = run("nonsense", [wl()])
    _check("[explain] bad target: exit 2", rc, 2)

    # CLI wiring
    parser_calls = []
    with patch.object(_main, "cmd_explain", side_effect=lambda a: parser_calls.append(a.target) or 0):
        with patch.object(sys, "argv", ["main.py", "explain", "acme/api", "--json"]):
            _main.main()
        with patch.object(sys, "argv", ["main.py", "sync", "--explain", "acme/api"]):
            _main.main()
    _check("[explain] `explain <target>` and `sync --explain <target>` reach cmd_explain",
           parser_calls, ["acme/api", "acme/api"])
    from src import runstats
    _check("[explain] explain starts no telemetry run (no spans, no push)", runstats.current(), None)


# --------------------------------------------------------------------------- #
# Chart + dashboard                                                            #
# --------------------------------------------------------------------------- #

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_CHART = os.path.join(_REPO, "charts", "kube-resource-updater")
_DASH = os.path.join(_REPO, "dashboards", "kube-resource-updater.json")
_LEGACY_WEBHOOK_METRICS = {
    "resource_updater_webhook_admissions_total", "resource_updater_webhook_admissions_patched_total",
    "resource_updater_webhook_admissions_skipped_cache_unready_total",
    "resource_updater_webhook_admissions_skipped_namespace_not_enabled_total",
    "resource_updater_webhook_admissions_skipped_pod_skip_annotation_total",
    "resource_updater_webhook_admissions_skipped_no_match_total",
    "resource_updater_webhook_admission_errors_total", "resource_updater_webhook_validations_total",
    "resource_updater_webhook_validations_rejected_total",
}


def _helm():
    import shutil
    return shutil.which("helm") or next((c for c in (os.path.expanduser("~/homebrew/bin/helm"),
                                                      "/opt/homebrew/bin/helm", "/usr/local/bin/helm")
                                         if os.path.isfile(c)), None)


def _render(helm, extra="", show=None):
    base = ("config.crWriteback.repoUrl=https://github.com/acme/gitops.git,config.crWriteback.path=overrides,"
            "config.prometheusUrl=http://prom:9090,config.gitProvider=github,config.createMr=false,"
            "webhook.enabled=true")
    cmd = [helm, "template", "kru", _CHART, "--namespace", "default", "--set", base + ("," + extra if extra else "")]
    if show:
        cmd += ["--show-only", show]
    r = subprocess.run(cmd, capture_output=True, text=True)
    return r.returncode, (r.stdout if r.returncode == 0 else r.stderr)


def _envs(manifest_text: str) -> dict:
    """`{name: value-or-'<secret>'}` of the first container env in a rendered manifest."""
    import yaml
    out = {}
    for doc in yaml.safe_load_all(manifest_text):
        if not doc:
            continue
        spec = doc.get("spec", {})
        tpl = (spec.get("jobTemplate", {}).get("spec", {}).get("template") if "jobTemplate" in spec
               else spec.get("template"))
        for env in (tpl or {}).get("spec", {}).get("containers", [{}])[0].get("env", []) or []:
            out[env["name"]] = env.get("value", "<ref>")
    return out


def section_chart_observability() -> None:
    _section("chart — observability values render for every toggle")
    helm = _helm()
    if not helm or not os.path.isdir(_CHART):
        print(f"  [{_SKIP}] helm or chart dir unavailable")
        return
    try:
        import yaml  # noqa: F401
    except ImportError:
        print(f"  [{_SKIP}] PyYAML unavailable (needed to read rendered env)")
        return

    rc, cj = _render(helm, show="templates/cronjob.yaml")
    _check("[chart-obs] default render succeeds", rc, 0)
    rc, wh = _render(helm, show="templates/webhook/deployment.yaml")
    sync_env, wh_env = _envs(cj), _envs(wh)
    _check("[chart-obs] default: no OTEL_*/KRU_* telemetry env in the sync",
           [k for k in sync_env if k.startswith(("OTEL_", "KRU_"))], [])
    _check("[chart-obs] default: no OTEL_*/KRU_* telemetry env in the webhook",
           [k for k in wh_env if k.startswith(("OTEL_", "KRU_"))], [])
    for tpl in ("templates/webhook/podmonitor.yaml", "templates/observability-dashboard.yaml"):
        rc, out = _render(helm, show=tpl)
        _check(f"[chart-obs] default: {os.path.basename(tpl)} renders nothing",
               rc != 0 and "could not find template" in out or (rc == 0 and out.strip() == ""), True)

    # OTLP: endpoint turns it on for both components; traces on, metrics off unless asked
    otel = ("observability.otel.endpoint=http://otel:4318,observability.otel.serviceName=acme-kru,"
            "observability.otel.tracesSampler=parentbased_traceidratio,observability.otel.tracesSamplerArg=0.25,"
            "observability.otel.resourceAttributes.deployment\\.environment=prod,"
            "observability.otel.headers.X-Scope-OrgID=acme")
    rc, cj = _render(helm, otel, "templates/cronjob.yaml")
    _check("[chart-obs] otel: render succeeds", rc, 0)
    rc, wh = _render(helm, otel, "templates/webhook/deployment.yaml")
    for label, env in (("sync", _envs(cj)), ("webhook", _envs(wh))):
        _check(f"[chart-obs] otel/{label}: endpoint", env.get("OTEL_EXPORTER_OTLP_ENDPOINT"), "http://otel:4318")
        _check(f"[chart-obs] otel/{label}: service name", env.get("OTEL_SERVICE_NAME"), "acme-kru")
        _check(f"[chart-obs] otel/{label}: sampler + arg",
               (env.get("OTEL_TRACES_SAMPLER"), env.get("OTEL_TRACES_SAMPLER_ARG")),
               ("parentbased_traceidratio", "0.25"))
        _check(f"[chart-obs] otel/{label}: tenant header via the standard variable",
               env.get("OTEL_EXPORTER_OTLP_HEADERS"), "X-Scope-OrgID=acme")
        _check(f"[chart-obs] otel/{label}: OTLP metrics off by default",
               env.get("OTEL_METRICS_EXPORTER"), "none")
        ra = env.get("OTEL_RESOURCE_ATTRIBUTES", "")
        _check(f"[chart-obs] otel/{label}: resource attributes carry service.version and the user's",
               ("service.version=" in ra, "deployment.environment=prod" in ra), (True, True))
        _check(f"[chart-obs] otel/{label}: only http/protobuf is configured", "OTEL_EXPORTER_OTLP_PROTOCOL" in env
               and env["OTEL_EXPORTER_OTLP_PROTOCOL"] == "http/protobuf", True)
    rc, cj = _render(helm, "observability.otel.endpoint=http://otel:4318,observability.otel.metrics.enabled=true",
                     "templates/cronjob.yaml")
    _check("[chart-obs] otel.metrics.enabled=true lifts the metrics exporter off 'none'",
           "OTEL_METRICS_EXPORTER" in _envs(cj), False)
    rc, cj = _render(helm, "observability.otel.endpoint=http://otel:4318,observability.otel.traces.enabled=false",
                     "templates/cronjob.yaml")
    _check("[chart-obs] otel.traces.enabled=false -> OTEL_TRACES_EXPORTER=none",
           _envs(cj).get("OTEL_TRACES_EXPORTER"), "none")
    rc, cj = _render(helm, "observability.otel.endpoint=http://otel:4318,"
                           "observability.otel.headersSecret.name=otel-auth,observability.otel.headersSecret.key=headers",
                     "templates/cronjob.yaml")
    _check("[chart-obs] otel headers can come from a Secret (not a plain value)",
           ("secretKeyRef" in cj and "otel-auth" in cj, _envs(cj).get("OTEL_EXPORTER_OTLP_HEADERS")), (True, "<ref>"))
    rc, out = _render(helm, "observability.otel.headers.X-Scope-OrgID=a,observability.otel.headersSecret.name=s")
    _check("[chart-obs] headers + headersSecret together are rejected", rc != 0, True)

    # Pushgateway + per-container + decision records: sync only
    sync_flags = ("observability.pushgateway.url=http://pgw:9091,observability.pushgateway.job=kru,"
                  "observability.pushgateway.grouping.cluster=c1,observability.metrics.perContainer.enabled=true,"
                  "observability.metrics.perContainer.maxSeries=500,observability.decisionRecords.enabled=true")
    rc, cj = _render(helm, sync_flags, "templates/cronjob.yaml")
    env = _envs(cj)
    _check("[chart-obs] pushgateway url/job", (env.get("KRU_PUSHGATEWAY_URL"), env.get("KRU_PUSHGATEWAY_JOB")),
           ("http://pgw:9091", "kru"))
    _check("[chart-obs] pushgateway grouping: release + namespace by default, user labels merged, sorted",
           env.get("KRU_PUSHGATEWAY_GROUPING"), "cluster=c1,release=kru,release_namespace=default")
    _check("[chart-obs] per-container gauges switch + cap",
           (env.get("KRU_METRICS_PER_CONTAINER"), env.get("KRU_METRICS_PER_CONTAINER_MAX")), ("true", "500"))
    _check("[chart-obs] decision records switch", env.get("KRU_DECISION_RECORDS"), "true")
    rc, wh = _render(helm, sync_flags, "templates/webhook/deployment.yaml")
    _check("[chart-obs] sync-only switches are not leaked to the webhook",
           [k for k in _envs(wh) if k.startswith("KRU_")], [])
    rc, cj = _render(helm, "observability.pushgateway.url=http://pgw:9091,observability.pushgateway.existingSecret=pgw-auth",
                     "templates/cronjob.yaml")
    _check("[chart-obs] pushgateway basic auth from a Secret",
           ("KRU_PUSHGATEWAY_USERNAME" in _envs(cj), "KRU_PUSHGATEWAY_PASSWORD" in _envs(cj), "pgw-auth" in cj),
           (True, True, True))

    # Monitors: Operator CRDs are optional toggles with configurable selectors
    rc, pm = _render(helm, "webhook.metrics.podMonitor.enabled=true,webhook.metrics.podMonitor.labels.release=prom,"
                           "webhook.metrics.podMonitor.namespace=monitoring,webhook.metrics.podMonitor.interval=15s",
                     "templates/webhook/podmonitor.yaml")
    _check("[chart-obs] PodMonitor renders", rc, 0)
    _check("[chart-obs] PodMonitor scrapes the metrics port with the user's selector label",
           ("kind: PodMonitor" in pm, "port: metrics" in pm, "release: prom" in pm, "namespace: \"monitoring\"" in pm,
            "interval: 15s" in pm), (True,) * 5)
    rc, sm = _render(helm, "webhook.metrics.serviceMonitor.enabled=true,webhook.metrics.serviceMonitor.labels.release=prom,"
                           "webhook.metrics.serviceMonitor.annotations.team=sre,webhook.metrics.serviceMonitor.scrapeTimeout=10s",
                     "templates/webhook/servicemonitor.yaml")
    _check("[chart-obs] ServiceMonitor: labels + annotations + scrapeTimeout configurable",
           ("release: prom" in sm, "team: sre" in sm, "scrapeTimeout: 10s" in sm), (True, True, True))
    rc, pr = _render(helm, "webhook.metrics.prometheusRule.enabled=true,webhook.metrics.prometheusRule.labels.release=prom,"
                           "webhook.metrics.prometheusRule.annotations.team=sre",
                     "templates/webhook/prometheusrule.yaml")
    _check("[chart-obs] PrometheusRule: labels + annotations configurable", ("release: prom" in pr, "team: sre" in pr), (True, True))
    rc, both = _render(helm, "webhook.metrics.podMonitor.enabled=true,webhook.metrics.serviceMonitor.enabled=true")
    _check("[chart-obs] PodMonitor and ServiceMonitor together are rejected (double scrape)", rc != 0, True)

    # Dashboard ConfigMap
    rc, cm = _render(helm, "observability.dashboard.enabled=true,observability.dashboard.namespace=monitoring,"
                           "observability.dashboard.annotations.grafana_folder=Platform,"
                           "observability.dashboard.labels.team=sre",
                     "templates/observability-dashboard.yaml")
    _check("[chart-obs] dashboard ConfigMap renders", rc, 0)
    import yaml
    doc = yaml.safe_load(cm) if rc == 0 else {}
    _check("[chart-obs] dashboard: sidecar label present by default", (doc.get("metadata", {}).get("labels") or {}).get("grafana_dashboard"), "1")
    _check("[chart-obs] dashboard: extra labels, annotations and namespace honoured",
           ((doc["metadata"]["labels"] or {}).get("team"), (doc["metadata"]["annotations"] or {}).get("grafana_folder"),
            doc["metadata"]["namespace"]), ("sre", "Platform", "monitoring"))
    body = (doc.get("data") or {}).get("kube-resource-updater.json", "")
    _check("[chart-obs] dashboard: ConfigMap payload is the shipped JSON file",
           json.loads(body) if body else None, json.load(open(_DASH)) if os.path.isfile(_DASH) else None)
    rc, cm = _render(helm, "observability.dashboard.enabled=true,observability.dashboard.labels.grafana_dashboard=",
                     "templates/observability-dashboard.yaml")
    _check("[chart-obs] dashboard: the sidecar label can be overridden", rc, 0)

    # Schema: typos under observability fail at install time
    rc, out = _render(helm, "observability.otel.endpont=http://x")
    _check("[chart-obs] values.schema.json rejects an unknown observability key", rc != 0, True)
    r = subprocess.run([helm, "lint", _CHART, "--set",
                        "config.crWriteback.repoUrl=https://github.com/acme/gitops.git,config.crWriteback.path=overrides,"
                        "config.prometheusUrl=http://prom:9090,config.gitProvider=github,config.createMr=false,"
                        "observability.otel.endpoint=http://otel:4318,observability.dashboard.enabled=true,"
                        "webhook.enabled=true,webhook.metrics.podMonitor.enabled=true"],
                       capture_output=True, text=True)
    _check("[chart-obs] helm lint passes with everything on", r.returncode, 0)


def section_dashboard() -> None:
    _section("dashboard — valid JSON, datasource variable, only metrics that exist")
    from src import metrics
    _check("[dash] dashboards/kube-resource-updater.json is shipped", os.path.isfile(_DASH), True)
    if not os.path.isfile(_DASH):
        return
    raw = open(_DASH).read()
    dash = json.loads(raw)
    _check("[dash] has a title and uid", bool(dash.get("title")) and bool(dash.get("uid")), True)
    tvars = {v["name"]: v for v in (dash.get("templating") or {}).get("list", [])}
    ds = tvars.get("datasource", {})
    _check("[dash] datasource is a template variable of type datasource/prometheus",
           (ds.get("type"), ds.get("query")), ("datasource", "prometheus"))
    uids = set(re.findall(r'"uid":\s*"([^"]*)"', raw))
    _check("[dash] no hard-coded datasource UID (only ${datasource} and the dashboard's own uid)",
           uids - {dash["uid"]}, {"${datasource}"})
    panels = []

    def walk(items):
        for p in items:
            panels.append(p)
            walk(p.get("panels", []))
    walk(dash.get("panels", []))
    _check("[dash] panels exist", len([p for p in panels if p.get("type") != "row"]) >= 12, True)
    exprs = [t["expr"] for p in panels for t in p.get("targets", []) if "expr" in t]
    exprs += [v.get("query", {}).get("query", "") if isinstance(v.get("query"), dict) else str(v.get("query", ""))
              for k, v in tvars.items() if k != "datasource"]
    used = set(re.findall(r"\bresource_updater_[a-z0-9_]+", " ".join(exprs)))
    known = metrics.all_exposition_names() | _LEGACY_WEBHOOK_METRICS
    _check("[dash] every resource_updater_* series the queries use is exposed by the code",
           sorted(used - known), [])
    for title in ("Run health", "Outcomes by namespace", "Recommended vs current", "Admission",
                  "autoRollout", "Certificate"):
        _check(f"[dash] section: {title}", any(title.lower() in (p.get("title", "")).lower() for p in panels), True)
    _check("[dash] every panel queries the datasource variable",
           all(((p.get("datasource") or {}).get("uid") == "${datasource}") for p in panels
               if p.get("type") != "row" and p.get("targets")), True)
    chart_copy = os.path.join(_CHART, "files", "dashboard.json")
    _check("[dash] chart copy is byte-identical to dashboards/kube-resource-updater.json "
           "(sync: cp dashboards/kube-resource-updater.json charts/kube-resource-updater/files/dashboard.json)",
           open(chart_copy).read() if os.path.isfile(chart_copy) else None, raw)


def section_docs_cover_the_surface() -> None:
    _section("docs — every metric, stage, switch and chart value is documented")
    from src import decisions, metrics
    ref = open(os.path.join(_REPO, "docs", "reference.md")).read()
    readme = open(os.path.join(_CHART, "README.md")).read()
    missing = [s.name for s in metrics.CATALOG if s.name not in ref]
    _check("[docs] every catalog metric appears in docs/reference.md", missing, [])
    _check("[docs] every decision stage is documented",
           [st for st in decisions.STAGES if f"`{st}`" not in ref], [])
    switches = ["KRU_DECISION_RECORDS", "KRU_METRICS_PER_CONTAINER", "KRU_METRICS_PER_CONTAINER_MAX",
                "KRU_PUSHGATEWAY_URL", "KRU_TELEMETRY_FLUSH_TIMEOUT_SECONDS", "OTEL_EXPORTER_OTLP_ENDPOINT",
                "OTEL_EXPORTER_OTLP_HEADERS", "OTEL_SDK_DISABLED", decisions.SCHEMA]
    _check("[docs] every environment switch and the schema id are documented",
           [s for s in switches if s not in ref], [])
    import yaml
    vals = yaml.safe_load(open(os.path.join(_CHART, "values.yaml")))

    def leaves(prefix, node):
        if isinstance(node, dict) and node and not prefix.endswith(("labels", "annotations", "grouping",
                                                                      "resourceAttributes", "headers")):
            for k, v in node.items():
                yield from leaves(f"{prefix}.{k}" if prefix else k, v)
        else:
            yield prefix
    keys = [k for k in leaves("observability", vals["observability"])]
    keys += [f"webhook.metrics.podMonitor.{k}" for k in ("enabled", "namespace", "interval", "scrapeTimeout", "labels", "annotations")]
    _check("[docs] every observability value is in the chart README",
           [k for k in keys if f"`{k}`" not in readme], [])
    _check("[docs] ROADMAP no longer lists the delivered observability items",
           any(x in open(os.path.join(_REPO, "ROADMAP.md")).read()
               for x in ("Prometheus metrics endpoint for the sync", "**Grafana dashboard**", "kru diff")), False)
    _check("[docs] CHANGELOG has the 0.3.0 observability entry",
           "## 0.3.0" in open(os.path.join(_REPO, "CHANGELOG.md")).read(), True)


# --------------------------------------------------------------------------- #
# Review fixes                                                                 #
# --------------------------------------------------------------------------- #

def _span_blob(exporter) -> str:
    """Everything a backend would see of the finished spans, as one string."""
    out = []
    for sp in exporter.get_finished_spans():
        out.append(sp.name)
        out.append(json.dumps(dict(sp.attributes), default=str))
        out.append(str(sp.status.description))
        for ev in sp.events:
            out.append(ev.name)
            out.append(json.dumps(dict(ev.attributes or {}), default=str))
    return "\n".join(out)


def section_fix_token_never_reaches_telemetry() -> None:
    _section("fix — a git credential never reaches a span, a log line or a re-raised exception")
    from src import runstats, telemetry
    from src.writeback_webhook import GitPushError, _run

    TOKEN = "ghp_SECRETTOKEN123"
    url = f"https://x-access-token:{TOKEN}@github.com/acme/gitops.git"

    for label, make in (
        ("timeout", lambda: subprocess.TimeoutExpired(
            ["git", "clone", url, "d"], 1, output=f"fatal: {url}".encode(), stderr=f"fatal: {url}".encode())),
        ("nonzero exit", lambda: None),
    ):
        m, exporter = _fresh_sync()
        buf, restore = _capture_json_logs()
        caught = []

        def body() -> int:
            if label == "timeout":
                with patch("src.writeback_webhook.subprocess.run", side_effect=make()):
                    _run(["git", "clone", url, "d"], timeout=1)
            else:
                done = subprocess.CompletedProcess(["git", "clone", url, "d"], 128, stdout="",
                                                   stderr=f"fatal: unable to access '{url}'")
                with patch("src.writeback_webhook.subprocess.run", return_value=done):
                    _run(["git", "clone", url, "d"])
            return 0

        try:
            runstats.observed_sync(lambda: _with_catch(body, caught))
        except BaseException:   # noqa: BLE001 — the point: it propagates, scrubbed
            pass
        finally:
            restore()
        exc = caught[0] if caught else None
        _check(f"[token/{label}] the git failure still propagates", exc is not None, True)
        exc_text = " ".join([str(exc), repr(exc), str(getattr(exc, "cmd", "")), str(getattr(exc, "output", "")),
                             str(getattr(exc, "stderr", "")), str(getattr(exc, "stdout", ""))])
        _check(f"[token/{label}] the re-raised exception carries no token (cmd, output, stderr)",
               TOKEN in exc_text, False)
        _check(f"[token/{label}] no span attribute, event or status carries the token",
               TOKEN in _span_blob(exporter), False)
        _check(f"[token/{label}] no log line carries the token", TOKEN in buf.getvalue(), False)
        telemetry.shutdown()
        _reset_telemetry()

    # Span errors record the exception TYPE, never str(exc) of an arbitrary exception.
    m, exporter = _fresh_sync()
    with telemetry.span("kru.x") as sp:
        sp.error(RuntimeError("password=hunter2 in the message"))
    with telemetry.span("kru.y") as sp:
        sp.error(GitPushError("push rejected: non-fast-forward"))
    blob = _span_blob(exporter)
    _check("[token/span] an arbitrary exception's message is not recorded", "hunter2" in blob, False)
    _check("[token/span] ...but its type is", "RuntimeError" in blob, True)
    _check("[token/span] our own redacted exception classes keep their message",
           "push rejected: non-fast-forward" in blob, True)
    telemetry.shutdown()
    _reset_telemetry()


def _with_catch(fn, caught: list) -> int:
    """Run `fn`; remember an exception and re-raise it (so observed_sync sees it)."""
    try:
        return fn()
    except BaseException as exc:
        caught.append(exc)
        raise


def _fake_server(kind="record"):
    """Local HTTP server. kind="record": 200 to everything, captures (method, path, body).
    kind="hang": accepts connections and never answers."""
    import http.server
    import socket
    import threading
    seen: list = []
    if kind == "record":
        class H(http.server.BaseHTTPRequestHandler):
            def _do(self):
                n = int(self.headers.get("Content-Length", 0))
                seen.append((self.command, self.path, self.rfile.read(n).decode("utf-8", "replace")))
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()
            do_PUT = do_POST = do_GET = _do

            def log_message(self, *a):
                pass
        srv = http.server.HTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        return srv.server_port, seen, srv.shutdown
    lsock = socket.socket()
    lsock.bind(("127.0.0.1", 0))
    lsock.listen(64)
    held: list = []
    stop = threading.Event()

    def accept():
        lsock.settimeout(0.2)
        while not stop.is_set():
            try:
                held.append(lsock.accept()[0])
            except OSError:
                continue

    threading.Thread(target=accept, daemon=True).start()

    def close():
        stop.set()
        for c in held:
            c.close()
        lsock.close()
    return lsock.getsockname()[1], seen, close


def section_fix_pushgateway_semantics() -> None:
    _section("fix — Pushgateway holds only the latest run; last success lives in its own group")
    from src import runstats

    port, seen, close = _fake_server()
    env = {"KRU_PUSHGATEWAY_URL": f"http://127.0.0.1:{port}", "KRU_PUSHGATEWAY_JOB": "kru",
           "KRU_PUSHGATEWAY_GROUPING": "release=kru,cluster=c1", "OTEL_SDK_DISABLED": "true"}
    live = {("acme", "api"): {"containers": {}}}
    from src.writeback_webhook import _build_entries
    from src.health import NOT_HELD

    def full_run() -> int:
        with _log_module.phase_ctx("recommend"):
            with patch("src.writeback_webhook._query_prom_values", return_value=_prom()), \
                 patch("src.writeback_webhook.assess_container", return_value=NOT_HELD):
                _build_entries([(_wl(), _cfg())], oom_state_lookup=live)
        return 0

    with patch.dict(os.environ, env):
        _fresh_sync()
        runstats.observed_sync(full_run)             # run 1: success, one workload
        first = list(seen)
        seen.clear()
        _fresh_sync()
        runstats.observed_sync(lambda: 0)            # run 2: early return, no workloads
        second = list(seen)
        seen.clear()
        _fresh_sync()
        runstats.observed_sync(lambda: 1)            # run 3: failed
        third = list(seen)
    close()

    def body_of(reqs, method, needle):
        return [b for m, p, b in reqs if m == method and needle in p]

    put1 = [r for r in first if r[0] == "PUT"] or [("", "", "")]
    _check("[pgw] a run's metrics replace the whole group (PUT)", len([r for r in first if r[0] == "PUT"]), 1)
    _check("[pgw] grouping labels in the path", ("/job/kru" in put1[0][1], "/cluster/c1" in put1[0][1]), (True, True))
    _check("[pgw] run 1 body carries its workload family",
           "resource_updater_sync_workloads{" in put1[0][2], True)
    _check("[pgw] last_success is NOT in the replaced group",
           "last_success_timestamp" in put1[0][2], False)
    post1 = [r for r in first if r[0] == "POST"] or [("", "", "")]
    _check("[pgw] a successful run POSTs last_success to its own group (kind=last_success)",
           (len(post1), "kind/last_success" in (post1[0][1] if post1 else "")), (1, True))
    _check("[pgw] ...and only that metric", ("last_success_timestamp_seconds" in post1[0][2],
                                             "resource_updater_sync_workloads" in post1[0][2]), (True, False))
    put2 = [r for r in second if r[0] == "PUT"]
    _check("[pgw] an early-return run still PUTs, so run 1's workload family is cleared",
           (len(put2), "resource_updater_sync_workloads{" in (put2[0][2] if put2 else "x")), (1, False))
    _check("[pgw] a failed run PUTs its metrics but never touches last_success",
           ([r[0] for r in third], "run_success 0.0" in (third[0][2] if third else "")), (["PUT"], True))


def section_fix_flush_budget_and_span_tree() -> None:
    _section("fix — bounded exit flush, trace ids on run lines, namespace spans closed before write-back")
    from src import runstats, telemetry
    from src.health import NOT_HELD
    from src.writeback_webhook import PruneScope, WebhookEntry, _build_entries, write_back_webhook_all

    # ── span tree: write-back is a child of the phase, not of the last namespace ──
    m, exporter = _fresh_sync()
    entry = WebhookEntry(namespace="acme", cr_name="api", selector_labels={"app": "api"},
                         containers=[{"name": "web", "requests": {"cpu": "200m", "memory": "256Mi"}}])
    api = MagicMock()
    buf, restore = _capture_json_logs()

    def body() -> int:
        with _log_module.phase_ctx("recommend"):
            with patch("src.writeback_webhook._query_prom_values", return_value=_prom()), \
                 patch("src.writeback_webhook.assess_container", return_value=NOT_HELD):
                _build_entries([(_wl(), _cfg()), (_wl(ns="globex"), _cfg())])
            with patch("src.writeback_webhook._build_entries", return_value=([entry], [])), \
                 patch("src.writeback_webhook._ssa_apply", return_value={"metadata": {"uid": "u"}}), \
                 patch("src.writeback_webhook._emit_change_event"), \
                 patch("src.writeback_webhook._prune_orphan_crs", return_value=[]), \
                 patch("src.writeback_webhook.subprocess.run", return_value=MagicMock(returncode=0)):
                write_back_webhook_all([(_wl(), _cfg())], MagicMock(), None, "a", "a@b",
                                       writeback_mode="direct", custom_objects_api=api,
                                       core_v1_api=MagicMock(), prune_scope=PruneScope())
                from src.writeback_webhook import _run
                with runstats.writeback("gitops"):
                    _run(["git", "status"])
        return 0

    try:
        runstats.observed_sync(body)
    finally:
        restore()
    spans = {}
    for sp in exporter.get_finished_spans():
        spans.setdefault(sp.name, []).append(sp)
    phase = spans["kru.sync.recommend"][0]
    wb = spans["kru.writeback.direct"][0]
    _check("[tree] write-back is a child of the recommend phase (not of the last namespace)",
           wb.parent.span_id, phase.context.span_id)
    gitwb = spans["kru.writeback.gitops"][0]
    _check("[tree] git spans are children of their write-back span",
           spans["kru.git.status"][0].parent.span_id, gitwb.context.span_id)
    _check("[tree] namespace spans still hang off the phase",
           {sp.parent.span_id for sp in spans["kru.sync.namespace"]}, {phase.context.span_id})
    _check("[tree] every namespace span ended before write-back started",
           all(sp.end_time <= wb.start_time for sp in spans["kru.sync.namespace"]), True)

    # ── [run] / [run-summary] carry the run's trace id ───────────────────────
    root = spans["kru.sync.run"][0]
    want = format(root.context.trace_id, "032x")
    lines = [json.loads(ln) for ln in buf.getvalue().splitlines() if ln.startswith("{")]
    run_line = [ln for ln in lines if ln["message"].startswith("[run] ")]
    summ_line = [ln for ln in lines if ln["message"].startswith("[run-summary]")]
    _check("[trace-ids] [run] line carries the trace id", [ln.get("trace_id") for ln in run_line], [want])
    _check("[trace-ids] [run-summary] line carries the trace id", [ln.get("trace_id") for ln in summ_line], [want])
    telemetry.shutdown()
    _reset_telemetry()

    # ── a hanging collector + gateway: the sync's exit is bounded ─────────────
    hang_port, _s, hang_close = _fake_server("hang")
    env = {"OTEL_EXPORTER_OTLP_ENDPOINT": f"http://127.0.0.1:{hang_port}", "OTEL_EXPORTER_OTLP_TIMEOUT": "1000",
           "OTEL_METRICS_EXPORTER": "otlp", "KRU_TELEMETRY_FLUSH_TIMEOUT_SECONDS": "2",
           "KRU_PUSHGATEWAY_URL": f"http://127.0.0.1:{hang_port}", "KRU_PUSHGATEWAY_TIMEOUT_SECONDS": "30"}
    with patch.dict(os.environ, env):
        _reset_telemetry()
        _clear_prom_caches()
        t0 = time.monotonic()
        rc = runstats.observed_sync(lambda: 0)
        elapsed = time.monotonic() - t0
    hang_close()
    _check("[hang] collector + gateway accept and never answer: the sync still returns 0", rc, 0)
    _check("[hang] total telemetry time at exit stays inside the flush budget (2s + 1s slack)", elapsed < 3.0, True)
    _reset_telemetry()

    # ── ...and the webhook's admissions do not feel it ───────────────────────
    from src.webhook_cache import ContainerOverride, ResourceOverride
    from src.webhook_server import _Metrics, _make_mutate_handler
    hang_port, _s, hang_close = _fake_server("hang")
    env = {"OTEL_EXPORTER_OTLP_ENDPOINT": f"http://127.0.0.1:{hang_port}", "OTEL_EXPORTER_OTLP_TIMEOUT": "1000",
           "KRU_TELEMETRY_FLUSH_TIMEOUT_SECONDS": "2"}
    with patch.dict(os.environ, env):
        _reset_telemetry()
        from src import metrics
        metrics.configure("webhook", strict=True)
        telemetry.init("webhook")
        ro = ResourceOverride("acme", "api", {"app": "api"},
                              (ContainerOverride("api", {"cpu": "100m"}, {}),))
        cr_cache, ns_cache = MagicMock(), MagicMock()
        cr_cache.ready.return_value = ns_cache.ready.return_value = ns_cache.is_enabled.return_value = True
        cr_cache.lookup.return_value = [ro]
        handler = _make_mutate_handler(cr_cache, ns_cache, _Metrics(), None)
        worst = 0.0
        t0 = time.monotonic()
        for _ in range(300):
            a = time.perf_counter()
            _admit(handler, _review())
            worst = max(worst, time.perf_counter() - a)
        total = time.monotonic() - t0
        t1 = time.monotonic()
        telemetry.shutdown()
        shut = time.monotonic() - t1
    hang_close()
    _check("[hang] 300 admissions against a hanging collector: no single one slower than 100ms", worst < 0.1, True)
    _check("[hang] ...and the batch finished in under 3s", total < 3.0, True)
    _check("[hang] webhook shutdown is bounded by the flush budget", shut < 3.0, True)
    _reset_telemetry()


def section_fix_chart_grouping_and_zero() -> None:
    _section("fix — Pushgateway grouping defaults per install; maxSeries 0 renders 0")
    helm = _helm()
    if not helm or not os.path.isdir(_CHART):
        print(f"  [{_SKIP}] helm or chart dir unavailable")
        return
    try:
        import yaml  # noqa: F401
    except ImportError:
        return
    rc, cj = _render(helm, "observability.pushgateway.url=http://pgw:9091", "templates/cronjob.yaml")
    _check("[chart-grp] default grouping = release name + release namespace (two installs cannot collide)",
           _envs(cj).get("KRU_PUSHGATEWAY_GROUPING"), "release=kru,release_namespace=default")
    rc, cj = _render(helm, "observability.pushgateway.url=http://pgw:9091,observability.pushgateway.cluster=prod-1",
                     "templates/cronjob.yaml")
    _check("[chart-grp] optional cluster label (two clusters cannot collide)",
           _envs(cj).get("KRU_PUSHGATEWAY_GROUPING"), "cluster=prod-1,release=kru,release_namespace=default")
    for bad in ("observability.pushgateway.grouping.team=a\\,b", "observability.pushgateway.cluster=a\\,b"):
        rc, out = _render(helm, f"observability.pushgateway.url=http://pgw:9091,{bad}")
        _check(f"[chart-grp] a comma in a grouping value is rejected ({bad.split('.')[-1].split('=')[0]})",
               rc != 0 and "comma" in out, True)
    rc, cj = _render(helm, "observability.metrics.perContainer.enabled=true,observability.metrics.perContainer.maxSeries=0",
                     "templates/cronjob.yaml")
    _check("[chart-grp] maxSeries: 0 renders 0, not the default", _envs(cj).get("KRU_METRICS_PER_CONTAINER_MAX"), "0")


def section_fix_explain() -> None:
    _section("fix — explain: the sync's CR names and policy flags, no guessed baselines, logs on stderr")
    import contextlib
    import main as _main
    from kubernetes.client.rest import ApiException
    from src import explain
    from src.config import Config
    from src.discovery import NamespaceTarget
    from src.health import NOT_HELD
    from src.workload import ContainerRecommendation, WorkloadRecommendation

    def wl(name="api", kind="Deployment", ns="acme"):
        return WorkloadRecommendation(name=name, namespace=ns, target_kind=kind, target_name=name,
                                      containers=[ContainerRecommendation(container_name="web")])

    def state(cpu):
        return {"containers": {"web": {"requests": {"cpu": cpu, "memory": "512Mi"},
                                       "limits": {"cpu": cpu, "memory": "1Gi"}}}, "annotations": {}}

    def go(target, discovered, live=None, cfg=None, *, wl_failed=False, live_failed=False, oom_failed=False,
           ns_error=None, as_json=False):
        core = MagicMock()
        if ns_error:
            core.read_namespace.side_effect = ns_error
        else:
            core.read_namespace.return_value = MagicMock(
                metadata=MagicMock(annotations={"kube-resource-updater.enabled": "true"}))

        def fake_list(apps, namespaces, batch_api=None, failed_namespaces=None):
            if wl_failed and failed_namespaces is not None:
                failed_namespaces.update(namespaces)
            return discovered

        def fake_state(api, namespaces, failed_namespaces=None):
            if live_failed and failed_namespaces is not None:
                failed_namespaces.update(namespaces)
            return live or {}

        def fake_oom(api, namespaces, keys, failed_namespaces=None):
            if oom_failed and failed_namespaces is not None:
                failed_namespaces.update(namespaces)
            return {}

        out, err = io.StringIO(), io.StringIO()
        with patch("src.explain.list_workloads", side_effect=fake_list), \
             patch("src.explain.fetch_oom_state", side_effect=fake_state), \
             patch("src.explain.detect_oom_events", side_effect=fake_oom), \
             patch("src.explain.probe_data_access", return_value=(True, "1 series", False)), \
             patch("src.writeback_webhook._query_prom_values", return_value=_prom()), \
             patch("src.writeback_webhook.assess_container", return_value=NOT_HELD):
            rc = explain.run_explain(target, cfg or _cfg(), apps_api=MagicMock(), batch_api=MagicMock(),
                                     core_api=core, custom_api=MagicMock(), as_json=as_json, out=out, err=err)
        return rc, out.getvalue(), err.getvalue()

    # ── #4: the sync's CR-name resolution ──────────────────────────────────
    both = [wl(kind="Deployment"), wl(kind="StatefulSet")]
    live = {("acme", "api"): state("111m"), ("acme", "deployment-api"): state("400m"),
            ("acme", "statefulset-api"): state("900m")}
    rc, out, err = go("acme/deployment/api", both, live, as_json=True)
    cpu = [json.loads(ln) for ln in out.splitlines() if ln.startswith("{")]
    _check("[explain-cr] a name shared by two kinds reads the kind-prefixed CR, like the sync",
           (rc, cpu[0]["current_request"] if cpu else None), (0, 400))
    rc, out, err = go("acme/statefulset/api", both, live, as_json=True)
    cpu = [json.loads(ln) for ln in out.splitlines() if ln.startswith("{")]
    _check("[explain-cr] ...for the StatefulSet too", cpu[0]["current_request"] if cpu else None, 900)
    rc, out, err = go("acme/api", [wl()], {("acme", "api"): state("123m")}, as_json=True)
    cpu = [json.loads(ln) for ln in out.splitlines() if ln.startswith("{")]
    _check("[explain-cr] a unique name uses the bare CR", cpu[0]["current_request"] if cpu else None, 123)
    long_name = "x" * 64
    rc, out, err = go(f"acme/{long_name}", [wl(name=long_name)])
    _check("[explain-cr] cr_name_too_long: reported as skipped, like the sync (no values invented)",
           (rc, "cr_name_too_long" in out + err, "Container" in out), (0, True, False))

    # ── #5: failed reads are errors, never a guessed baseline ──────────────
    for label, kw in (("workload list", {"wl_failed": True}), ("live CR list", {"live_failed": True}),
                      ("OOM pod scan", {"oom_failed": True})):
        rc, out, err = go("acme/api", [wl()], **kw)
        _check(f"[explain-err] failed {label}: non-zero exit with a clear message",
               (rc != 0, "could not" in err.lower(), "first write" in out), (True, True, False))
    rc, out, err = go("acme/api", [wl()], ns_error=ApiException(status=403, reason="Forbidden"))
    _check("[explain-err] namespace read refused: clean error, no traceback",
           (rc, "403" in err or "Forbidden" in err), (1, True))

    # ── #6: logs never share stdout with --json ───────────────────────────
    buf_out, buf_err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
        _log_module.setup(fmt="json", stream=sys.stderr)
        logging.getLogger("t").warning("a log line during explain")
    _log_module.setup()
    _check("[explain-log] setup(stream=stderr) sends logs to stderr only",
           ("a log line" in buf_err.getvalue(), "a log line" in buf_out.getvalue()), (True, False))
    with patch.object(_main.Config, "load", return_value=_cfg()), patch.object(_main, "load_config"), \
         patch("src.explain.run_explain", return_value=0), patch.object(_main, "client"), \
         patch.object(_log_module, "setup") as setup:
        _main.cmd_explain(MagicMock(target="acme/api", json=True))
    _check("[explain-log] cmd_explain configures logging on stderr", setup.call_args.kwargs.get("stream"), sys.stderr)

    # ── #7: policy flags come from the sync's own code path ────────────────
    base_ann = "kube-resource-updater."
    scenarios = {
        "defaults": ({}, {}, {}),
        "oomDetectionEnabled=false in config": ({"oom_detection_enabled": False}, {}, {}),
        "ns oomFloorEnabled=false": ({}, {base_ann + "oomFloorEnabled": "false"}, {}),
        "workload oomDetectionEnabled=false": ({}, {}, {base_ann + "oomDetectionEnabled": "false"}),
        "workload oomFloorReset=true": ({}, {}, {base_ann + "oomFloorReset": "true"}),
        "workload healthGateEnabled=false": ({}, {}, {base_ann + "healthGateEnabled": "false"}),
        "config oomFloorEnabled=false": ({"oom_floor_enabled": False}, {}, {}),
        "config healthGateEnabled=false + oom off": ({"health_gate_enabled": False, "oom_detection_enabled": False}, {}, {}),
    }
    for label, (rc_kw, ns_ann, wl_ann) in scenarios.items():
        cfg = _cfg(**rc_kw)
        rec = wl()
        rec.annotations = dict(wl_ann)
        # what the sync hands to write_back_webhook_all, then what _build_entries reads from it
        seen = {}
        ns = NamespaceTarget(name="acme", annotations={base_ann + "enabled": "true", **ns_ann})
        with patch.object(_main.Config, "load", return_value=cfg), patch.object(_main, "load_config"), \
             patch.object(_main, "list_enabled_namespaces", return_value=[ns]), \
             patch.object(_main, "list_workloads", return_value=[rec]), patch.object(_main, "client"), \
             patch("src.writeback_webhook.fetch_oom_state", return_value={}), \
             patch("src.writeback_webhook.detect_oom_events", return_value={}), \
             patch.object(_main, "build_provider"), patch.object(Config, "validate", return_value=None), \
             patch.object(_main, "_prometheus_preflight", return_value=0), \
             patch.object(_main, "write_back_webhook_all",
                          side_effect=lambda **kw: seen.update(kw) or None):
            _main._cmd_sync(argparse_ns())
        key = ("acme", "api")
        sync_flags = (seen["oom_eligibility_lookup"].get(key, True), seen["oom_floor_enabled_lookup"].get(key, True),
                      seen["oom_floor_reset_lookup"].get(key, False), seen["health_gate_lookup"].get(key, True))
        captured = {}
        explain_ns = MagicMock(metadata=MagicMock(annotations={base_ann + "enabled": "true", **ns_ann}))
        core = MagicMock()
        core.read_namespace.return_value = explain_ns
        with patch("src.explain.list_workloads", return_value=[rec]), patch("src.explain.fetch_oom_state", return_value={}), \
             patch("src.explain.detect_oom_events", return_value={}), \
             patch("src.explain._build_containers_payload",
                   side_effect=lambda *a, **kw: captured.update(kw) or ([], {}, {})):
            explain.run_explain("acme/api", cfg, apps_api=MagicMock(), batch_api=MagicMock(), core_api=core,
                                custom_api=MagicMock(), out=io.StringIO(), err=io.StringIO())
        explain_flags = (captured.get("oom_eligible"), captured.get("oom_floor_enabled"),
                         captured.get("oom_floor_reset"), captured.get("health_gate_enabled"))
        _check(f"[explain-policy] same oom/health flags as the sync: {label}", explain_flags, sync_flags)


def _tpl_wl(ns="acme", name="api", template=None, containers=("web",)):
    from src.workload import ContainerRecommendation, WorkloadRecommendation
    return WorkloadRecommendation(
        name=name, namespace=ns, target_kind="Deployment", target_name=name,
        containers=[ContainerRecommendation(container_name=c, template_resources=template or {})
                    for c in containers])


def _cfg_from_dict(d):
    """A Config whose ResourceConfig went through the real loader (goal presets resolved)."""
    from src.config import ResourceConfig
    cfg = _cfg()
    cfg.resource = ResourceConfig.from_dict(d)
    return cfg


def section_integration_decision_stages() -> None:
    _section("integration — decision records carry every stage of the unified clamp order")
    from src import decisions

    def _dec(cfg, **kw):
        kw.setdefault("prom", _prom())
        return _decide(cfg, **kw)

    T = {"requests": {"cpu": "50m", "memory": "64Mi"}, "limits": {"cpu": "500m", "memory": "256Mi"}}
    live_same = {"web": {"requests": {"cpu": "22m", "memory": "110Mi"},
                         "limits": {"cpu": "88m", "memory": "220Mi"}}}
    live_big = {"web": {"requests": {"cpu": "400m", "memory": "800Mi"},
                        "limits": {"cpu": "800m", "memory": "900Mi"}}}
    thr = dict(min_cpu_change_m=10, min_cpu_change_percent=10,
               min_memory_change_mi=16, min_memory_change_percent=10)
    scenarios = {
        "defaults": (_cfg(), None),
        "keepLimits": (_cfg(limit_policy="keepLimits"), None),
        "raiseLimitsIfNeeded": (_cfg(limit_policy="raiseLimitsIfNeeded"), None),
        "thresholds held": (_cfg(**thr), live_same),
        "thresholds pass": (_cfg(**thr), live_big),
        "lowered ceiling on kept live values": (_cfg(max_memory_limit_mi=600, grow_only=True), live_big),
        "emitCpuLimits=false": (_cfg(emit_cpu_limits=False), None),
        "goal preset": (_cfg_from_dict({"cpuGoal": "savings", "memGoal": "reliability"}), None),
        "keepLimits + thresholds held": (_cfg(limit_policy="keepLimits", **thr),
                                          {"web": {"requests": {"cpu": "22m", "memory": "110Mi"}}}),
    }
    for label, (cfg, live) in scenarios.items():
        _payload, records = _dec(cfg, live=live, rec=_tpl_wl(template=T))
        names = [[st["stage"] for st in r["stages"]] for r in records]
        _check(f"[stages/{label}] every record lists the stages in the one clamp order",
               names[0], list(decisions.STAGES))
        _check(f"[stages/{label}] no post_pipeline catch-all (every guard has its own stage)",
               any("post_pipeline" in n for n in names), False)

    cfg, live = scenarios["keepLimits"]
    _p, recs = _dec(cfg, live=live, rec=_tpl_wl(template=T))
    mem = _rec(recs, "memory")
    _check("[stages/keepLimits] the limit policy stage is evaluated and the passthrough stage records the omitted limit",
           (_stage(mem, "limit_policy")["evaluated"], _stage(mem, "limit_passthrough")["evaluated"],
            _stage(mem, "limit_passthrough")["after"]["limit"], mem["emitted"]["limit"]),
           (True, True, None, None))
    _check("[stages/keepLimits] the policy seed starts from the template limit",
           _stage(mem, "limit_policy_seed")["after"]["limit"], 256 * 1024 * 1024)

    cfg, live = scenarios["thresholds held"]
    _p, recs = _dec(cfg, live=live, prom=_prom(cpu_req=23, mem_req=112 * 1024 * 1024),
                       rec=_tpl_wl(template=T))
    mem = _rec(recs, "memory")
    st = _stage(mem, "apply_threshold")
    _check("[stages/thresholds] held: the stage fired with its reason and the container is `held`",
           (st["evaluated"], st["fired"], (st["detail"] or {}).get("held"), mem["outcome"], mem["reason"]),
           (True, True, True, "held", "apply_threshold"))
    _check("[stages/thresholds] held: the recommendation is the live value",
           (mem["recommended_request"], mem["recommended_limit"]), (mem["current_request"], mem["current_limit"]))
    cfg, live = scenarios["thresholds pass"]
    _p, recs = _dec(cfg, live=live, rec=_tpl_wl(template=T))
    st = _stage(_rec(recs, "memory"), "apply_threshold")
    _check("[stages/thresholds] written: evaluated, not fired, with the reason it passed",
           (st["evaluated"], st["fired"], bool((st["detail"] or {}).get("reason"))), (True, False, True))
    _p, recs = _dec(_cfg(**thr), live=None, rec=_tpl_wl(template=T))
    _check("[stages/thresholds] first write: not evaluated (nothing to compare with)",
           _stage(_rec(recs, "memory"), "apply_threshold")["evaluated"], False)
    _p, recs = _dec(_cfg(), live=live_big, rec=_tpl_wl(template=T))
    _check("[stages/thresholds] off: not evaluated", _stage(_rec(recs, "memory"), "apply_threshold")["evaluated"], False)

    cfg, live = scenarios["lowered ceiling on kept live values"]
    _p, recs = _dec(cfg, live=live, rec=_tpl_wl(template=T))
    mem = _rec(recs, "memory")
    _check("[stages/ceiling] the ceiling re-apply is its own stage and fired on the kept live value",
           (_stage(mem, "ceilings_final")["fired"], mem["recommended_limit"]), (True, 600 * 1024 * 1024))

    cfg, live = scenarios["goal preset"]
    _p, recs = _dec(cfg, live=live, rec=_tpl_wl(template=T))
    cpu, mem = _rec(recs, "cpu"), _rec(recs, "memory")
    _check("[stages/goal] the goal preset and what it resolved to are recorded as inputs",
           (cpu["inputs"]["goal"], mem["inputs"]["goal"]),
           ({"goal": "savings", "percentile": 0.8, "request_margin": 0.05},
            {"goal": "reliability", "percentile": 0.99, "request_margin": 0.2}))
    _p, recs = _dec(_cfg(), live=None, rec=_tpl_wl(template=T))
    _check("[stages/goal] no goal: recorded as none, with the default percentile",
           _rec(recs, "cpu")["inputs"]["goal"]["goal"], None)


def section_integration_workload_outcomes() -> None:
    _section("integration — threshold holds and workload errors are counted distinctly; telemetry never breaks isolation")
    from src import decisions, runstats, telemetry
    from src.health import NOT_HELD
    from src.writeback_webhook import _build_entries
    import src.writeback_webhook as _wb

    T = {"requests": {"cpu": "50m", "memory": "64Mi"}, "limits": {"cpu": "500m", "memory": "256Mi"}}
    thr = dict(min_cpu_change_m=10, min_cpu_change_percent=10,
               min_memory_change_mi=16, min_memory_change_percent=10)
    live_same = {"containers": {"web": {"requests": {"cpu": "22m", "memory": "110Mi"},
                                        "limits": {"cpu": "88m", "memory": "220Mi"}}}}
    live_lookup = {("acme", name): live_same for name in ("held", "same", "boom", "unresolved")}

    real_payload = _wb._build_containers_payload

    def flaky(rec, *a, **kw):
        if rec.target_name == "boom":
            # the decisions are begun, then the apply-threshold step fails mid-pipeline
            with patch("src.writeback_webhook._apply_threshold_reason",
                       side_effect=RuntimeError("synthetic failure with password=hunter2")):
                return real_payload(rec, *a, **kw)
        return real_payload(rec, *a, **kw)

    def fake_prom(c, rec, url, rc):
        return _prom() if rec.target_name == "same" else _prom(cpu_req=23, mem_req=112 * 1024 * 1024)

    unresolved = _tpl_wl(name="unresolved", template=T)
    unresolved.resolve_failed = True
    pairs = [(_tpl_wl(name="held", template=T), _cfg(**thr)), (_tpl_wl(name="same", template=T), _cfg()),
             (_tpl_wl(name="boom", template=T), _cfg(**thr)), (unresolved, _cfg())]

    def sync_body() -> int:
        with _log_module.phase_ctx("recommend"):
            with patch("src.writeback_webhook._query_prom_values", side_effect=fake_prom), \
                 patch("src.writeback_webhook.assess_container", return_value=NOT_HELD), \
                 patch("src.writeback_webhook._build_containers_payload", side_effect=flaky):
                _wb.reset_workload_build_errors()
                with decisions.capture() as sink:
                    entries, _held = _build_entries(pairs, oom_state_lookup=live_lookup)
                sync_body.entries, sync_body.records = entries, list(sink)
        return 0

    m, exporter = _fresh_sync()
    buf, restore = _capture_json_logs()
    try:
        with patch.dict(os.environ, {"OTEL_SDK_DISABLED": "true"}):
            runstats.observed_sync(sync_body)
    finally:
        restore()
    W = "resource_updater_sync_workloads"
    _check("[outcomes] a deadband hold is `held` with reason apply_threshold",
           _gauge(m, W, namespace="acme", outcome="held", reason="apply_threshold"), 1.0)
    _check("[outcomes] a workload whose computation raised is `error` with reason workload_error",
           _gauge(m, W, namespace="acme", outcome="error", reason="workload_error"), 2.0)
    _check("[outcomes] ... and neither is counted as unchanged/skipped",
           (_gauge(m, W, namespace="acme", outcome="unchanged", reason=""),
            _gauge(m, W, namespace="acme", outcome="skipped", reason="workload_error")), (1.0, None))
    _check("[outcomes] the hold shows up as a fired guard stage",
           _gauge(m, "resource_updater_sync_clamps_fired", namespace="acme", stage="apply_threshold"), 1.0)
    entries = {e.cr_name: e for e in sync_body.entries}
    _check("[outcomes] a failed workload is a dry-run placeholder; the others are unaffected",
           (entries["boom"].dry_run, entries["unresolved"].dry_run, entries["held"].dry_run), (True, True, False))
    errs = [r for r in sync_body.records if r["outcome"] == "error"]
    _check("[outcomes] the failed workload's decision record is emitted as outcome error, type only",
           (len(errs), errs[0]["reason"], errs[0]["error"]) if errs else None, (2, "workload_error", "RuntimeError"))
    _check("[outcomes] ... and its message (which may carry a secret) is in no decision record",
           "hunter2" in json.dumps(sync_body.records, default=str), False)
    telemetry.shutdown()
    _reset_telemetry()

    # Telemetry faults can never break the per-workload isolation.
    for target in ("src.decisions.abort", "src.runstats.workload_failed"):
        _reset_telemetry()
        with patch("src.writeback_webhook._build_containers_payload", side_effect=RuntimeError("x")), \
             patch(target, side_effect=RuntimeError("telemetry fault")):
            _wb.reset_workload_build_errors()
            entries, _h = _build_entries([(_tpl_wl(name="a"), _cfg()), (_tpl_wl(name="b"), _cfg())])
        _check(f"[isolation] a fault in {target} does not turn the failure into a crash",
               (len(entries), len(_wb.workload_build_errors())), (2, 2))
    _reset_telemetry()


def section_integration_prometheus_calls_and_secrets() -> None:
    _section("integration — every Prometheus call goes through _get; no secret reaches a span, log, record or explain")
    import inspect
    import requests
    from src import prometheus, runstats, telemetry
    from src.prometheus import _safe_exc

    src_text = inspect.getsource(prometheus)
    direct = [ln.strip() for ln in src_text.splitlines()
              if "requests.get(" in ln and "allow_redirects=False" not in ln and not ln.strip().startswith(("#", '"""'))]
    _check("[get] no Prometheus call uses requests.get directly (only _get does, with allow_redirects=False)", direct, [])

    BEARER, TENANT, BASIC_PW, URL_PW = "tok-SECRETBEARER-9", "tenant-SECRETID-7", "pw-SECRETBASIC-5", "urlpw-SECRET-3"

    active: list[str] = []

    def leaks(text: str) -> list[str]:
        return [x for x in active if x in text]

    calls: list[dict] = []

    class Resp:
        status_code = 200
        headers: dict = {}

        def __init__(self, result):
            self._r = result

        def raise_for_status(self):
            return None

        def json(self):
            return {"data": {"result": self._r}}

    def fake_get(url, **kw):
        calls.append({"url": url, **kw})
        if "boom" in url:
            raise requests.exceptions.ConnectionError(
                f"HTTPConnectionPool: Max retries exceeded with url {url} "
                + " ".join(x for x in active if x != URL_PW))
        return Resp([{"value": [0, "0.25"]}])

    for auth_label, auth in (("bearer", dict(bearer_token=BEARER)),
                             ("basic", dict(basic_username="svc", basic_password=BASIC_PW))):
        m, exporter = _fresh_sync()
        prometheus.configure_request_auth(headers={"X-Tenant-Id": TENANT}, **auth)
        active[:] = [TENANT, URL_PW] + ([BEARER] if auth_label == "bearer" else [BASIC_PW])
        buf, restore = _capture_json_logs()
        calls.clear()

        def body() -> int:
            with patch("src.prometheus.requests.get", side_effect=fake_get):
                prometheus.query_cpu_request_m("http://prom:9090", "acme", "web", "api", 0.9, "3d")
                prometheus.query_cpu_request_m(f"http://svc:{URL_PW}@boom:9090", "acme", "web", "b", 0.9, "3d")
                prometheus.query_restart_count("http://prom:9090", "acme", "web", "api", "7d")
            return 0
        try:
            runstats.observed_sync(body)
        finally:
            restore()
            prometheus.configure_request_auth()
        _check(f"[get/{auth_label}] the instrumented query path carries the configured headers and never follows redirects",
               (len(calls) >= 2, all(c.get("allow_redirects") is False for c in calls),
                all(c.get("headers", {}).get("X-Tenant-Id") == TENANT for c in calls)), (True, True, True))
        _check(f"[secrets/{auth_label}] no span attribute, event or status carries a secret",
               leaks(_span_blob(exporter)), [])
        _check(f"[secrets/{auth_label}] no log line carries a secret", leaks(buf.getvalue()), [])
        telemetry.shutdown()
        _reset_telemetry()

    # Redirects: counted as a failed query, the span never carries the Location.
    m, exporter = _fresh_sync()
    prometheus.configure_request_auth(headers={"X-Tenant-Id": TENANT})
    redirect = Resp([])
    redirect.status_code = 302
    redirect.headers = {"Location": f"https://evil.example/{TENANT}"}
    _clear_prom_caches()

    def rbody() -> int:
        with patch("src.prometheus.requests.get", return_value=redirect):
            prometheus.query_cpu_request_m("http://prom:9090", "acme", "web", "api", 0.9, "3d")
        return 0
    try:
        runstats.observed_sync(rbody)
    finally:
        prometheus.configure_request_auth()
    _check("[get/redirect] a redirected query is an error result, not followed, and leaks nothing",
           (_gauge(m, "resource_updater_sync_prometheus_queries", kind="cpu_request", result="error"),
            leaks(_span_blob(exporter))), (1.0, []))
    telemetry.shutdown()
    _reset_telemetry()

    # The workload-error log, the Prometheus URL line and the exception scrubber.
    prometheus.configure_request_auth(headers={"X-Tenant-Id": TENANT}, bearer_token=BEARER)
    active[:] = [BEARER, TENANT, URL_PW]
    try:
        _check("[secrets] _safe_exc scrubs the configured secrets and URL userinfo",
               leaks(_safe_exc(RuntimeError(f"x {BEARER} {TENANT} http://svc:{URL_PW}@h/"))), [])
        import src.writeback_webhook as _wb
        buf, restore = _capture_json_logs()
        try:
            with patch("src.writeback_webhook._build_containers_payload",
                       side_effect=RuntimeError(f"failed with {BEARER} and {TENANT}")):
                _wb.reset_workload_build_errors()
                _wb._build_entries([(_tpl_wl(), _cfg())])
        finally:
            restore()
        _check("[secrets] the [workload-error] log line carries no Prometheus secret", leaks(buf.getvalue()), [])
        import main as _main
        buf, restore = _capture_json_logs()
        try:
            _main._resolve_prometheus_url(_cfg_with_url(f"http://svc:{URL_PW}@prom:9090"))
        finally:
            restore()
        _check("[secrets] the `[prometheus] using` line never prints URL userinfo", leaks(buf.getvalue()), [])
    finally:
        prometheus.configure_request_auth()


def _cfg_with_url(url):
    cfg = _cfg()
    cfg.prometheus_url = url
    return cfg


def section_integration_explain() -> None:
    _section("integration — explain uses the sync's namespace policy, thresholds, limit policy and preflight (read-only)")
    import main as _main
    from src import explain, prometheus
    from src.health import NOT_HELD

    T = {"requests": {"cpu": "50m", "memory": "64Mi"}, "limits": {"cpu": "500m", "memory": "256Mi"}}
    BEARER, TENANT = "tok-SECRETBEARER-9", "tenant-SECRETID-7"

    def go(cfg, *, ns_annotations=None, ns_name="acme", live=None, preflight=(True, "1 series", False),
           prom=None, workload=None, raise_in_build=None):
        core = MagicMock()
        core.read_namespace.return_value = MagicMock(metadata=MagicMock(annotations=dict(ns_annotations or {})))
        out, err = io.StringIO(), io.StringIO()
        wl = workload or _tpl_wl(ns=ns_name, template=T)
        build = patch("src.explain._build_containers_payload", side_effect=raise_in_build) if raise_in_build else \
            patch("src.writeback_webhook._query_prom_values", return_value=prom or _prom())
        with patch("src.explain.list_workloads", return_value=[wl]), \
             patch("src.explain.fetch_oom_state", return_value=live or {}), \
             patch("src.explain.detect_oom_events", return_value={}), \
             patch("src.explain.probe_data_access", return_value=preflight) as probe, \
             patch("src.writeback_webhook.assess_container", return_value=NOT_HELD), build:
            rc = explain.run_explain(f"{ns_name}/api", cfg, apps_api=MagicMock(), batch_api=MagicMock(),
                                     core_api=core, custom_api=MagicMock(), as_json=False, out=out, err=err)
        return rc, out.getvalue(), err.getvalue(), probe

    on = {"kube-resource-updater.enabled": "true"}
    # (b) namespace selection: the sync's policy, not a re-implementation
    rc, out, err, _ = go(_cfg(), ns_annotations={})
    _check("[explain-ns] an unselected namespace is called out", (rc, "NOTE" in out + err), (0, True))
    cfg = _cfg()
    cfg.include_namespaces = ["ac*"]
    rc, out, err, _ = go(cfg, ns_annotations={})
    _check("[explain-ns] a namespace selected by includeNamespaces is NOT called out",
           ("not opted in" in out + err), False)
    cfg = _cfg()
    cfg.default_enabled = True
    cfg.exclude_namespaces = ["acme"]
    rc, out, err, _ = go(cfg, ns_annotations=on)
    _check("[explain-ns] an excluded namespace is called out, with the policy's reason",
           ("not opted in" in out + err and "exclude" in (out + err).lower()), True)
    cfg = _cfg()
    cfg.release_namespace = "acme"
    rc, out, err, _ = go(cfg, ns_annotations=on)
    _check("[explain-ns] the release namespace is never managed, like the sync",
           ("not opted in" in out + err and "release" in (out + err).lower()), True)

    # thresholds and limit policy come through the shared pipeline
    thr = dict(min_cpu_change_m=10, min_cpu_change_percent=10, min_memory_change_mi=16, min_memory_change_percent=10)
    live = {("acme", "api"): {"containers": {"web": {"requests": {"cpu": "22m", "memory": "110Mi"},
                                                      "limits": {"cpu": "88m", "memory": "220Mi"}}}, "annotations": {}}}
    rc, out, err, _ = go(_cfg(**thr), ns_annotations=on, live=live,
                         prom=_prom(cpu_req=23, mem_req=112 * 1024 * 1024))
    _check("[explain-thr] a deadband hold is explained, with the held verdict",
           ("apply_threshold" in out, "held" in out), (True, True))
    rc, out, err, _ = go(_cfg(limit_policy="keepLimits"), ns_annotations=on)
    _check("[explain-lp] the limit policy stages are rendered",
           ("limit_policy" in out, "limit_passthrough" in out), (True, True))

    # preflight: reported, never aborts, read-only
    rc, out, err, probe = go(_cfg(), ns_annotations=on, preflight=(False, "returned no series", True))
    _check("[explain-pre] a failing preflight is reported but explain still answers",
           (rc, "data-access check" in out + err, "Container web" in out), (0, True, True))
    _check("[explain-pre] the preflight ran once (no retries/backoff in a read-only command)", probe.call_count, 1)
    rc, out, err, probe = go(_cfg(), ns_annotations=on)
    _check("[explain-pre] a passing preflight adds no noise", "data-access check" in out + err, False)

    # a failing computation is a clean error, scrubbed
    prometheus.configure_request_auth(headers={"X-Tenant-Id": TENANT}, bearer_token=BEARER)
    try:
        rc, out, err, _ = go(_cfg(), ns_annotations=on,
                             raise_in_build=RuntimeError(f"boom {BEARER} {TENANT}"))
        _check("[explain-err] a workload computation error is a non-zero exit with the type, and no secret",
               (rc != 0, "RuntimeError" in err, BEARER in out + err, TENANT in out + err), (True, True, False, False))
    finally:
        prometheus.configure_request_auth()

    # cmd_explain applies the Prometheus headers / credentials like the sync does
    seen = {}

    def spy_run(target, cfg, **kw):
        seen["headers"] = dict(prometheus._request_headers)
        return 0
    cfg = _cfg()
    cfg.prometheus_headers = {"X-Tenant-Id": TENANT}
    cfg.prometheus_bearer_token = BEARER
    with patch.object(_main.Config, "load", return_value=cfg), patch.object(_main, "load_config"), \
         patch("src.explain.run_explain", side_effect=spy_run), patch.object(_main, "client"):
        _main.cmd_explain(MagicMock(target="acme/api", json=False))
    prometheus.configure_request_auth()
    _check("[explain-auth] cmd_explain configures the Prometheus headers and bearer token before querying",
           (seen.get("headers") or {}).get("X-Tenant-Id"), TENANT)


def _hpa_autoscaler(target=70, name="api", ns="acme", metrics=None):
    from src import hpa as H
    return H.Autoscaler(
        kind="HorizontalPodAutoscaler", name=name, namespace=ns, target_kind="Deployment",
        target_name=name,
        metrics=metrics if metrics is not None else [H.HpaMetric("cpu", "Utilization", target)],
        min_replicas=2, max_replicas=10, current_replicas=3)


def section_integration_hpa_observability() -> None:
    _section("integration — HPA step in decision records, metrics, spans and explain")
    from src import decisions, runstats, telemetry
    from src import hpa as H
    from src.health import NOT_HELD
    from src.writeback_webhook import _build_entries

    T = {"requests": {"cpu": "1000m", "memory": "256Mi"}, "limits": {"cpu": "2", "memory": "512Mi"}}
    M = 1024 * 1024

    def _no_scale_out(_cfg, a, _window):
        # The autoscaler's replica history (scale-out floor): never above minReplicas.
        return a.min_replicas

    def entries_for(pairs, lookup, failed=(), live=None, hpa_mode="adjust"):
        cfgs = []
        for rec, cfg in pairs:
            cfg.resource.hpa_mode = hpa_mode
            cfgs.append((rec, cfg))
        with decisions.capture() as sink, \
             patch("src.writeback_webhook._query_prom_values",
                   return_value=_prom(cpu_req=800, cpu_lim=1600, mem_req=256 * M, mem_lim=512 * M)), \
             patch("src.writeback_webhook.assess_container", return_value=NOT_HELD), \
             patch("src.writeback_webhook._hpa_query_scale_out", side_effect=_no_scale_out):
            ents, _held = _build_entries(cfgs, oom_state_lookup=live, hpa_lookup=lookup,
                                         hpa_failed_namespaces=set(failed))
        return ents, list(sink)

    # ── decision records ────────────────────────────────────────────────
    ents, recs = entries_for([(_tpl_wl(template=T, containers=("web",), name="api"), _cfg())],
                             {("acme", "Deployment", "api"): [_hpa_autoscaler(70)]})
    cpu = _rec(recs, "cpu")
    st = _stage(cpu, "hpa")
    _check("[hpa-rec] the stage is in the record, evaluated, with its action",
           (st["evaluated"], (st["detail"] or {}).get("action")), (True, "adjusted"))
    m0 = ((st["detail"] or {}).get("metrics") or [{}])[0]
    _check("[hpa-rec] target in/out and the anchor out are recorded",
           (m0.get("resource"), m0.get("target_in"), m0.get("target_out"), m0.get("anchor_out")),
           ("cpu", 70, 88, 70000))
    _check("[hpa-rec] the stage sits between the limit stages and the deadband, no post_pipeline",
           ([x["stage"] for x in cpu["stages"]], any(x["stage"] == "post_pipeline" for x in cpu["stages"])),
           (list(decisions.STAGES), False))
    _check("[hpa-rec] the record's final value is what the CR carries", cpu["recommended_request"],
           int(ents[0].containers[0]["requests"]["cpu"][:-1]))
    ents, recs = entries_for([(_tpl_wl(template=T, containers=("web",), name="api"), _cfg())],
                             {("acme", "Deployment", "api"): [_hpa_autoscaler(70)]}, failed=("acme",))
    st = _stage(_rec(recs, "cpu"), "hpa")
    _check("[hpa-rec] unknown autoscaler state: held, with a fixed reason code",
           ((st["detail"] or {}).get("action"), (st["detail"] or {}).get("reason")),
           ("held_unknown", "discovery_failed"))
    _, recs = entries_for([(_tpl_wl(template=T, containers=("web",), name="api"), _cfg())], {})
    _check("[hpa-rec] no autoscaler: the stage is not evaluated",
           _stage(_rec(recs, "cpu"), "hpa")["evaluated"], False)
    _, recs = entries_for([(_tpl_wl(template=T, containers=("web",), name="api"), _cfg())],
                          {("acme", "Deployment", "api"): [_hpa_autoscaler(70)]}, hpa_mode="ignore")
    _check("[hpa-rec] hpaMode ignore: not evaluated", _stage(_rec(recs, "cpu"), "hpa")["evaluated"], False)

    # ── metrics ────────────────────────────────────────────────────────
    m, exporter = _fresh_sync()
    pairs = [(_tpl_wl(template=T, containers=("web",), name="a"), _cfg()),
             (_tpl_wl(template=T, containers=("web",), name="b"), _cfg()),
             (_tpl_wl(template=T, containers=("web",), name="c"), _cfg()),
             (_tpl_wl(ns="globex", template=T, containers=("web",), name="g"), _cfg())]
    lookup = {("acme", "Deployment", "a"): [_hpa_autoscaler(70, name="a")],
              ("acme", "Deployment", "b"): [_hpa_autoscaler(70, name="b"), _hpa_autoscaler(70, name="b2")]}
    for _rec_, cfg in pairs:
        cfg.resource.hpa_mode = "adjust"

    def sync_body() -> int:
        with _log_module.phase_ctx("recommend"):
            with patch("src.writeback_webhook._query_prom_values",
                       return_value=_prom(cpu_req=800, cpu_lim=1600, mem_req=256 * M, mem_lim=512 * M)), \
                 patch("src.writeback_webhook.assess_container", return_value=NOT_HELD), \
             patch("src.writeback_webhook._hpa_query_scale_out", side_effect=_no_scale_out):
                _build_entries(pairs, hpa_lookup={(r.namespace, "Deployment", r.target_name): v
                                                  for (r, _c) in pairs for v in [lookup.get(
                                                      (r.namespace, "Deployment", r.target_name))] if v})
        return 0
    with patch.dict(os.environ, {"OTEL_SDK_DISABLED": "true"}):
        runstats.observed_sync(sync_body)
    G = "resource_updater_sync_hpa_workloads"
    _check("[hpa-metric] an adjusted workload is counted",
           _gauge(m, G, namespace="acme", outcome="adjusted"), 1.0)
    _check("[hpa-metric] an ambiguous autoscaler state is counted as held_unknown, apart from adjusted",
           _gauge(m, G, namespace="acme", outcome="held_unknown"), 1.0)
    series = [ln for ln in _series(m.render().decode()) if ln.startswith(G)]
    outcomes = {re.search(r'outcome="([^"]+)"', ln).group(1) for ln in series}
    _check("[hpa-metric] outcome label values come from the fixed vocabulary, workloads without an autoscaler are not counted",
           (outcomes <= set(H.HPA_OUTCOMES), len(series)), (True, 2))
    telemetry.shutdown()
    _reset_telemetry()

    # ── spans around the autoscaler list and the pod read ────────────────
    import main as _main
    from src.config import Config
    from src.discovery import NamespaceTarget
    m, exporter = _fresh_sync()
    rec = _tpl_wl(template=T, containers=("web",), name="api")
    cfg = _cfg()
    cfg.resource.hpa_mode = "adjust"
    with patch.object(_main.Config, "load", return_value=cfg), patch.object(_main, "load_config"), \
         patch.object(_main, "list_enabled_namespaces",
                      return_value=[NamespaceTarget(name="acme", annotations={})]), \
         patch.object(_main, "list_workloads", return_value=[rec]), patch.object(_main, "client"), \
         patch("src.writeback_webhook.fetch_oom_state", return_value={}), \
         patch("src.writeback_webhook.detect_oom_events", return_value={}), \
         patch("src.writeback_webhook.list_pods", return_value=({"acme": []}, set())), \
         patch("src.hpa.discover_for_workloads", return_value={}), \
         patch.object(_main, "build_provider"), patch.object(Config, "validate", return_value=None), \
         patch.object(_main, "_prometheus_preflight", return_value=0), \
         patch.object(_main, "write_back_webhook_all", return_value=None):
        _main.cmd_sync(argparse_ns())
    names = {sp.name for sp in exporter.get_finished_spans()}
    _check("[hpa-span] the pod read and the autoscaler discovery are spans of the run",
           ("kru.k8s.list_pods" in names, "kru.hpa.discover_autoscalers" in names), (True, True))
    disc = [sp for sp in exporter.get_finished_spans() if sp.name == "kru.hpa.discover_autoscalers"][0]
    _check("[hpa-span] ...with bounded attributes (counts only, no object names)",
           sorted(disc.attributes), ["kru.autoscaled_workloads", "kru.failed_namespaces", "kru.namespaces"])
    telemetry.shutdown()
    _reset_telemetry()

    # ── explain shows the plan ────────────────────────────────────────────
    from src import explain
    core = MagicMock()
    core.read_namespace.return_value = MagicMock(
        metadata=MagicMock(annotations={"kube-resource-updater.enabled": "true"}))
    ecfg = _cfg()
    ecfg.resource.hpa_mode = "adjust"
    rec = _tpl_wl(template=T, containers=("web",), name="api")
    out, err = io.StringIO(), io.StringIO()
    pod = {"web": {"cpu": 1000, "memory": 256 * M}}
    with patch("src.explain.list_workloads", return_value=[rec]), \
         patch("src.explain.fetch_oom_state", return_value={}), \
         patch("src.explain.detect_oom_events", return_value={}), \
         patch("src.explain.probe_data_access", return_value=(True, "1 series", False)), \
         patch("src.explain.list_pods", return_value=({"acme": []}, set())), \
         patch("src.explain.build_pod_requests_lookup", return_value={("acme", "api"): pod}), \
         patch("src.hpa.discover_for_workloads",
               return_value={("acme", "Deployment", "api"): [_hpa_autoscaler(70)]}), \
         patch("src.writeback_webhook._query_prom_values",
               return_value=_prom(cpu_req=800, cpu_lim=1600, mem_req=256 * M, mem_lim=512 * M)), \
         patch("src.writeback_webhook.assess_container", return_value=NOT_HELD), \
             patch("src.writeback_webhook._hpa_query_scale_out", side_effect=_no_scale_out):
        rc = explain.run_explain("acme/api", ecfg, apps_api=MagicMock(), batch_api=MagicMock(), core_api=core,
                                 custom_api=MagicMock(), as_json=False, out=out, err=err)
    text = out.getvalue()
    _check("[hpa-explain] explain prints the HPA plan with the target change",
           (rc, "HPA-aware plan: adjusted" in text, "target 70% -> 88%" in text), (0, True, True))
    _check("[hpa-explain] ...and the hpa guard line",
           any(ln.strip().startswith("hpa ") and "adjusted" in ln for ln in text.splitlines()), True)
    wrote = [c for c in core.method_calls if c[0].split(".")[0].startswith(("create", "patch", "replace", "delete"))]
    _check("[hpa-explain] read-only: no write call on the cluster", wrote, [])


def argparse_ns():
    import argparse
    return argparse.Namespace(mr=None, explain=None)


def section_fix_ops_server_access_log() -> None:
    _section("fix — probes and scrapes on the ops server write no access log line")
    import asyncio
    import logging
    import urllib.request

    from aiohttp import web

    from src import webhook_server

    async def _ok(_request):
        return web.Response(text="ok")

    admission_app = web.Application()
    admission_app.router.add_get("/mutate-pod", _ok)
    ops_app = web.Application()
    ops_app.router.add_get("/healthz", webhook_server._healthz)

    records: list[str] = []

    class _Grab(logging.Handler):
        def emit(self, record):
            records.append(record.getMessage())

    access = logging.getLogger("aiohttp.access")
    handler, level = _Grab(), access.level
    access.addHandler(handler)
    access.setLevel(logging.INFO)

    async def _drive():
        admission_runner, ops_runner = webhook_server._make_runners(admission_app, ops_app)
        ports = []
        for runner in (admission_runner, ops_runner):
            await runner.setup()
            site = web.TCPSite(runner, host="127.0.0.1", port=0)
            await site.start()
            ports.append(site._server.sockets[0].getsockname()[1])
        loop = asyncio.get_running_loop()
        statuses = []
        for port, path in ((ports[1], "/healthz"), (ports[0], "/mutate-pod")):
            url = f"http://127.0.0.1:{port}{path}"
            statuses.append(await loop.run_in_executor(
                None, lambda u=url: urllib.request.urlopen(u, timeout=5).status))
        await asyncio.sleep(0.05)
        await admission_runner.cleanup()
        await ops_runner.cleanup()
        return statuses

    try:
        statuses = asyncio.run(_drive())
    finally:
        access.removeHandler(handler)
        access.setLevel(level)

    _check("both servers answered", statuses, [200, 200])
    _check("no access line for the probe", [r for r in records if "/healthz" in r], [])
    _check("the admission request keeps its access line",
           len([r for r in records if "/mutate-pod" in r]), 1)


def section_fix_git_exit_codes_cap_and_zero_init() -> None:
    _section("fix — expected git exit codes, per-container cap by container, zero-initialised counters")
    from src import metrics, runstats
    from src.writeback_webhook import _run

    # ── #11: `git diff --cached --quiet` exiting 1 is an answer, not a failure ──
    m, exporter = _fresh_sync()

    def git_body() -> int:
        def run_rc(rc, argv, **kw):
            with patch("src.writeback_webhook.subprocess.run",
                       return_value=MagicMock(returncode=rc, stdout="", stderr="")):
                _run(argv, allow_nonzero=True, **kw)
        run_rc(1, ["git", "-C", "d", "diff", "--cached", "--quiet"])      # changes staged: expected
        run_rc(0, ["git", "-C", "d", "diff", "--cached", "--quiet"])
        run_rc(1, ["git", "-C", "d", "push", "origin", "b"])              # rejected push: a real failure
        run_rc(2, ["git", "-C", "d", "diff", "--cached", "--quiet"])      # git error, not "differences"
        return 0
    runstats.observed_sync(git_body)
    G = "resource_updater_sync_git_operations"
    _check("[git-exit] diff --quiet: exit 0 and exit 1 are both ok", _gauge(m, G, op="diff", outcome="ok"), 2.0)
    _check("[git-exit] diff --quiet: exit 2 is still nonzero", _gauge(m, G, op="diff", outcome="nonzero"), 1.0)
    _check("[git-exit] a rejected push stays nonzero", _gauge(m, G, op="push", outcome="nonzero"), 1.0)

    # ── #12: cap by containers, both resources kept, deterministic order ──
    from src.health import NOT_HELD
    from src.writeback_webhook import _build_entries
    live = {("acme", "api"): {"containers": {c: {"requests": {"cpu": "10m", "memory": "64Mi"},
                                                  "limits": {"cpu": "20m", "memory": "128Mi"}}
                                             for c in ("zeta", "alpha", "mid")}}}

    def pc_body() -> int:
        with _log_module.phase_ctx("recommend"):
            with patch("src.writeback_webhook._query_prom_values", return_value=_prom()), \
                 patch("src.writeback_webhook.assess_container", return_value=NOT_HELD):
                _build_entries([(_wl(containers=("zeta", "alpha", "mid")), _cfg())], oom_state_lookup=live)
        return 0
    m, exporter = _fresh_sync()
    with patch.dict(os.environ, {"KRU_METRICS_PER_CONTAINER": "true", "KRU_METRICS_PER_CONTAINER_MAX": "2"}):
        runstats.observed_sync(pc_body)
    rows = {(s.labels["container"], s.labels["resource"]) for fam in m.registry.collect()
            if fam.name == "resource_updater_container_recommended_request" for s in fam.samples}
    _check("[cap] the cap counts containers: 2 containers kept, both resources each, sorted order",
           rows, {("alpha", "cpu"), ("alpha", "memory"), ("mid", "cpu"), ("mid", "memory")})

    # ── #13: known label values start at 0 so rate()/increase() see the first event ──
    text = metrics.Metrics("webhook").render().decode()
    for series in (
        'resource_updater_webhook_rollout_errors_total{reason="restart_failed"} 0.0',
        'resource_updater_webhook_rollout_errors_total{reason="status_read_errors"} 0.0',
        'resource_updater_webhook_watch_reconnects_total{cache="resourceoverrides"} 0.0',
        'resource_updater_webhook_watch_reconnects_total{cache="namespaces"} 0.0',
        'resource_updater_webhook_validation_requests_total{outcome="rejected"} 0.0',
        'resource_updater_webhook_admission_requests_total{outcome="patched",reason=""} 0.0',
        'resource_updater_webhook_rollout_restarts_total{kind="Deployment"} 0.0',
        "resource_updater_webhook_rollout_timeouts_total 0.0",
    ):
        _check(f"[zero-init] {series.split('{')[0].replace('resource_updater_webhook_', '')}"
               f"{('{' + series.split('{')[1].split('}')[0] + '}') if '{' in series else ''} starts at 0",
               series in text, True)
    _check("[zero-init] ...and a labelled sync gauge family still exposes nothing until it is set",
           any(ln.startswith("resource_updater_sync_workloads") for ln in _series(
               metrics.Metrics("sync").render().decode())), False)

    # ── #13: cache staleness: age of the last EVENT, not only of the last full list ──
    from src.webhook_cache import ResourceOverrideCache
    api = MagicMock()
    api.list_cluster_custom_object.return_value = {"metadata": {"resourceVersion": "1"}, "items": []}
    cache = ResourceOverrideCache(api)
    cache._initial_list()
    first = cache.last_event_at()
    time.sleep(0.02)
    cache._apply_event({"type": "ADDED", "object": {"metadata": {"namespace": "acme", "name": "a"},
                                                    "spec": {"selector": {"matchLabels": {"app": "a"}},
                                                             "containers": [{"name": "c", "requests": {"cpu": "1m"}}]}}})
    _check("[cache-age] a watch event advances the last-event time past the last full list",
           cache.last_event_at() > first >= cache.stats()[1], True)
    from src.webhook_server import _register_metric_callbacks
    mm = metrics.configure("webhook", strict=True)
    ns_cache = MagicMock()
    ns_cache.stats.return_value = (0, time.time())
    ns_cache.last_event_at.return_value = time.time()
    ns_cache.ready.return_value = True
    _register_metric_callbacks(cache, ns_cache, None, None)
    t = mm.render().decode()
    _check("[cache-age] both ages are exposed",
           ('resource_updater_webhook_cache_age_seconds{cache="resourceoverrides"}' in t,
            'resource_updater_webhook_cache_last_event_age_seconds{cache="resourceoverrides"}' in t), (True, True))
    _reset_telemetry()


def run() -> int:
    """Run every observability section; returns the failure count."""
    section_telemetry_settings()
    section_telemetry_disabled_is_inert()
    section_telemetry_spans_and_correlation()
    section_telemetry_failure_isolation()
    section_telemetry_collector_down_is_one_warning()
    section_metrics_catalog()
    section_webhook_metrics_and_spans()
    section_webhook_metrics_endpoint()
    section_webhook_subsystem_metrics()
    section_decision_record_schema()
    section_decision_record_baseline()
    section_decision_record_paths()
    section_decision_record_logging()
    section_sync_run_metrics()
    section_sync_prometheus_and_writeback()
    section_explain()
    section_chart_observability()
    section_dashboard()
    section_docs_cover_the_surface()
    section_fix_token_never_reaches_telemetry()
    section_fix_pushgateway_semantics()
    section_fix_flush_budget_and_span_tree()
    section_fix_chart_grouping_and_zero()
    section_fix_explain()
    section_fix_git_exit_codes_cap_and_zero_init()
    section_fix_ops_server_access_log()
    section_integration_decision_stages()
    section_integration_workload_outcomes()
    section_integration_prometheus_calls_and_secrets()
    section_integration_explain()
    section_integration_hpa_observability()
    return _failures


if __name__ == "__main__":
    sys.exit(1 if run() else 0)
