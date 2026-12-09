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
    logging.getLogger("opentelemetry").setLevel(logging.CRITICAL)   # expected exporter noise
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


def run() -> int:
    """Run every observability section; returns the failure count."""
    section_telemetry_settings()
    section_telemetry_disabled_is_inert()
    section_telemetry_spans_and_correlation()
    section_telemetry_failure_isolation()
    section_metrics_catalog()
    section_webhook_metrics_and_spans()
    section_webhook_metrics_endpoint()
    section_webhook_subsystem_metrics()
    return _failures


if __name__ == "__main__":
    sys.exit(1 if run() else 0)
