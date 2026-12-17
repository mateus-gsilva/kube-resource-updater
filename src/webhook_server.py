"""
Mutation webhook HTTP server.

Wires together:
  - ResourceOverrideCache (src/webhook_cache.py) — informer-style watch + in-memory index.
  - build_patches (src/webhook_patch.py)         — compute container resource patches.
  - aiohttp                                       — TLS server bound to certs from cert-manager.

The server exposes:
  POST /mutate-pod      — admission webhook endpoint (TLS, AdmissionReview v1)
  GET  /healthz         — liveness (always 200 once the cache is started)
  GET  /readyz          — readiness (200 only after initial cache populated)
  GET  /metrics         — Prometheus exposition (admission counters)

The server intentionally has no business knowledge beyond 'apply patches from cache'.
All decisions about which workloads to manage live in the CR (selector + container list).
"""
from __future__ import annotations

from dataclasses import dataclass, field

import base64
import json
import os
import ssl
import time
from typing import Any

from aiohttp import web

from kubernetes import client

from src import log as _log_module
from src import metrics as _metrics
from src import telemetry as _telemetry
from src.overrides import is_workload_skipped
from src.namespaces import NamespacePolicy
from src.webhook_cache import NamespaceCache, ResourceOverrideCache
from src.webhook_hpa import admits_patch, build_hpa_patches
from src.webhook_hpa_readmit import HpaReadmitter
from src.webhook_patch import build_patches, patches_to_jsonpatch, patched_containers_per_cr
from src.webhook_resize import InPlaceResizer
from src.webhook_rollout import RolloutTrigger
from src.webhook_status import StatusUpdater
from src import webhook_validate

_log = _log_module.get(__name__)


# --------------------------------------------------------------------------- #
# Metrics (lightweight; no prometheus_client dep — simple text exposition)    #
# --------------------------------------------------------------------------- #

class _Metrics:
    """Counters exposed via /metrics in Prometheus text exposition format.

    Kept dependency-free on purpose: the tool already ships with `requests` and
    `kubernetes`, both heavy enough; adding `prometheus_client` for a handful of
    counters is overkill. The format is simple and stable.
    """
    def __init__(self) -> None:
        self.admissions_total = 0
        self.admissions_patched = 0
        self.admissions_skipped_cache_unready = 0
        self.admissions_skipped_namespace_not_enabled = 0
        self.admissions_skipped_pod_skip_annotation = 0
        self.admissions_skipped_no_match = 0
        self.admission_errors = 0
        # Validating webhook (separate path; only emitted when
        # webhook.validating.enabled is on and the chart wires the
        # ValidatingWebhookConfiguration).
        self.validations_total = 0
        self.validations_rejected = 0
        # Autoscaler admission (webhook.hpa.enabled).
        self.hpa_admissions_total = 0
        self.hpa_admissions_patched = 0

    def render(self) -> str:
        return (
            "# HELP resource_updater_webhook_admissions_total Pod admission requests received.\n"
            "# TYPE resource_updater_webhook_admissions_total counter\n"
            f"resource_updater_webhook_admissions_total {self.admissions_total}\n"
            "# HELP resource_updater_webhook_admissions_patched_total Admissions where at least one container was patched.\n"
            "# TYPE resource_updater_webhook_admissions_patched_total counter\n"
            f"resource_updater_webhook_admissions_patched_total {self.admissions_patched}\n"
            "# HELP resource_updater_webhook_admissions_skipped_cache_unready_total Admissions skipped because a cache had not finished initial list.\n"
            "# TYPE resource_updater_webhook_admissions_skipped_cache_unready_total counter\n"
            f"resource_updater_webhook_admissions_skipped_cache_unready_total {self.admissions_skipped_cache_unready}\n"
            "# HELP resource_updater_webhook_admissions_skipped_namespace_not_enabled_total Admissions short-circuited because the namespace lacks the kube-resource-updater.enabled annotation.\n"
            "# TYPE resource_updater_webhook_admissions_skipped_namespace_not_enabled_total counter\n"
            f"resource_updater_webhook_admissions_skipped_namespace_not_enabled_total {self.admissions_skipped_namespace_not_enabled}\n"
            "# HELP resource_updater_webhook_admissions_skipped_pod_skip_annotation_total Admissions short-circuited because the pod carries kube-resource-updater.skip=true.\n"
            "# TYPE resource_updater_webhook_admissions_skipped_pod_skip_annotation_total counter\n"
            f"resource_updater_webhook_admissions_skipped_pod_skip_annotation_total {self.admissions_skipped_pod_skip_annotation}\n"
            "# HELP resource_updater_webhook_admissions_skipped_no_match_total Admissions skipped because no override matched the pod.\n"
            "# TYPE resource_updater_webhook_admissions_skipped_no_match_total counter\n"
            f"resource_updater_webhook_admissions_skipped_no_match_total {self.admissions_skipped_no_match}\n"
            "# HELP resource_updater_webhook_admission_errors_total Admissions returned with an error response (failurePolicy: Ignore makes these non-blocking).\n"
            "# TYPE resource_updater_webhook_admission_errors_total counter\n"
            f"resource_updater_webhook_admission_errors_total {self.admission_errors}\n"
            "# HELP resource_updater_webhook_validations_total ResourceOverride validations seen by the validating webhook.\n"
            "# TYPE resource_updater_webhook_validations_total counter\n"
            f"resource_updater_webhook_validations_total {self.validations_total}\n"
            "# HELP resource_updater_webhook_validations_rejected_total ResourceOverride validations that returned Allowed=false (selector/container overlap).\n"
            "# TYPE resource_updater_webhook_validations_rejected_total counter\n"
            f"resource_updater_webhook_validations_rejected_total {self.validations_rejected}\n"
            "# HELP resource_updater_webhook_hpa_admissions_total Autoscaler (HPA / adapter object) admission requests received.\n"
            "# TYPE resource_updater_webhook_hpa_admissions_total counter\n"
            f"resource_updater_webhook_hpa_admissions_total {self.hpa_admissions_total}\n"
            "# HELP resource_updater_webhook_hpa_admissions_patched_total Autoscaler admissions where a target was rewritten.\n"
            "# TYPE resource_updater_webhook_hpa_admissions_patched_total counter\n"
            f"resource_updater_webhook_hpa_admissions_patched_total {self.hpa_admissions_patched}\n"
        )


# --------------------------------------------------------------------------- #
# Per-request telemetry (labelled metrics + one span). Best-effort by design:   #
# nothing in here may change the AdmissionReview answer.                       #
# --------------------------------------------------------------------------- #

class _AdmissionObs:
    """One admission request's span, outcome counter and latency observation.

    The handler marks the outcome at each exit; `finish()` (called from a
    `finally`) records it exactly once. Outcomes: `patched`, `noop` (admitted
    untouched on purpose), `no_cr` (namespace enabled, no override matched) and
    `error` (the webhook failed open, see `failurePolicy: Ignore`).
    """

    def __init__(self) -> None:
        self._t0 = time.perf_counter()
        self._outcome = ""
        self._reason = ""
        self._done = False
        try:
            self._span = _telemetry.span("kru.webhook.admission")
        except Exception:   # noqa: BLE001
            self._span = None

    def set(self, **attributes: Any) -> None:
        try:
            if self._span is not None:
                self._span.set(**attributes)
        except Exception:   # noqa: BLE001
            pass

    def outcome(self, outcome: str, reason: str = "", **attributes: Any) -> None:
        self._outcome, self._reason = outcome, reason
        self.set(kru__outcome=outcome, kru__reason=reason or None, **attributes)

    def finish(self) -> None:
        if self._done:
            return
        self._done = True
        outcome = self._outcome or "error"
        reason = self._reason if self._outcome else "unhandled"
        try:
            _metrics.inc("resource_updater_webhook_admission_requests_total",
                         outcome=outcome, reason=reason)
            _metrics.observe("resource_updater_webhook_admission_duration_seconds",
                             time.perf_counter() - self._t0, outcome=outcome)
        except Exception:   # noqa: BLE001
            pass
        if self._span is not None:
            if not self._outcome:
                self.set(kru__outcome=outcome, kru__reason=reason)
            try:
                self._span.end()
            except Exception:   # noqa: BLE001
                pass


def _count_validation(outcome: str) -> None:
    try:
        _metrics.inc("resource_updater_webhook_validation_requests_total", outcome=outcome)
    except Exception:   # noqa: BLE001
        pass


# --------------------------------------------------------------------------- #
# AdmissionReview helpers                                                      #
# --------------------------------------------------------------------------- #

def _allow_response(uid: str, patches: list[dict] | None = None,
                    warnings: list[str] | None = None) -> dict[str, Any]:
    """Build an AdmissionReview response with optional patch and warnings.

    The response always allows the request (failurePolicy: Ignore is paired with
    'always allow' here — we patch when we can, skip silently otherwise).
    """
    response: dict[str, Any] = {
        "uid": uid,
        "allowed": True,
    }
    if patches:
        response["patchType"] = "JSONPatch"
        response["patch"] = base64.b64encode(json.dumps(patches).encode()).decode()
    if warnings:
        response["warnings"] = warnings
    return {
        "apiVersion": "admission.k8s.io/v1",
        "kind": "AdmissionReview",
        "response": response,
    }


def _error_response(uid: str, message: str) -> dict[str, Any]:
    """Build an admission response that allows the request but surfaces an error.

    With failurePolicy: Ignore on the MutatingWebhookConfiguration, returning
    `allowed: true` even on error means a webhook bug never blocks deployments.
    The error is recorded in the metrics counter and the warnings field.
    """
    return {
        "apiVersion": "admission.k8s.io/v1",
        "kind": "AdmissionReview",
        "response": {
            "uid": uid,
            "allowed": True,
            "warnings": [f"resource-updater-webhook: {message}"],
        },
    }


# --------------------------------------------------------------------------- #
# Handlers                                                                     #
# --------------------------------------------------------------------------- #

def _make_mutate_handler(
    cr_cache: ResourceOverrideCache,
    ns_cache: NamespaceCache,
    metrics: _Metrics,
    status_updater: StatusUpdater | None,
):
    async def _mutate(request: web.Request, obs: _AdmissionObs) -> web.Response:
        metrics.admissions_total += 1
        try:
            review = await request.json()
        except Exception:
            metrics.admission_errors += 1
            obs.outcome("error", "invalid_review")
            return web.json_response(
                _error_response("", "invalid AdmissionReview JSON"),
                status=200,
            )

        req = review.get("request") or {}
        uid = req.get("uid", "")
        pod = req.get("object") or {}
        pod_meta = pod.get("metadata") or {}
        namespace = pod_meta.get("namespace") or req.get("namespace") or ""
        obs.set(k8s__namespace__name=namespace, k8s__pod__name=pod_meta.get("name") or None)

        # Cache-readiness gate covers both informers — without either, we cannot
        # safely decide. failurePolicy: Ignore on the MutatingWebhookConfiguration
        # turns this into a benign "admit with chart defaults" path.
        if not (cr_cache.ready() and ns_cache.ready()):
            metrics.admissions_skipped_cache_unready += 1
            obs.outcome("noop", "cache_unready")
            return web.json_response(_allow_response(uid))

        # Phase-4 short-circuit #1: namespace not selected (annotation, include
        # list or defaultEnabled — see src/namespaces.py). Cheapest path —
        # no CR cache scan, no label match. Most pod admissions in a real
        # cluster land here (a few opted-in namespaces vs many that aren't).
        if not ns_cache.is_enabled(namespace):
            metrics.admissions_skipped_namespace_not_enabled += 1
            obs.outcome("noop", "namespace_not_enabled")
            return web.json_response(_allow_response(uid))

        # Phase-4 short-circuit #2: per-pod escape hatch. Lets an operator
        # bypass the webhook on a single deployment without touching the
        # namespace's opt-in state. annotations live next to labels in the
        # AdmissionReview — read directly, no cache needed.
        if is_workload_skipped(pod_meta.get("annotations") or {}):
            metrics.admissions_skipped_pod_skip_annotation += 1
            obs.outcome("noop", "pod_skip_annotation")
            return web.json_response(_allow_response(uid))

        labels = pod_meta.get("labels") or {}

        try:
            matches = cr_cache.lookup(namespace, labels)
        except Exception as exc:
            _log.exception("cr cache lookup failed for pod in %s", namespace)
            metrics.admission_errors += 1
            obs.outcome("error", "cache_lookup_failed")
            return web.json_response(_error_response(uid, f"cache lookup failed: {exc}"))

        if not matches:
            metrics.admissions_skipped_no_match += 1
            obs.outcome("no_cr", "no_matching_override", kru__override__matched=0)
            return web.json_response(_allow_response(uid))

        obs.set(kru__override__matched=len(matches),
                kru__override__names=sorted(f"{ro.namespace}/{ro.name}" if ro.namespace != namespace
                                            else ro.name for ro in matches))
        try:
            ops = build_patches(pod, matches)
        except Exception as exc:
            _log.exception("patch build failed for pod in %s", namespace)
            metrics.admission_errors += 1
            obs.outcome("error", "patch_build_failed")
            return web.json_response(_error_response(uid, f"patch build failed: {exc}"))

        if not ops:
            metrics.admissions_skipped_no_match += 1
            obs.outcome("noop", "no_patch_ops", kru__patch__ops=0)
            return web.json_response(_allow_response(uid))

        # Status writer is optional (chart's webhook.status.enabled). When
        # off, status_updater is None and we skip the bookkeeping entirely.
        # Record `lastAppliedAt` ONLY for CRs that actually contributed
        # a container patch. Pre-fix the loop ran over every selector-
        # matched CR, including ones whose container list didn't overlap
        # with the pod and ones that lost the last-wins on duplicate
        # container names — `kubectl get ro -A` then showed a fresh
        # timestamp on CRs that contributed nothing for THIS pod.
        # (Audit framework bug-hunt on webhook_server.py admission path.)
        #
        # Skip the status write entirely on dry-run admissions.
        # MutatingWebhookConfiguration declares sideEffects: None, which is
        # the k8s contract that the webhook produces NO persistent side
        # effects on ANY request — including `kubectl apply --dry-run=server`.
        # The AdmissionReview request carries request.dryRun=true in that
        # case.  Writing to ResourceOverride.status from a dry-run path
        # violates that contract.  The mutation patches themselves are still
        # computed and returned; the apiserver discards them on dry-run.
        # sideEffects: None remains correct after this fix — the code is now
        # genuinely side-effect-free on every code path, including dry-run.
        if status_updater is not None and not req.get("dryRun"):
            containers_per_cr = patched_containers_per_cr(pod, matches)
            for cr_id, container_set in containers_per_cr.items():
                ns_part, name_part = cr_id.split("/", 1)
                status_updater.record(ns_part, name_part, container_set)

        metrics.admissions_patched += 1
        obs.outcome("patched", kru__patch__ops=len(ops))
        _metrics.inc("resource_updater_webhook_patch_operations_total", len(ops), kind="resources")
        return web.json_response(_allow_response(uid, patches_to_jsonpatch(ops)))

    async def mutate(request: web.Request) -> web.Response:
        obs = _AdmissionObs()
        try:
            return await _mutate(request, obs)
        finally:
            obs.finish()

    return mutate


def _make_mutate_hpa_handler(
    cr_cache: ResourceOverrideCache,
    ns_cache: NamespaceCache,
    metrics: _Metrics,
    enabled: bool,
):
    """AdmissionReview handler for HorizontalPodAutoscaler (and scaler-adapter
    object) CREATE and UPDATE: rewrites the target utilization from the CR whose
    `spec.hpa.ref` names the object (matched by namespace + kind + name).

    Opt-in (`webhook.hpa.enabled`): with it off the handler admits everything
    untouched without consulting the CR cache. Same fail-open contract as the
    pod handler — every outcome is `allowed: true`.
    """
    async def mutate(request: web.Request) -> web.Response:
        metrics.hpa_admissions_total += 1
        try:
            review = await request.json()
        except Exception:
            metrics.admission_errors += 1
            return web.json_response(_error_response("", "invalid AdmissionReview JSON"))
        req = review.get("request") or {}
        uid = req.get("uid", "")
        if not enabled:
            return web.json_response(_allow_response(uid))
        obj = req.get("object") or {}
        meta = obj.get("metadata") or {}
        namespace = meta.get("namespace") or req.get("namespace") or ""
        if not (cr_cache.ready() and ns_cache.ready()):
            metrics.admissions_skipped_cache_unready += 1
            return web.json_response(_allow_response(uid))
        if not ns_cache.is_enabled(namespace):
            return web.json_response(_allow_response(uid))
        # The skip annotation, and an HPA a scaler generated (owned by that
        # scaler's object, which is what the CR names via its adapter; the owner
        # would undo a patch). Shared with the re-admit trigger.
        if not admits_patch(obj):
            return web.json_response(_allow_response(uid))
        try:
            override = cr_cache.lookup_hpa(namespace, obj.get("kind", ""), meta.get("name", ""))
            ops = build_hpa_patches(obj, override, f"{namespace}/{meta.get('name', '')}") \
                if override is not None else []
        except Exception as exc:
            _log.exception("hpa patch build failed for %s in %s", meta.get("name"), namespace)
            metrics.admission_errors += 1
            return web.json_response(_error_response(uid, f"hpa patch build failed: {exc}"))
        if not ops:
            return web.json_response(_allow_response(uid))
        metrics.hpa_admissions_patched += 1
        return web.json_response(_allow_response(uid, patches_to_jsonpatch(ops)))

    return mutate


def _make_validate_handler(cr_cache: ResourceOverrideCache, metrics: _Metrics):
    """AdmissionReview handler for ResourceOverride CREATE/UPDATE.

    Delegates the overlap check to `src/webhook_validate.py`; metrics
    counters mirror the mutating side so an operator can dashboard
    "rejections" the same way they do "patches".
    """
    async def validate(request: web.Request) -> web.Response:
        metrics.validations_total += 1
        try:
            review = await request.json()
        except Exception:
            metrics.admission_errors += 1
            _count_validation("error")
            return web.json_response(
                webhook_validate.allow("", "invalid AdmissionReview JSON"),
                status=200,
            )
        try:
            response = webhook_validate.validate(review, cr_cache)
        except Exception:
            _log.exception("[validate] handler raised; admitting to avoid lockout")
            metrics.admission_errors += 1
            _count_validation("error")
            uid = (review.get("request") or {}).get("uid", "")
            return web.json_response(webhook_validate.allow(uid, "validator error"))
        if not response.get("response", {}).get("allowed", True):
            metrics.validations_rejected += 1
            _count_validation("rejected")
        else:
            _count_validation("allowed")
        return web.json_response(response)
    return validate


@dataclass
class _Triggers:
    rollout: "RolloutTrigger | None"
    resizer: "InPlaceResizer | None"
    event_callback: object
    seed_callback: object
    # Filled with the CR cache once it exists (the resizer looks CRs up in it).
    cr_cache_ref: list = field(default_factory=list)
    hpa_readmitter: "HpaReadmitter | None" = None


def _resize_supported(core_api) -> bool:
    """True when the apiserver serves the `pods/resize` subresource (Kubernetes
    1.33+). Discovery errors count as supported: the runtime 404 handling still
    falls back per workload."""
    try:
        resources = core_api.get_api_resources().resources or []
    except Exception as exc:  # noqa: BLE001
        _log.warning("[resize] could not read API discovery (%s); assuming pods/resize is served", exc)
        return True
    return any(getattr(r, "name", None) == "pods/resize" for r in resources)


def _server_minor(version_api) -> int | None:
    try:
        code = version_api.get_code()
        return int("".join(ch for ch in str(code.minor) if ch.isdigit()))
    except Exception:  # noqa: BLE001
        return None


def _build_triggers(ns_cache, custom_objects_api, *, auto_rollout: dict,
                    in_place_resize: "dict | None", dry_run: bool,
                    hpa_readmit: "dict | None" = None) -> _Triggers:
    """Build the auto-rollout trigger, the in-place resizer and the autoscaler
    re-admit trigger, and the CR cache callbacks that feed them.

    `hpa_readmit` (`{"enabled": bool, "adapters": [ids]}`) is independent of the
    other two: it touches autoscalers, never workloads or pods.

    With in-place resize off (or not served by the cluster) the result is the
    rollout trigger alone, exactly as before the resizer existed. With it on,
    the resizer is built first so the rollout trigger leaves the workloads opted
    in to it alone and shares its workload listing; the resizer calls the
    trigger's `fallback()` for what it cannot resize.
    """
    in_place = dict(in_place_resize or {})
    cr_cache_ref: list = []
    resizer: InPlaceResizer | None = None
    if in_place.get("enabled") and in_place.get("scope_invalid"):
        _log.error("[resize] WEBHOOK_IN_PLACE_RESIZE_SCOPE is not a JSON object: the webhook cannot "
                   "tell which pods admission patches, so in-place resize is NOT started; "
                   "autoRollout handles every workload as without it")
    elif in_place.get("enabled"):
        core = client.CoreV1Api()
        if not _resize_supported(core):
            _log.warning("[resize] webhook.inPlaceResize.enabled=true but the apiserver does not serve "
                         "pods/resize (Kubernetes 1.33+ needed): in-place resize is NOT started; "
                         "autoRollout behaves as without it")
        else:
            minor = _server_minor(client.VersionApi())
            resizer = InPlaceResizer(
                core_api=core,
                apps_api=client.AppsV1Api(),
                ns_cache=ns_cache,
                cr_lookup=lambda ns, labels: cr_cache_ref[0].lookup(ns, labels),
                cr_get=lambda ns, name: cr_cache_ref[0].get(ns, name),
                custom_api=custom_objects_api,
                helm_default_enabled=bool(in_place.get("default_enabled", False)),
                allow_limits=bool(in_place.get("limits", False)),
                allow_restart_container=bool(in_place.get("allow_restart_container", False)),
                # 1.33 / 1.34 reject a memory-limit decrease with a NotRequired policy.
                allow_memory_limit_decrease=minor is None or minor >= 35,
                admission_scope=in_place.get("scope"),
                debounce_seconds=int(in_place.get("debounce_seconds", 30)),
                max_concurrent=int(in_place.get("max_concurrent", 1)),
                pod_interval_seconds=int(in_place.get("pod_interval_seconds", 2)),
                observe_timeout_seconds=int(in_place.get("observe_timeout_seconds", 120)),
                dry_run=dry_run,
            )
    rollout: RolloutTrigger | None = None
    event_cb = seed_cb = None
    if auto_rollout.get("enabled"):
        # `enabled` turns on the *machinery* (the trigger + the apps/* RBAC).
        # Whether a workload is restarted is opt-in per workload / namespace via
        # the `kube-resource-updater.autoRollout` annotation; `default_enabled`
        # (`webhook.autoRollout.defaultEnabled`, default false) applies when
        # neither sets it.
        rollout = RolloutTrigger(
            apps_api=client.AppsV1Api(),
            ns_cache=ns_cache,
            helm_default_enabled=bool(auto_rollout.get("default_enabled", False)),
            debounce_seconds=int(auto_rollout.get("debounce_seconds", 30)),
            max_concurrent=int(auto_rollout.get("max_concurrent", 1)),
            min_interval_seconds=int(auto_rollout.get("min_interval_seconds", 0)),
            rollout_timeout_seconds=int(auto_rollout.get("timeout_seconds", 600)),
            dry_run=dry_run,
            in_place_enabled=resizer.enabled_for if resizer is not None else None,
            workload_lister=resizer.workloads_for if resizer is not None else None,
            # Skip a restart whose CR values the workload's pods already run.
            core_api=client.CoreV1Api(),
        )
        rollout.start()
        event_cb, seed_cb = rollout.handle_event, rollout.seed
        _log.info("[rollout] auto-rollout machinery enabled (debounce %ds, maxConcurrent %d, "
                  "minInterval %ds); restarts only workloads opted in by the "
                  "kube-resource-updater.autoRollout annotation (workload > namespace), "
                  "default when unset: %s (webhook.autoRollout.defaultEnabled)",
                  int(auto_rollout.get("debounce_seconds", 30)), int(auto_rollout.get("max_concurrent", 1)),
                  int(auto_rollout.get("min_interval_seconds", 0)),
                  "opted in" if auto_rollout.get("default_enabled") else "not opted in")
    else:
        _log.info("[rollout] auto-rollout disabled (webhook.autoRollout.enabled=false)")

    if resizer is not None:
        resizer.attach_rollout(rollout)
        event_cb, seed_cb = _fan_out((resizer.handle_event, resizer.seed), (event_cb, seed_cb))
        resizer.start()
        _log.info("[resize] in-place resize enabled (debounce %ss, maxConcurrent %s pods, "
                  "podInterval %ss, limits %s, allowRestartContainer %s, admission scope %s); "
                  "resizes only workloads opted in by the kube-resource-updater.inPlaceResize "
                  "annotation (workload > namespace), default when unset: %s "
                  "(webhook.inPlaceResize.defaultEnabled); fallback to restart: %s",
                  in_place.get("debounce_seconds", 30), in_place.get("max_concurrent", 1),
                  in_place.get("pod_interval_seconds", 2),
                  str(bool(in_place.get("limits"))).lower(),
                  str(bool(in_place.get("allow_restart_container"))).lower(),
                  "from the chart" if in_place.get("scope") is not None else "unknown (not restricted)",
                  "opted in" if in_place.get("default_enabled") else "not opted in",
                  "autoRollout (per its own opt-in)" if rollout is not None
                  else "none (webhook.autoRollout.enabled=false), WARNING only")
    elif not in_place.get("enabled"):
        _log.info("[resize] in-place resize disabled (webhook.inPlaceResize.enabled=false)")
    readmitter: HpaReadmitter | None = None
    readmit = dict(hpa_readmit or {})
    if readmit.get("enabled"):
        readmitter = HpaReadmitter(custom_objects_api, ns_cache,
                                   adapter_ids=readmit.get("adapters") or (), dry_run=dry_run)
        event_cb, seed_cb = _fan_out((event_cb, seed_cb), (readmitter.handle_event, readmitter.seed))
        readmitter.start()
        _log.info("[hpa-readmit] autoscalers are re-admitted when their ResourceOverride's spec.hpa "
                  "changes, and checked once at startup (webhook.hpa.readmitOnChange=true)")
    else:
        _log.info("[hpa-readmit] disabled (webhook.hpa.enabled and webhook.hpa.readmitOnChange "
                  "must both be true)")
    return _Triggers(rollout, resizer, event_cb, seed_cb, cr_cache_ref, readmitter)


def _fan_out(first: tuple, second: tuple) -> tuple:
    """Event and seed callbacks calling `first` then `second` (either may be None).
    The resizer goes first so the rollout trigger sees the same CR event after it;
    each consumer keeps its own last-known baseline."""
    def chain(a, b):
        if a is None or b is None:
            return a or b

        def both(*args):
            try:
                a(*args)
            finally:
                b(*args)
        return both
    return chain(first[0], second[0]), chain(first[1], second[1])


def _register_metric_callbacks(cr_cache, ns_cache, rollout_trigger, cert_expiry_fn,
                               resizer=None, hpa_readmitter=None) -> None:
    """Gauges sampled at scrape time from the live caches, rollout trigger and cert."""
    caches = {"resourceoverrides": cr_cache, "namespaces": ns_cache}

    def _objects():
        return [({"cache": name}, c.stats()[0]) for name, c in caches.items()]

    def _age():
        now = time.time()
        return [({"cache": name}, now - listed_at)
                for name, c in caches.items() for listed_at in [c.stats()[1]] if listed_at is not None]

    def _event_age():
        now = time.time()
        return [({"cache": name}, now - last) for name, c in caches.items()
                for last in [c.last_event_at()] if last is not None]

    def _ready():
        return [({"cache": name}, 1.0 if c.ready() else 0.0) for name, c in caches.items()]

    _metrics.get().callback_gauge("resource_updater_webhook_cache_objects", _objects)
    _metrics.get().callback_gauge("resource_updater_webhook_cache_age_seconds", _age)
    _metrics.get().callback_gauge("resource_updater_webhook_cache_last_event_age_seconds", _event_age)
    _metrics.get().callback_gauge("resource_updater_webhook_cache_ready", _ready)
    if resizer is not None:
        _metrics.get().callback_gauge("resource_updater_webhook_inplace_resize_jobs",
                                      lambda: [({}, resizer.stats()[0])])
        _metrics.get().callback_gauge("resource_updater_webhook_inplace_resize_pods_in_flight",
                                      lambda: [({}, resizer.stats()[1])])
    if rollout_trigger is not None:
        _metrics.get().callback_gauge("resource_updater_webhook_rollout_queue_depth",
                                      lambda: [({}, rollout_trigger.stats()[0])])
        _metrics.get().callback_gauge("resource_updater_webhook_rollout_in_flight",
                                      lambda: [({}, rollout_trigger.stats()[1])])
    if hpa_readmitter is not None:
        _metrics.get().callback_gauge("resource_updater_webhook_hpa_readmit_queue_depth",
                                      lambda: [({}, hpa_readmitter.stats())])
    if cert_expiry_fn is not None:
        _metrics.get().callback_gauge(
            "resource_updater_webhook_cert_expiry_seconds",
            lambda: [({}, v)] if (v := cert_expiry_fn()) is not None else [])


async def _healthz(_request: web.Request) -> web.Response:
    return web.Response(text="ok")


def _make_readyz_handler(cr_cache: ResourceOverrideCache, ns_cache: NamespaceCache):
    async def readyz(_request: web.Request) -> web.Response:
        # Both informers must have completed their initial list before the
        # webhook can safely admit traffic. Returning 503 keeps the apiserver
        # from sending requests during the few hundred milliseconds of bootstrap.
        if cr_cache.ready() and ns_cache.ready():
            return web.Response(text="ok")
        return web.Response(status=503, text="cache not ready")
    return readyz


def _make_metrics_handler(metrics: _Metrics):
    async def serve(_request: web.Request) -> web.Response:
        # Parameterised media type (Prometheus text exposition) goes in an
        # explicit header — aiohttp's content_type= slot takes a bare token.
        # Legacy hand-rolled counters first (names are a documented contract and
        # the shipped PrometheusRule alerts on them), then the labelled registry.
        try:
            registry_text = _metrics.get().render()
        except Exception:   # noqa: BLE001 — never lose the legacy counters to this
            registry_text = b""
        return web.Response(
            body=metrics.render().encode("utf-8") + registry_text,
            headers={"Content-Type": "text/plain; version=0.0.4; charset=utf-8"},
        )
    return serve


# --------------------------------------------------------------------------- #
# Entrypoint                                                                   #
# --------------------------------------------------------------------------- #

def _make_runners(admission_app: web.Application,
                  ops_app: web.Application) -> tuple[web.AppRunner, web.AppRunner]:
    """Runners for the two servers. The ops one writes no access log.

    kubelet probes /healthz and /readyz every few seconds and Prometheus scrapes
    /metrics; with aiohttp's default access log those requests were all but the
    whole log of a webhook pod (about 10 MB every 17 hours), enough to rotate the
    rollout and autoscaler lines out of the container log within the day. The
    admission server keeps its access log: one line per admission request.
    """
    return web.AppRunner(admission_app), web.AppRunner(ops_app, access_log=None)


def _build_ssl_context(cert_file: str, key_file: str, cert_reloader=None) -> ssl.SSLContext:
    """Server TLS context for the admission endpoint.

    With a `cert_reloader` (existingSecret TLS mode) the live context is handed
    to it, so a rotated mounted cert is reloaded into this very context by the
    cert watcher instead of restarting the pod.
    """
    ssl_ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    ssl_ctx.load_cert_chain(cert_file, key_file)
    if cert_reloader is not None:
        cert_reloader.attach_ssl_context(ssl_ctx)
    return ssl_ctx


def run(
    port: int,
    cert_dir: str,
    metrics_port: int,
    custom_objects_api,
    *,
    status_enabled: bool = True,
    status_flush_interval_seconds: int = 30,
    auto_rollout_enabled: bool = False,
    auto_rollout_default_enabled: bool = False,
    auto_rollout_debounce_seconds: int = 30,
    auto_rollout_max_concurrent: int = 1,
    auto_rollout_min_interval_seconds: int = 0,
    auto_rollout_timeout_seconds: int = 600,
    in_place_resize: "dict | None" = None,
    namespace_policy: NamespacePolicy | None = None,
    dry_run: bool = False,
    cert_reloader=None,
    cert_expiry_fn=None,
    hpa_enabled: bool = False,
    hpa_readmit_enabled: bool = False,
    hpa_adapters: "list[str] | tuple[str, ...]" = (),
) -> None:
    """Start the webhook server. Blocks until SIGTERM/SIGINT.

    `status_enabled` gates the in-memory writer that PATCHes
    `ResourceOverride.status.appliedToPodCount` + `lastAppliedAt` on a
    `status_flush_interval_seconds` ticker. The chart toggles this via
    `webhook.status.enabled`; when off, the chart also drops the
    `resourceoverrides/status:patch` RBAC verb so the running webhook
    never has the permission to escalate beyond what its config allows.
    """
    cert_file = os.path.join(cert_dir, "tls.crt")
    key_file = os.path.join(cert_dir, "tls.key")
    if not (os.path.exists(cert_file) and os.path.exists(key_file)):
        raise FileNotFoundError(
            f"webhook serving cert not found at {cert_dir} (expected tls.crt and tls.key — "
            "is cert-manager mounting the secret?)"
        )

    ns_cache = NamespaceCache(client.CoreV1Api(), namespace_policy)
    ns_cache.start()

    # The triggers are wired into the CR cache via its event / seed callbacks,
    # so they are built BEFORE the cache starts (see `_build_triggers`).
    triggers = _build_triggers(
        ns_cache, custom_objects_api,
        auto_rollout={
            "enabled": auto_rollout_enabled,
            "default_enabled": auto_rollout_default_enabled,
            "debounce_seconds": auto_rollout_debounce_seconds,
            "max_concurrent": auto_rollout_max_concurrent,
            "min_interval_seconds": auto_rollout_min_interval_seconds,
            "timeout_seconds": auto_rollout_timeout_seconds,
        },
        in_place_resize=in_place_resize, dry_run=dry_run,
        # Re-admission goes through /mutate-hpa: pointless (and without RBAC)
        # unless autoscaler mutation itself is on.
        hpa_readmit={"enabled": hpa_enabled and hpa_readmit_enabled, "adapters": list(hpa_adapters)},
    )
    rollout_trigger, resizer = triggers.rollout, triggers.resizer
    cr_event_callback, cr_seed_callback = triggers.event_callback, triggers.seed_callback

    cr_cache = ResourceOverrideCache(custom_objects_api, event_callback=cr_event_callback,
                                     seed_callback=cr_seed_callback)
    triggers.cr_cache_ref.append(cr_cache)
    cr_cache.start()

    status_updater: StatusUpdater | None = None
    if status_enabled:
        status_updater = StatusUpdater(custom_objects_api, status_flush_interval_seconds)
        status_updater.start()
        _log.info("[status] writer enabled (flush every %ds)", status_flush_interval_seconds)
    else:
        _log.info("[status] writer disabled (webhook.status.enabled=false)")

    metrics = _Metrics()
    _register_metric_callbacks(cr_cache, ns_cache, rollout_trigger, cert_expiry_fn, resizer,
                               triggers.hpa_readmitter)

    # Two separate aiohttp apps: HTTPS for admission (mutual contract with kube-apiserver),
    # plain HTTP for /healthz, /readyz, /metrics on a separate port. The metrics endpoint
    # must NOT live on the TLS port — Prometheus scraping expects HTTP and we don't want to
    # ship CA bundles around just to scrape counters.
    admission_app = web.Application()
    admission_app.router.add_post(
        "/mutate-pod",
        _make_mutate_handler(cr_cache, ns_cache, metrics, status_updater),
    )
    # Autoscaler target mutation. The route always exists; with
    # `hpa_enabled` off (webhook.hpa.enabled) it admits without touching
    # anything, and the chart does not register it with the apiserver at all.
    admission_app.router.add_post(
        "/mutate-hpa",
        _make_mutate_hpa_handler(cr_cache, ns_cache, metrics, hpa_enabled),
    )
    _log.info("[hpa] autoscaler target mutation %s (webhook.hpa.enabled=%s)",
              "enabled" if hpa_enabled else "disabled", str(hpa_enabled).lower())
    # Validating endpoint shares the TLS server with the mutating one —
    # same cert, same Service, different path. The chart's
    # ValidatingWebhookConfiguration (gated on webhook.validating.enabled)
    # is what decides whether the apiserver actually invokes it. With
    # the chart toggle off, the route exists but receives no traffic.
    admission_app.router.add_post(
        "/validate-resourceoverride",
        _make_validate_handler(cr_cache, metrics),
    )

    ops_app = web.Application()
    ops_app.router.add_get("/healthz", _healthz)
    ops_app.router.add_get("/readyz", _make_readyz_handler(cr_cache, ns_cache))
    ops_app.router.add_get("/metrics", _make_metrics_handler(metrics))

    ssl_ctx = _build_ssl_context(cert_file, key_file, cert_reloader)

    _log.info("webhook listening on :%d (TLS) and ops on :%d", port, metrics_port)

    # Run admission TLS and ops plain-HTTP servers on the same event loop.
    import asyncio
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    admission_runner, ops_runner = _make_runners(admission_app, ops_app)

    async def _serve():
        await admission_runner.setup()
        await ops_runner.setup()
        admission_site = web.TCPSite(admission_runner, host="0.0.0.0", port=port, ssl_context=ssl_ctx)
        ops_site = web.TCPSite(ops_runner, host="0.0.0.0", port=metrics_port)
        await admission_site.start()
        await ops_site.start()

    loop.run_until_complete(_serve())

    # kubelet sends SIGTERM (not SIGINT) when
    # terminating the pod. Pre-1.21.0 the loop only caught
    # KeyboardInterrupt (SIGINT, the ctrl-C signal), so the cleanup
    # block never ran on a k8s shutdown — daemons leaked, in-flight
    # admission requests cut abruptly, cache watches left dangling
    # for apiserver to time out. Register a SIGTERM handler that
    # stops the event loop the same way KeyboardInterrupt would, so
    # the finally-block cleanup runs uniformly on both shutdown paths.
    import signal as _signal
    def _request_shutdown() -> None:
        _log.info("webhook shutting down (SIGTERM)")
        loop.stop()
    try:
        loop.add_signal_handler(_signal.SIGTERM, _request_shutdown)
        loop.add_signal_handler(_signal.SIGINT, _request_shutdown)
    except (NotImplementedError, RuntimeError):
        # Windows / some restricted contexts don't allow add_signal_handler;
        # fall back to the KeyboardInterrupt path on those.
        pass

    try:
        loop.run_forever()
    except KeyboardInterrupt:
        # Belt + suspenders. add_signal_handler is supposed to convert
        # SIGINT into our handler, but tests that run loop.run_forever
        # in foreground without signal redirection may still raise here.
        _log.info("webhook shutting down (KeyboardInterrupt)")
    finally:
        loop.run_until_complete(admission_runner.cleanup())
        loop.run_until_complete(ops_runner.cleanup())
        cr_cache.stop()
        ns_cache.stop()
        if status_updater is not None:
            status_updater.stop()
        if resizer is not None:
            resizer.stop()
        if rollout_trigger is not None:
            rollout_trigger.stop()
        if triggers.hpa_readmitter is not None:
            triggers.hpa_readmitter.stop()
        loop.close()
