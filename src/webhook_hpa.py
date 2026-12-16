"""
JSONPatch generation for HPA (and optional scaler-adapter object) admission.

A ResourceOverride's optional `spec.hpa` names an autoscaler and carries the
target utilization the tool decided for each cpu / memory metric (see
`src/hpa.py`). When that autoscaler is admitted, this module rewrites just
those targets — the same way `src/webhook_patch.py` rewrites a pod's
resources from the CR.

Only `Utilization` metrics are touched: an `AverageValue` target is absolute
and does not move with the request. Container-scoped entries (a
`ContainerResource` metric, an adapter trigger scoped to a container) match by
container name; pod-level entries only match pod-level metrics.

The patch is minimal and idempotent: a metric already at the target yields no
operation, and no operation at all means no annotation either.
"""
from __future__ import annotations

import json

from src.hpa import HPA_SOURCE_ANNOTATION, metric_key, parse_source_targets
from src.hpa_adapters import adapter_for_kind
from src.overrides import is_workload_skipped
from src.webhook_cache import HpaMetricOverride, HpaOverride
from src.webhook_patch import PatchOp, _rfc6901_escape

APPLIED_FROM_ANNOTATION = "kube-resource-updater.applied-from"

_HPA_KIND = "HorizontalPodAutoscaler"


def _wanted(override: HpaOverride, resource: str, container: str | None) -> HpaMetricOverride | None:
    for m in override.metrics:
        if m.resource == resource and m.container == container:
            return m
    return None


def _hpa_ops(obj: dict, override: HpaOverride) -> list[tuple]:
    ops: list[tuple] = []
    for idx, metric in enumerate((obj.get("spec") or {}).get("metrics") or []):
        mtype = (metric or {}).get("type")
        if mtype == "Resource":
            field, body = "resource", metric.get("resource") or {}
            container = None
        elif mtype == "ContainerResource":
            field, body = "containerResource", metric.get("containerResource") or {}
            container = body.get("container") or None
        else:
            continue
        target = body.get("target") or {}
        if target.get("type") != "Utilization":
            continue
        want = _wanted(override, body.get("name"), container)
        if want is None or target.get("averageUtilization") == want.average_utilization:
            continue
        ops.append((
            "replace" if "averageUtilization" in target else "add",
            f"/spec/metrics/{idx}/{field}/target/averageUtilization",
            want.average_utilization, metric_key(body.get("name"), container),
            target.get("averageUtilization")))
    return ops


def _raw_ops(obj: dict, override: HpaOverride) -> list[tuple]:
    """`(op, path, value, metric_key, current_percent)` per target of `obj` that
    differs from the CR; empty when the object is not of the kind the CR names."""
    kind = obj.get("kind")
    if kind != override.kind:
        return []
    if kind == _HPA_KIND:
        return _hpa_ops(obj, override)
    adapter = adapter_for_kind(kind)
    return adapter.patch_ops(obj, override) if adapter is not None else []


def admits_patch(obj: dict) -> bool:
    """False for an autoscaler the admission handler never patches: one carrying
    `kube-resource-updater.skip: "true"`, or one a scaler generated (it has an
    owner, which is what the CR names via its adapter and would undo a patch)."""
    meta = obj.get("metadata") or {}
    return not is_workload_skipped(meta.get("annotations") or {}) and not meta.get("ownerReferences")


def target_changes(obj: dict, override: HpaOverride) -> list[tuple[str, object, object]]:
    """`(metric_key, live value, value the CR wants)` for every target admission
    would rewrite on `obj`. Non-empty exactly when the admission handler would
    answer with a patch: same object checks, same comparison (`_raw_ops`)."""
    if not admits_patch(obj):
        return []
    return [(o[3], o[4], o[2]) for o in _raw_ops(obj, override)]


def build_hpa_patches(obj: dict, override: HpaOverride, source_cr: str) -> list[PatchOp]:
    """JSONPatch operations bringing an HPA (or adapter object) in line with the CR.

    `source_cr` is `"namespace/name"` of the ResourceOverride, recorded in the
    `kube-resource-updater.applied-from` annotation when anything changed.
    Empty when the object is not of the kind the CR refers to or already
    carries every target.

    The value each patched metric carried *before* the patch — what the
    manifest or an operator set — is recorded, with the value written, in the
    `kube-resource-updater.io/hpa-source` annotation, so the sync can tell an
    operator's edit from the webhook's own value. An incoming value equal to
    what was written last time is the webhook's own patch (a re-admission) and
    keeps the recorded source.
    """
    raw = _raw_ops(obj, override)
    if not raw:
        return []
    ops = [PatchOp(op=o[0], path=o[1], value=o[2]) for o in raw]
    existing = (obj.get("metadata") or {}).get("annotations") or {}
    sources = parse_source_targets(existing)
    for o in raw:
        prev = sources.get(o[3])
        # An incoming value equal to what we wrote last time is our own patch
        # (a touch / re-admission): the source stays. Anything else is the
        # manifest's or an operator's value and becomes the new source.
        if prev is not None and o[4] == prev["set"]:
            src = prev["src"]
        elif isinstance(o[4], int) and not isinstance(o[4], bool):
            src = o[4]
        else:
            continue
        sources[o[3]] = {"src": src, "set": int(o[2])}
    source_value = json.dumps(sources, separators=(",", ":"), sort_keys=True)
    if existing:
        ops.append(PatchOp(op="add", path="/metadata/annotations/" + _rfc6901_escape(APPLIED_FROM_ANNOTATION),
                           value=source_cr))
        ops.append(PatchOp(op="add", path="/metadata/annotations/" + _rfc6901_escape(HPA_SOURCE_ANNOTATION),
                           value=source_value))
    else:
        # `add` under /metadata/annotations needs the parent map to exist.
        ops.append(PatchOp(op="add", path="/metadata/annotations",
                           value={APPLIED_FROM_ANNOTATION: source_cr, HPA_SOURCE_ANNOTATION: source_value}))
    return ops
