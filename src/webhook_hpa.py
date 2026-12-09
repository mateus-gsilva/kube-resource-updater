"""
JSONPatch generation for HPA / KEDA ScaledObject admission.

A ResourceOverride's optional `spec.hpa` names an autoscaler and carries the
target utilization the tool decided for each cpu / memory metric (see
`src/hpa.py`). When that autoscaler is admitted, this module rewrites just
those targets — the same way `src/webhook_patch.py` rewrites a pod's
resources from the CR.

Only `Utilization` metrics are touched: an `AverageValue` target is absolute
and does not move with the request. Container-scoped entries (a
`ContainerResource` metric, a KEDA trigger with `containerName`) match by
container name; pod-level entries only match pod-level metrics.

The patch is minimal and idempotent: a metric already at the target yields no
operation, and no operation at all means no annotation either.
"""
from __future__ import annotations

from src.webhook_cache import HpaMetricOverride, HpaOverride
from src.webhook_patch import PatchOp, _rfc6901_escape

APPLIED_FROM_ANNOTATION = "kube-resource-updater.applied-from"

_HPA_KIND = "HorizontalPodAutoscaler"
_SCALED_OBJECT_KIND = "ScaledObject"


def _wanted(override: HpaOverride, resource: str, container: str | None) -> HpaMetricOverride | None:
    for m in override.metrics:
        if m.resource == resource and m.container == container:
            return m
    return None


def _hpa_ops(obj: dict, override: HpaOverride) -> list[PatchOp]:
    ops: list[PatchOp] = []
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
        ops.append(PatchOp(
            op="replace" if "averageUtilization" in target else "add",
            path=f"/spec/metrics/{idx}/{field}/target/averageUtilization",
            value=want.average_utilization))
    return ops


def _scaled_object_ops(obj: dict, override: HpaOverride) -> list[PatchOp]:
    ops: list[PatchOp] = []
    for idx, trig in enumerate((obj.get("spec") or {}).get("triggers") or []):
        trig = trig or {}
        resource = str(trig.get("type") or "").lower()
        if resource not in ("cpu", "memory"):
            continue
        md = trig.get("metadata")
        mdict = md if isinstance(md, dict) else {}
        # `metricType` is current; `metadata.type` is the deprecated spelling.
        if str(trig.get("metricType") or mdict.get("type") or "Utilization").lower() != "utilization":
            continue
        want = _wanted(override, resource, mdict.get("containerName") or None)
        if want is None or str(mdict.get("value")) == str(want.average_utilization):
            continue
        value = str(want.average_utilization)
        if md is None:
            ops.append(PatchOp(op="add", path=f"/spec/triggers/{idx}/metadata", value={"value": value}))
        else:
            ops.append(PatchOp(op="replace" if "value" in mdict else "add",
                               path=f"/spec/triggers/{idx}/metadata/value", value=value))
    return ops


def build_hpa_patches(obj: dict, override: HpaOverride, source_cr: str) -> list[PatchOp]:
    """JSONPatch operations bringing an HPA / ScaledObject in line with the CR.

    `source_cr` is `"namespace/name"` of the ResourceOverride, recorded in the
    `kube-resource-updater.applied-from` annotation when anything changed.
    Empty when the object is not of the kind the CR refers to or already
    carries every target.
    """
    kind = obj.get("kind")
    if kind != override.kind:
        return []
    if kind == _HPA_KIND:
        ops = _hpa_ops(obj, override)
    elif kind == _SCALED_OBJECT_KIND:
        ops = _scaled_object_ops(obj, override)
    else:
        return []
    if not ops:
        return []
    # `add` under /metadata/annotations needs the parent map to exist.
    if (obj.get("metadata") or {}).get("annotations"):
        ops.append(PatchOp(op="add",
                           path="/metadata/annotations/" + _rfc6901_escape(APPLIED_FROM_ANNOTATION),
                           value=source_cr))
    else:
        ops.append(PatchOp(op="add", path="/metadata/annotations",
                           value={APPLIED_FROM_ANNOTATION: source_cr}))
    return ops
