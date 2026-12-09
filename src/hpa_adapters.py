"""
Optional scaler adapters for HPA-aware rightsizing.

The core of the feature is the autoscaling/v2 HorizontalPodAutoscaler. Some
scalers do not ask for an HPA directly: they have their own object and
generate the HPA from it. The generated HPA is rewritten by its owner, so a
target patched onto it would not stick — the target has to be adjusted on the
owner's object. An adapter teaches the tool three things about such a scaler:

  * how to list its objects (`group` / `version` / `plural`) and turn one into
    an `Autoscaler` (`parse`), borrowing replica counts from the generated HPA;
  * how to recognise the HPAs it generates (`owns_hpa`), so they are not
    mistaken for independent autoscalers;
  * how to rewrite a target on its object at admission (`patch_ops`).

Adapters are opt-in by id (`config.hpaAdapters`), nothing is assumed about the
cluster, and one whose CRD is absent is skipped without error. Add another
scaler by defining a `ScalerAdapter` and listing it in `ADAPTERS`.

`patch_ops` returns plain `(op, path, value, metric_key, current_percent)`
tuples so this module stays free of the webhook's types; `src/webhook_hpa.py`
wraps them and records the pre-patch value of each metric.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from src.hpa import (
    AVERAGE_VALUE, UTILIZATION, Autoscaler, HpaMetric, HPA_KIND, _int_or_none, _RESOURCES,
    metric_key,
)


@dataclass(frozen=True)
class ScalerAdapter:
    id: str
    kind: str            # the kind of the scaler's own object
    api_version: str
    group: str
    version: str
    plural: str
    parse: Callable[[dict, "dict | None"], "Autoscaler | None"]
    owns_hpa: Callable[[dict], "str | None"]       # HPA -> name of the owning object, or None
    # (object, HpaOverride) -> [(op, path, value, metric_key, current_percent | None)]
    patch_ops: Callable[[dict, object], list]


# --------------------------------------------------------------------------- #
# keda.sh ScaledObject                                                         #
# --------------------------------------------------------------------------- #

_SCALED_OBJECT = "ScaledObject"


def _keda_trigger(trig: dict) -> tuple[str, str, str | None, str | None] | None:
    """`(resource, kind, value, container)` of a cpu/memory trigger, else None."""
    resource = str((trig or {}).get("type") or "").lower()
    if resource not in _RESOURCES:
        return None
    md = trig.get("metadata") if isinstance(trig.get("metadata"), dict) else {}
    # `metricType` is current; `metadata.type` is the deprecated spelling.
    mtype = str(trig.get("metricType") or md.get("type") or UTILIZATION).lower()
    kind = UTILIZATION if mtype == UTILIZATION.lower() else AVERAGE_VALUE
    return resource, kind, md.get("value"), md.get("containerName") or None


def _keda_parse(obj: dict, generated_hpa: dict | None = None) -> Autoscaler | None:
    """A ScaledObject as an `Autoscaler`. `generated_hpa` is the HPA KEDA
    created for it: it supplies the live replica count and the effective
    maxReplicas, which the ScaledObject itself lacks."""
    meta, spec = obj.get("metadata") or {}, obj.get("spec") or {}
    ref = spec.get("scaleTargetRef") or {}
    if not meta.get("name") or not ref.get("name"):
        return None
    metrics: list[HpaMetric] = []
    other = False
    for trig in spec.get("triggers") or []:
        parsed = _keda_trigger(trig or {})
        if parsed is None:
            other = True
            continue
        resource, kind, value, container = parsed
        metrics.append(HpaMetric(resource, kind, _int_or_none(value) if kind == UTILIZATION else None,
                                 container))
    gen_spec = (generated_hpa or {}).get("spec") or {}
    gen_status = (generated_hpa or {}).get("status") or {}
    return Autoscaler(
        kind=_SCALED_OBJECT, name=meta["name"], namespace=meta.get("namespace", ""),
        target_kind=ref.get("kind") or "Deployment", target_name=ref["name"],
        metrics=metrics, has_other_metrics=other,
        min_replicas=_int_or_none(spec.get("minReplicaCount", 0)),
        max_replicas=_int_or_none(gen_spec.get("maxReplicas", spec.get("maxReplicaCount"))),
        current_replicas=_int_or_none(gen_status.get("currentReplicas")),
        api_version="keda.sh/v1alpha1",
    )


def _keda_owns_hpa(hpa: dict) -> str | None:
    for owner in (hpa.get("metadata") or {}).get("ownerReferences") or []:
        if owner.get("kind") == _SCALED_OBJECT:
            return owner.get("name")
    return None


def _keda_patch_ops(obj: dict, override) -> list[tuple]:
    ops: list[tuple] = []
    for idx, trig in enumerate((obj.get("spec") or {}).get("triggers") or []):
        parsed = _keda_trigger(trig or {})
        if parsed is None or parsed[1] != UTILIZATION:
            continue
        resource, _kind, current, container = parsed
        want = next((m for m in override.metrics
                     if m.resource == resource and m.container == container), None)
        if want is None or str(current) == str(want.average_utilization):
            continue
        value = str(want.average_utilization)
        md = (trig or {}).get("metadata")
        key = metric_key(resource, container)
        now = _int_or_none(current)
        if md is None:
            ops.append(("add", f"/spec/triggers/{idx}/metadata", {"value": value}, key, now))
        else:
            ops.append(("replace" if "value" in md else "add",
                        f"/spec/triggers/{idx}/metadata/value", value, key, now))
    return ops


KEDA = ScalerAdapter(
    id="keda", kind=_SCALED_OBJECT, api_version="keda.sh/v1alpha1", group="keda.sh",
    version="v1alpha1", plural="scaledobjects", parse=_keda_parse, owns_hpa=_keda_owns_hpa,
    patch_ops=_keda_patch_ops,
)

ADAPTERS: dict[str, ScalerAdapter] = {a.id: a for a in (KEDA,)}


# --------------------------------------------------------------------------- #
# Registry                                                                     #
# --------------------------------------------------------------------------- #

def known_ids() -> tuple[str, ...]:
    return tuple(sorted(ADAPTERS))


def adapters_for(ids) -> list[ScalerAdapter]:
    """The adapters named by `ids` (unknown ids are ignored; config validation
    rejects them at startup)."""
    return [ADAPTERS[i] for i in dict.fromkeys(ids or []) if i in ADAPTERS]


def ref_kinds() -> tuple[str, ...]:
    """Every kind a ResourceOverride's `spec.hpa.ref` may name."""
    return (HPA_KIND, *(a.kind for a in ADAPTERS.values()))


def adapter_for_kind(kind: str) -> ScalerAdapter | None:
    return next((a for a in ADAPTERS.values() if a.kind == kind), None)
