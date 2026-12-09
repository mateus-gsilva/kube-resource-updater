"""
HPA-aware rightsizing.

An HorizontalPodAutoscaler (or a KEDA ScaledObject, whose generated HPA is
equivalent) with a `Utilization` target scales on a percentage of the pod's
**request**: the scale point is `request x target%`. Lowering a request
without touching the target moves that point down and the workload scales out
earlier — the rightsizing then costs replicas instead of saving resources.

This module holds everything the sync needs to stay correct around an
autoscaler, with no write path of its own:

  * **Discovery** (`discover_autoscalers`): reads autoscaling/v2 HPAs and
    keda.sh ScaledObjects from the API, one `Autoscaler` per object that
    targets a workload. A missing KEDA CRD (404) is not an error.
  * **Planning** (`plan_autoscaler` / `finalize_plan`): pure arithmetic. Given
    the workload's current and recommended requests it decides, per resource
    the autoscaler scales on, the new target and — in the `preserve` modes —
    a clamped request. Utilization is computed on the SUM of the pod's
    container requests (or on one container for container-scoped metrics),
    so the math runs on that sum and the result is spread back over the
    containers proportionally.
  * **Config helpers**: the mode names and their startup validation.

The result is carried on the ResourceOverride CR as `spec.hpa`; the admission
webhook (opt-in, `webhook.hpa.enabled`) applies it to the HPA / ScaledObject
when that object is admitted. Nothing here ever patches an autoscaler.

Units: CPU in millicores, memory in bytes, targets in percent (integers).
"""
from __future__ import annotations

from dataclasses import dataclass, field

from src import log as _log_module

_log = _log_module.get(__name__)


# --------------------------------------------------------------------------- #
# Modes + config helpers                                                       #
# --------------------------------------------------------------------------- #

ADJUST = "adjust"
PRESERVE = "preserve"
PRESERVE_UNLESS = "preserveUnlessUnderProvisioned"
IGNORE = "ignore"
HPA_MODES = (ADJUST, PRESERVE, PRESERVE_UNLESS, IGNORE)

_MODE_BY_LOWER = {m.lower(): m for m in HPA_MODES}


def normalize_mode(raw: str) -> str | None:
    """Canonical spelling of an `hpaMode` value (case-insensitive), or None."""
    return _MODE_BY_LOWER.get(str(raw).strip().lower())


def config_errors(rc) -> list[str]:
    """Startup validation messages for the HPA fields of a ResourceConfig."""
    errors: list[str] = []
    if rc.hpa_mode not in HPA_MODES:
        errors.append(
            f"config.hpaMode = {rc.hpa_mode!r} is not a valid mode. Allowed values: "
            f"{', '.join(repr(m) for m in HPA_MODES)}."
        )
    if rc.hpa_mode == IGNORE:
        return errors  # bounds are unused; do not fail startup on them
    if not 1 <= rc.hpa_target_min <= 100:
        errors.append(f"config.hpaTargetMin = {rc.hpa_target_min} is out of range [1, 100]")
    if not 1 <= rc.hpa_target_max <= 100:
        errors.append(f"config.hpaTargetMax = {rc.hpa_target_max} is out of range [1, 100]")
    if rc.hpa_target_min > rc.hpa_target_max:
        errors.append(
            f"config.hpaTargetMin ({rc.hpa_target_min}) > config.hpaTargetMax "
            f"({rc.hpa_target_max}) — no target would ever be in bounds"
        )
    if rc.hpa_scale_point_headroom < 0:
        errors.append(
            f"config.hpaScalePointHeadroom = {rc.hpa_scale_point_headroom} is negative — "
            f"use 0 for no headroom"
        )
    return errors


# --------------------------------------------------------------------------- #
# Discovery                                                                    #
# --------------------------------------------------------------------------- #

HPA_KIND = "HorizontalPodAutoscaler"
HPA_API_VERSION = "autoscaling/v2"
SCALED_OBJECT_KIND = "ScaledObject"
SCALED_OBJECT_API_VERSION = "keda.sh/v1alpha1"

UTILIZATION = "Utilization"
AVERAGE_VALUE = "AverageValue"
_RESOURCES = ("cpu", "memory")


@dataclass(frozen=True)
class HpaMetric:
    """One cpu/memory metric an autoscaler scales on."""
    resource: str                 # "cpu" | "memory"
    kind: str                     # UTILIZATION | AVERAGE_VALUE (absolute; Value is treated alike)
    target: int | None = None     # percent, Utilization only
    container: str | None = None  # set for container-scoped metrics


@dataclass
class Autoscaler:
    """An HPA or ScaledObject and what it needs to be sized around."""
    kind: str                     # HPA_KIND | SCALED_OBJECT_KIND
    name: str
    namespace: str
    target_kind: str              # scaleTargetRef.kind (Deployment, StatefulSet, ...)
    target_name: str
    metrics: list[HpaMetric] = field(default_factory=list)
    # True when the object also scales on external / pods / object metrics.
    has_other_metrics: bool = False
    min_replicas: int | None = None
    max_replicas: int | None = None
    current_replicas: int | None = None

    @property
    def api_version(self) -> str:
        return HPA_API_VERSION if self.kind == HPA_KIND else SCALED_OBJECT_API_VERSION

    @property
    def saturated(self) -> bool:
        """Running at maxReplicas: it cannot scale out any further."""
        return (self.max_replicas is not None and self.current_replicas is not None
                and self.current_replicas >= self.max_replicas)

    @property
    def ref(self) -> dict:
        return {"apiVersion": self.api_version, "kind": self.kind, "name": self.name}

    def utilization_metrics(self) -> list[HpaMetric]:
        return [m for m in self.metrics if m.kind == UTILIZATION and m.target is not None]


def _int_or_none(v) -> int | None:
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _hpa_metric(entry: dict) -> tuple[HpaMetric | None, bool]:
    """`(metric, is_other)` for one `spec.metrics[]` entry of an HPA."""
    mtype = entry.get("type")
    if mtype == "Resource":
        body, container = entry.get("resource") or {}, None
    elif mtype == "ContainerResource":
        body = entry.get("containerResource") or {}
        container = body.get("container") or None
    else:
        return None, True  # Pods / Object / External
    resource = body.get("name")
    if resource not in _RESOURCES:
        return None, True
    target = body.get("target") or {}
    if target.get("type") == UTILIZATION:
        return HpaMetric(resource, UTILIZATION, _int_or_none(target.get("averageUtilization")),
                         container), False
    return HpaMetric(resource, AVERAGE_VALUE, None, container), False


def parse_hpa(obj: dict) -> Autoscaler | None:
    """Parse an autoscaling/v2 HPA dict; None when it has no usable target."""
    meta, spec = obj.get("metadata") or {}, obj.get("spec") or {}
    ref = spec.get("scaleTargetRef") or {}
    if not meta.get("name") or not ref.get("kind") or not ref.get("name"):
        return None
    metrics: list[HpaMetric] = []
    other = False
    for entry in spec.get("metrics") or []:
        m, is_other = _hpa_metric(entry or {})
        other = other or is_other
        if m is not None:
            metrics.append(m)
    status = obj.get("status") or {}
    return Autoscaler(
        kind=HPA_KIND, name=meta["name"], namespace=meta.get("namespace", ""),
        target_kind=ref["kind"], target_name=ref["name"], metrics=metrics,
        has_other_metrics=other,
        min_replicas=_int_or_none(spec.get("minReplicas", 1)),
        max_replicas=_int_or_none(spec.get("maxReplicas")),
        current_replicas=_int_or_none(status.get("currentReplicas")),
    )


def parse_scaled_object(obj: dict, generated_hpa: dict | None = None) -> Autoscaler | None:
    """Parse a keda.sh ScaledObject dict. `generated_hpa` is the HPA KEDA
    created for it (owned by the ScaledObject); it supplies the live replica
    count and the effective maxReplicas, which the ScaledObject itself lacks."""
    meta, spec = obj.get("metadata") or {}, obj.get("spec") or {}
    ref = spec.get("scaleTargetRef") or {}
    if not meta.get("name") or not ref.get("name"):
        return None
    metrics: list[HpaMetric] = []
    other = False
    for trig in spec.get("triggers") or []:
        trig = trig or {}
        ttype = str(trig.get("type") or "").lower()
        if ttype not in _RESOURCES:
            other = True
            continue
        md = trig.get("metadata") or {}
        # `metricType` is current; `metadata.type` is the deprecated spelling.
        mtype = str(trig.get("metricType") or md.get("type") or UTILIZATION).lower()
        container = md.get("containerName") or None
        if mtype == UTILIZATION.lower():
            metrics.append(HpaMetric(ttype, UTILIZATION, _int_or_none(md.get("value")), container))
        else:
            metrics.append(HpaMetric(ttype, AVERAGE_VALUE, None, container))
    gen_spec = (generated_hpa or {}).get("spec") or {}
    gen_status = (generated_hpa or {}).get("status") or {}
    return Autoscaler(
        kind=SCALED_OBJECT_KIND, name=meta["name"], namespace=meta.get("namespace", ""),
        target_kind=ref.get("kind") or "Deployment", target_name=ref["name"],
        metrics=metrics, has_other_metrics=other,
        min_replicas=_int_or_none(spec.get("minReplicaCount", 0)),
        max_replicas=_int_or_none(gen_spec.get("maxReplicas", spec.get("maxReplicaCount"))),
        current_replicas=_int_or_none(gen_status.get("currentReplicas")),
    )


def _owned_by_scaled_object(hpa: dict) -> str | None:
    for owner in (hpa.get("metadata") or {}).get("ownerReferences") or []:
        if owner.get("kind") == SCALED_OBJECT_KIND:
            return owner.get("name")
    return None


def _status_of(exc: Exception) -> int | None:
    return getattr(exc, "status", None)


def discover_autoscalers(
    custom_objects_api,
    namespaces: list[str],
    failed_namespaces: "set[str] | None" = None,
) -> dict[tuple[str, str, str], list[Autoscaler]]:
    """Autoscalers targeting workloads, keyed by `(namespace, kind, name)`.

    HPAs that KEDA generated are not listed on their own: the ScaledObject
    stands for them (and borrows their replica counts). A missing KEDA CRD
    (404) just means there are no ScaledObjects. Any other list failure marks
    the namespace in `failed_namespaces` — its autoscalers are then unknown,
    which is not the same as absent.
    """
    out: dict[tuple[str, str, str], list[Autoscaler]] = {}
    keda_present = True
    for ns in sorted(set(namespaces)):
        try:
            hpas = custom_objects_api.list_namespaced_custom_object(
                group="autoscaling", version="v2", namespace=ns,
                plural="horizontalpodautoscalers").get("items") or []
        except Exception as exc:
            _log.warning("[hpa] failed to list HorizontalPodAutoscalers in %s: %s — autoscalers "
                         "there are unknown this sync", ns, exc)
            if failed_namespaces is not None:
                failed_namespaces.add(ns)
            continue
        generated: dict[str, dict] = {}
        found: list[Autoscaler] = []
        for h in hpas:
            owner = _owned_by_scaled_object(h)
            if owner:
                generated[owner] = h
                continue
            a = parse_hpa(h)
            if a is not None:
                found.append(a)
        if keda_present:
            try:
                scaled = custom_objects_api.list_namespaced_custom_object(
                    group="keda.sh", version="v1alpha1", namespace=ns,
                    plural="scaledobjects").get("items") or []
            except Exception as exc:
                if _status_of(exc) == 404:
                    keda_present = False
                    _log.info("[hpa] KEDA ScaledObject CRD not installed — only HPAs are considered")
                    scaled = []
                else:
                    _log.warning("[hpa] failed to list ScaledObjects in %s: %s — autoscalers "
                                 "there are unknown this sync", ns, exc)
                    if failed_namespaces is not None:
                        failed_namespaces.add(ns)
                    scaled = []
            for so in scaled:
                a = parse_scaled_object(so, generated.get((so.get("metadata") or {}).get("name")))
                if a is not None:
                    found.append(a)
        for a in found:
            a.namespace = a.namespace or ns
            out.setdefault((ns, a.target_kind, a.target_name), []).append(a)
    return out


def discover_for_workloads(custom_objects_api, pairs, failed_namespaces: "set[str] | None" = None):
    """Discovery limited to the namespaces that hold a workload whose
    effective config is not `hpaMode: ignore`. With every workload on
    `ignore` the API is not touched at all. `pairs` is the sync's
    `[(WorkloadRecommendation, Config)]`."""
    namespaces = sorted({rec.namespace for rec, cfg in pairs if cfg.resource.hpa_mode != IGNORE})
    if not namespaces:
        return {}
    return discover_autoscalers(custom_objects_api, namespaces, failed_namespaces)


# --------------------------------------------------------------------------- #
# Planning                                                                     #
# --------------------------------------------------------------------------- #

_MIB = 1 << 20


@dataclass
class ContainerState:
    """One container of the workload, in canonical units.

    `baseline`: what pods run with today (live CR value, else the pod
    template's). `new`: the recommendation after the normal pipeline; a
    resource the container is not managed for (skipped, held with nothing to
    keep, no data) is None. `usage`: observed usage (the request-window
    percentile, margin NOT applied), None when unknown.
    """
    name: str
    baseline: dict = field(default_factory=dict)
    new: dict = field(default_factory=dict)
    usage: dict = field(default_factory=dict)


@dataclass
class MetricPlan:
    """The decision for one Utilization metric — also the audit record."""
    resource: str
    container: str | None
    autoscaler_kind: str
    autoscaler_name: str
    old_target: int            # baseline target (the CR's if it carries one, else the autoscaler's)
    new_target: int
    live_target: int           # what the autoscaler object currently holds
    old_request: int           # pod-level (or container-level) sum, canonical units
    new_request: int
    branch: str                # unchanged | adjusted | bounded | saturated-increase | skipped | unusable
    request_action: str = ""   # "" | clamped | raised-for-headroom | held
    detail: str = ""
    emit: bool = True          # carried onto the CR's spec.hpa
    # internals kept for `finalize_plan`
    scope: tuple[str, ...] = ()
    usage: int | None = None
    saturated: bool = False
    from_cr: bool = False

    @property
    def old_scale_point(self) -> float:
        return self.old_request * self.old_target / 100

    @property
    def new_scale_point(self) -> float:
        return self.new_request * self.new_target / 100

    @property
    def needs_autoscaler_change(self) -> bool:
        """The autoscaler object itself must change to reach `new_target`."""
        return self.emit and self.new_target != self.live_target


@dataclass
class HpaPlan:
    autoscaler: Autoscaler
    # container -> resource -> new request (None = drop the request). Only
    # entries the plan changed or held; absent = leave the pipeline's value.
    requests: dict = field(default_factory=dict)
    metrics: list[MetricPlan] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def section(self) -> dict | None:
        """The CR's `spec.hpa` block, or None when there is nothing to carry."""
        entries = []
        for m in self.metrics:
            if not m.emit:
                continue
            e = {"resource": m.resource, "averageUtilization": m.new_target}
            if m.container:
                e["container"] = m.container
            entries.append(e)
        if not entries:
            return None
        return {"ref": self.autoscaler.ref, "metrics": entries}


def _rhu(num: int, den: int) -> int:
    """Round-half-up of num/den for positive ints (HPA targets are integers)."""
    return (2 * num + den) // (2 * den)


def needed_target(p0: int, t0: int, p1: int) -> int:
    """The target that keeps the scale point: round(p0 x t0 / p1)."""
    return _rhu(p0 * t0, p1)


def target_for(p0: int, t0: int, p1: int, *, mode: str, tmin: int, tmax: int,
               saturated: bool) -> tuple[int, str]:
    """`(target, branch)` for a final pod-level request `p1`.

    Bounds are widened to include the current target `t0`: a target the
    operator already runs outside [tmin, tmax] is never pulled in just
    because the tool recalculated it.
    """
    lo, hi = min(tmin, t0), max(tmax, t0)
    if mode == PRESERVE_UNLESS and saturated and p1 > p0:
        return t0, "saturated-increase"
    needed = needed_target(p0, t0, p1)
    if lo <= needed <= hi:
        return needed, ("unchanged" if needed == t0 else "adjusted")
    return (hi if needed > hi else lo), "bounded"


def _decide_request(mode, p0, t0, p1, usage, saturated, tmin, tmax, headroom,
                    oom_memory_up) -> tuple[int, str]:
    """The pod-level request to use, and what (if anything) moved it."""
    lo, hi = min(tmin, t0), max(tmax, t0)
    if mode in (PRESERVE, PRESERVE_UNLESS):
        if mode == PRESERVE_UNLESS and saturated and p1 > p0:
            return p1, ""
        s2 = 2 * p0 * t0
        p_min = s2 // (2 * hi + 1) + 1          # smallest p with round(s/p) <= hi
        p_max = s2 // (2 * lo - 1)              # largest  p with round(s/p) >= lo
        if p1 < p_min:
            return p_min, "clamped"
        if p1 > p_max and not oom_memory_up:
            return p_max, "clamped"
        return p1, ""
    if mode == ADJUST:
        needed = needed_target(p0, t0, p1)
        if needed > hi or needed < lo:
            bound = hi if needed > hi else lo
            # Idle-HPA rule: the target sits at the nearest bound, and the
            # scale point may drop only while it stays above observed usage.
            if usage is not None and bound * p1 < t0 * p0:
                min_req = -(-int(usage * (1 + headroom) * 100) // bound)
                if p1 < min_req:
                    return max(p1, min(min_req, p0)), "raised-for-headroom"
    return p1, ""


def _quantize(resource: str, value: float, *, up: bool) -> int:
    if resource == "cpu":
        n = int(value) + (1 if up and value > int(value) else 0)
        return max(n, 1)
    mib = int(value / _MIB) + (1 if up and value % _MIB else 0)
    return max(mib, 1) * _MIB


def _spread(cur: dict, managed: list[str], resource: str, fixed: int, p1: int) -> bool:
    """Spread the pod-level request `p1` over the managed containers in
    proportion to their current requests. False when the fixed part alone
    already exceeds it."""
    target_sum = p1 - fixed
    have = sum(cur[c][resource] for c in managed)
    if target_sum <= 0 or have <= 0:
        return False
    up = target_sum > have
    for c in managed:
        cur[c][resource] = _quantize(resource, cur[c][resource] * target_sum / have, up=up)
    return True


def _scope_sums(containers: list[ContainerState], cur: dict, metric: HpaMetric):
    """`(managed names, fixed baseline sum, baseline sum, usage sum | None)`
    for the containers the metric is computed over, or `(None, reason)`."""
    r = metric.resource
    scope = [c for c in containers if metric.container in (None, c.name)]
    if not scope:
        return None, f"container {metric.container!r} not found"
    managed: list[str] = []
    fixed = p0 = 0
    usage: int | None = 0
    for c in scope:
        b = c.baseline.get(r)
        if not b or b <= 0:
            return None, f"container {c.name!r} has no {r} request to preserve"
        p0 += b
        if cur[c.name].get(r) is not None:
            managed.append(c.name)
        else:
            fixed += b
        u = c.usage.get(r)
        usage = None if (usage is None or u is None or cur[c.name].get(r) is None) else usage + u
    return (managed, fixed, p0, usage, tuple(c.name for c in scope)), ""


def plan_autoscaler(
    a: Autoscaler,
    containers: list[ContainerState],
    rc,
    *,
    cr_hpa: dict | None = None,
    oom_memory_up: bool = False,
) -> HpaPlan:
    """Decide the new targets (and, in the `preserve` modes, clamped requests).

    `rc` carries `hpa_mode`, `hpa_target_min/max`, `hpa_skip_scaled_resources`
    and `hpa_scale_point_headroom`. `cr_hpa` is the live CR's `spec.hpa`: when
    it names this autoscaler, its targets are the baseline (they are what the
    tool last decided; the object itself may not have been re-admitted yet).
    `oom_memory_up` exempts memory increases from the `preserve` clamp — an
    OOM-driven request growth cannot wait.
    """
    plan = HpaPlan(autoscaler=a)
    cur = {c.name: dict(c.new) for c in containers}
    cr_targets: dict[tuple[str, str | None], int] = {}
    if cr_hpa and (cr_hpa.get("ref") or {}).get("kind") == a.kind \
            and (cr_hpa.get("ref") or {}).get("name") == a.name:
        for e in cr_hpa.get("metrics") or []:
            t = _int_or_none(e.get("averageUtilization"))
            if t:
                cr_targets[(e.get("resource"), e.get("container") or None)] = t

    for m in a.metrics:
        key = (m.resource, m.container)
        r = m.resource

        if rc.hpa_skip_scaled_resources:
            # Hold the scaled resource at what pods run with today (no
            # baseline = the pod has no such request: leave it that way).
            scope_c = [c for c in containers if m.container in (None, c.name)]
            for c in scope_c:
                if cur[c.name].get(r) is None:
                    continue
                base = c.baseline.get(r) or None
                cur[c.name][r] = base
                plan.requests.setdefault(c.name, {})[r] = base
            if m.kind == UTILIZATION and m.target is not None:
                t0 = cr_targets.get(key, m.target)
                held = sum(c.baseline.get(r) or 0 for c in scope_c)
                plan.metrics.append(MetricPlan(
                    r, m.container, a.kind, a.name, t0, t0, m.target, held, held, "skipped",
                    "held", "hpaSkipScaledResources: request not rightsized",
                    emit=key in cr_targets, from_cr=key in cr_targets))
            continue

        scoped, why = _scope_sums(containers, cur, m)
        if scoped is None:
            if m.kind == UTILIZATION and m.target is not None:
                plan.notes.append(f"{m.resource} {UTILIZATION} target not adjusted: {why}")
                # Keep what the CR already carries so the autoscaler is not
                # silently reverted to its source value.
                if key in cr_targets:
                    plan.metrics.append(MetricPlan(
                        m.resource, m.container, a.kind, a.name, cr_targets[key],
                        cr_targets[key], m.target, 0, 0, "unusable", detail=why,
                        from_cr=True))
            continue
        managed, fixed, p0, usage, scope = scoped

        if m.kind != UTILIZATION or m.target is None:
            continue

        t0 = cr_targets.get(key, m.target)
        p1 = fixed + sum(cur[c][r] for c in managed)
        exempt = oom_memory_up and r == "memory"
        new_p1, action = _decide_request(
            rc.hpa_mode, p0, t0, p1, usage, a.saturated, rc.hpa_target_min,
            rc.hpa_target_max, rc.hpa_scale_point_headroom, exempt)
        if new_p1 != p1 and managed and _spread(cur, managed, r, fixed, new_p1):
            for c in managed:
                plan.requests.setdefault(c, {})[r] = cur[c][r]
            p1 = fixed + sum(cur[c][r] for c in managed)
        elif new_p1 != p1:
            action = ""  # nothing could be moved (no managed container)
        target, branch = target_for(
            p0, t0, p1, mode=rc.hpa_mode, tmin=rc.hpa_target_min, tmax=rc.hpa_target_max,
            saturated=a.saturated)
        plan.metrics.append(MetricPlan(
            r, m.container, a.kind, a.name, t0, target, m.target, p0, p1, branch, action,
            scope=scope, usage=usage, saturated=a.saturated, from_cr=key in cr_targets))
        _describe(plan.metrics[-1], rc)
    return plan


def finalize_plan(plan: HpaPlan, containers: list[ContainerState], final: dict, rc) -> None:
    """Recompute targets from the requests that actually end up in the CR.

    The pipeline's hard invariants (min / max request bounds, limits >=
    requests) run after the plan and may move a request off what the plan
    asked for. The target is always derived from the final request, so it
    stays consistent with the CR; `final` is `{container: {resource: int}}`.
    """
    by_name = {c.name: c for c in containers}
    for mp in plan.metrics:
        if mp.branch in ("skipped", "unusable") or not mp.scope:
            continue
        total = 0
        for name in mp.scope:
            v = final.get(name, {}).get(mp.resource)
            total += v if v is not None else by_name[name].baseline.get(mp.resource, 0)
        if total <= 0:
            continue
        if total != mp.new_request:
            mp.request_action = "moved-by-bounds"
        mp.new_request = total
        mp.new_target, mp.branch = target_for(
            mp.old_request, mp.old_target, total, mode=rc.hpa_mode, tmin=rc.hpa_target_min,
            tmax=rc.hpa_target_max, saturated=mp.saturated)
        _describe(mp, rc)


def _fmt_qty(resource: str, value: float) -> str:
    if resource == "cpu":
        return f"{value:g}m"
    mib = value / _MIB
    return f"{mib / 1024:g}Gi" if mib >= 1024 and mib % 1024 == 0 else f"{mib:g}Mi"


def _describe(mp: MetricPlan, rc) -> None:
    """Human text: the scale-point math and which branch fired."""
    base = (f"request {_fmt_qty(mp.resource, mp.old_request)} -> "
            f"{_fmt_qty(mp.resource, mp.new_request)}, scale point "
            f"{_fmt_qty(mp.resource, round(mp.old_scale_point, 1))} -> "
            f"{_fmt_qty(mp.resource, round(mp.new_scale_point, 1))}")
    if mp.branch == "unchanged":
        why = "target unchanged"
    elif mp.branch == "adjusted":
        why = (f"target {mp.old_target}% -> {mp.new_target}% keeps the scale point "
               f"(round({_fmt_qty(mp.resource, mp.old_request)} x {mp.old_target}% / "
               f"{_fmt_qty(mp.resource, mp.new_request)}))")
    elif mp.branch == "saturated-increase":
        why = (f"HPA is saturated at maxReplicas: target kept at {mp.old_target}%, "
               f"the larger request raises the scale point")
    elif mp.branch == "bounded":
        needed = needed_target(mp.old_request, mp.old_target, mp.new_request)
        why = (f"needed target {needed}% is outside [{rc.hpa_target_min}, {rc.hpa_target_max}]: "
               f"target set to the nearest bound {mp.new_target}%, scale point moves")
        if mp.usage is not None:
            why += (f"; usage {_fmt_qty(mp.resource, mp.usage)} + "
                    f"{round(rc.hpa_scale_point_headroom * 100)}% headroom checked")
        else:
            why += "; usage unknown, headroom not checked"
    else:
        why = mp.branch
    if mp.request_action == "moved-by-bounds":
        why += "; a request bound or floor moved the request off the planned value"
    elif mp.request_action == "clamped":
        why += "; request clamped to keep the scale point in bounds (preserve)"
    elif mp.request_action == "raised-for-headroom":
        why += (f"; request raised so the scale point stays "
                f"{round(rc.hpa_scale_point_headroom * 100)}% above observed usage")
    mp.detail = f"{base}; {why}"
