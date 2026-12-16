"""
HPA-aware rightsizing.

A HorizontalPodAutoscaler (autoscaling/v2) with a `Utilization` target scales on a percentage of the pod's
**request**: the scale point is `request x target%`. Lowering a request
without touching the target moves that point down and the workload scales out
earlier — the rightsizing then costs replicas instead of saving resources.

This module holds everything the sync needs to stay correct around an
autoscaler, with no write path of its own:

  * **Discovery** (`discover_autoscalers`): reads autoscaling/v2 HPAs from
    the API, one `Autoscaler` per object that targets a workload. Scalers
    that generate HPAs from their own objects plug in as optional adapters
    (`src/hpa_adapters.py`); one whose CRD is absent is skipped, not an error.
  * **Planning** (`plan_autoscaler` / `finalize_plan`): pure arithmetic. Given
    the workload's current and recommended requests it decides, per resource
    the autoscaler scales on, the new target and — in the `preserve` modes —
    a clamped request. Utilization is computed on the SUM of the pod's
    container requests (or on one container for container-scoped metrics),
    so the math runs on that sum and the result is spread back over the
    containers proportionally.
  * **Config helpers**: the mode names and their startup validation.

The result is carried on the ResourceOverride CR as `spec.hpa`; the admission
webhook (opt-in, `webhook.hpa.enabled`) applies it to the HPA (or the adapter's
object) when that object is admitted. Nothing here ever patches an autoscaler.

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


def config_errors(rc, adapter_ids=()) -> list[str]:
    """Startup validation messages for the HPA fields of a ResourceConfig and
    the configured adapter ids."""
    from src.hpa_adapters import known_ids
    errors: list[str] = []
    for aid in adapter_ids or []:
        if aid not in known_ids():
            errors.append(
                f"config.hpaAdapters contains {aid!r}, which is not a known scaler adapter. "
                f"Known adapters: {', '.join(known_ids()) or '(none)'}."
            )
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
    if rc.hpa_anchor_retention_hours < 0:
        errors.append(
            f"config.hpaAnchorRetentionHours = {rc.hpa_anchor_retention_hours} is negative — "
            f"use 0 for no grace window"
        )
    if not 0 <= rc.hpa_request_deadband_percent <= 100:
        errors.append(
            f"config.hpaRequestDeadbandPercent = {rc.hpa_request_deadband_percent} is out of range "
            f"[0, 100] — use 0 to always follow the step's request move"
        )
    if rc.hpa_target_deadband < 0:
        errors.append(
            f"config.hpaTargetDeadband = {rc.hpa_target_deadband} is negative — use 0 to "
            f"always follow the recomputed target"
        )
    return errors


# --------------------------------------------------------------------------- #
# Discovery                                                                    #
# --------------------------------------------------------------------------- #

# Workload-level outcome of the HPA step in the sync. A fixed vocabulary: it is a
# metric label value and a decision-record field, so nothing outside this tuple is
# ever emitted (`other` takes anything unexpected).
HPA_OUTCOMES = ("none", "ignore", "unchanged", "adjusted", "bounded", "clamped",
                "raised_for_headroom", "scale_out_floor", "saturated_increase", "skipped",
                "unusable", "held_unknown", "other")

# The request actions of the scale-out floor (see `plan_autoscaler`).
SCALE_OUT_RAISED = "raised-for-scale-out"
SCALE_OUT_HELD = "held-for-scale-out"
SCALE_OUT_UNKNOWN = "held-scale-out-unknown"
SCALE_OUT_ACTIONS = (SCALE_OUT_RAISED, SCALE_OUT_HELD, SCALE_OUT_UNKNOWN)

HPA_KIND = "HorizontalPodAutoscaler"
HPA_API_VERSION = "autoscaling/v2"

UTILIZATION = "Utilization"
AVERAGE_VALUE = "AverageValue"
_RESOURCES = ("cpu", "memory")

# On the ResourceOverride: the scale point each Utilization metric is derived
# from (see `plan_autoscaler`).
HPA_ANCHOR_ANNOTATION = "kube-resource-updater.io/hpa-anchor"
# On the autoscaler object, stamped by the webhook when it patches a target:
# the value the object carried before — the manifest's / the operator's own.
HPA_SOURCE_ANNOTATION = "kube-resource-updater.io/hpa-source"


def metric_key(resource: str, container: "str | None" = None) -> str:
    """Stable string key of a metric: `cpu`, or `cpu/app` when container-scoped."""
    return f"{resource}/{container}" if container else resource


def parse_source_targets(annotations: "dict | None") -> dict[str, dict]:
    """`{metric_key: {"src": manifest/operator target, "set": what the webhook
    wrote}}` from the webhook's source annotation (tolerant)."""
    import json
    try:
        raw = json.loads((annotations or {}).get(HPA_SOURCE_ANNOTATION) or "{}")
    except (TypeError, ValueError):
        return {}
    if not isinstance(raw, dict):
        return {}
    return {str(k): v for k, v in raw.items()
            if isinstance(v, dict) and isinstance(v.get("src"), int) and isinstance(v.get("set"), int)}


def parse_anchor(annotations: "dict | None") -> dict:
    """The CR's anchor annotation: `{"ref": "Kind/name", "seen": epoch, "m": {key:
    {"sp", "src", "set", "names", "fixed"}}}`, or `{}` when absent / malformed.
    `dropped` counts entries that were malformed."""
    import json
    try:
        raw = json.loads((annotations or {}).get(HPA_ANCHOR_ANNOTATION) or "{}")
    except (TypeError, ValueError):
        return {}
    if not isinstance(raw, dict) or not isinstance(raw.get("m"), dict):
        return {}

    def _int(v):
        return v if isinstance(v, int) and not isinstance(v, bool) else None

    m = {}
    for k, v in raw["m"].items():
        if not (isinstance(v, dict) and _int(v.get("sp")) is not None and _int(v.get("src")) is not None):
            continue
        names = v.get("names")
        m[k] = {"sp": v["sp"], "src": v["src"], "set": _int(v.get("set")),
                "names": [str(n) for n in names] if isinstance(names, list) else None,
                "fixed": _int(v.get("fixed"))}
    return {"ref": str(raw.get("ref") or ""), "m": m, "seen": _int(raw.get("seen")),
            "dropped": len(raw["m"]) - len(m)}


@dataclass(frozen=True)
class HpaMetric:
    """One cpu/memory metric an autoscaler scales on."""
    resource: str                 # "cpu" | "memory"
    kind: str                     # UTILIZATION | AVERAGE_VALUE (absolute; Value is treated alike)
    target: int | None = None     # percent, Utilization only
    container: str | None = None  # set for container-scoped metrics


@dataclass
class Autoscaler:
    """An HPA, or the object of an optional scaler adapter that generates one,
    and what it needs to be sized around."""
    kind: str                     # HPA_KIND, or the adapter's object kind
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
    api_version: str = HPA_API_VERSION
    # `(kind, name)` of the controller that generates this HPA, when one does.
    # Such an HPA cannot hold a patched target — its owner rewrites it — so
    # the target is adjusted on the owner's own object (via an adapter), or
    # not at all.
    owner: tuple[str, str] | None = None
    # What the webhook recorded when it patched a target (`metric_key` ->
    # {"src": the manifest's / operator's own value, "set": what it wrote}).
    source_targets: dict = field(default_factory=dict)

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

    @property
    def load_replicas(self) -> int:
        """The replica count the workload load is spread over for the headroom check: the
        autoscaler's minReplicas (the count it should be able to return to), else the current
        replica count, else 1."""
        for n in (self.min_replicas, self.current_replicas):
            if n is not None and n >= 1:
                return n
        return 1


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
    owner = next(((o.get("kind"), o.get("name")) for o in meta.get("ownerReferences") or []
                  if o.get("kind") and o.get("name")), None)
    return Autoscaler(
        kind=HPA_KIND, name=meta["name"], namespace=meta.get("namespace", ""),
        target_kind=ref["kind"], target_name=ref["name"], metrics=metrics,
        has_other_metrics=other,
        min_replicas=_int_or_none(spec.get("minReplicas", 1)),
        max_replicas=_int_or_none(spec.get("maxReplicas")),
        current_replicas=_int_or_none(status.get("currentReplicas")),
        owner=owner,
        source_targets=parse_source_targets(meta.get("annotations")),
    )


def _status_of(exc: Exception) -> int | None:
    return getattr(exc, "status", None)


def discover_autoscalers(
    custom_objects_api,
    namespaces: list[str],
    failed_namespaces: "set[str] | None" = None,
    adapters=(),
) -> dict[tuple[str, str, str], list[Autoscaler]]:
    """Autoscalers targeting workloads, keyed by `(namespace, kind, name)`.

    The core is autoscaling/v2 HPAs. `adapters` (see `src/hpa_adapters.py`)
    add scalers that generate HPAs from their own objects: such an HPA is not
    listed on its own — the adapter's object stands for it and borrows its
    replica counts. An adapter whose CRD is not installed (404) or that RBAC
    does not let us list (403) is skipped for the whole run; any other list
    failure marks the namespace in `failed_namespaces` — its autoscalers are
    then unknown, which is not the same as absent.
    """
    out: dict[tuple[str, str, str], list[Autoscaler]] = {}
    available = {a.id: True for a in adapters}
    denied = False
    ns_list = sorted(set(namespaces))
    for ns in ns_list:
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
        adapter_objs: dict[str, list] = {}
        for ad in adapters:
            if not available[ad.id]:
                continue
            try:
                adapter_objs[ad.id] = custom_objects_api.list_namespaced_custom_object(
                    group=ad.group, version=ad.version, namespace=ns,
                    plural=ad.plural).get("items") or []
            except Exception as exc:
                status = _status_of(exc)
                if status == 404:
                    available[ad.id] = False
                    _log.info("[hpa] adapter %r: %s CRD not installed — skipped", ad.id, ad.kind)
                elif status == 403:
                    # Not allowed is not the same as not there: the workloads
                    # this adapter's objects scale are unknown, in every namespace.
                    available[ad.id] = False
                    denied = True
                    _log.warning("[hpa] adapter %r: not allowed to list %s (RBAC) — autoscalers it "
                                 "generates are unknown this sync; the resources they scale are "
                                 "held at their current values", ad.id, ad.plural)
                else:
                    _log.warning("[hpa] adapter %r: failed to list %s in %s: %s — autoscalers "
                                 "there are unknown this sync", ad.id, ad.plural, ns, exc)
                    if failed_namespaces is not None:
                        failed_namespaces.add(ns)
        generated: dict[tuple[str, str], dict] = {}
        found: list[Autoscaler] = []
        for h in hpas:
            # Only a working adapter stands for the HPAs it generates; with
            # the adapter absent or denied they stay visible, flagged by owner.
            owned = next(((ad.id, ad.owns_hpa(h)) for ad in adapters
                          if available[ad.id] and ad.owns_hpa(h)), None)
            if owned:
                generated[owned] = h
                continue
            a = parse_hpa(h)
            if a is not None:
                found.append(a)
        for ad in adapters:
            for obj in adapter_objs.get(ad.id, []):
                name = (obj.get("metadata") or {}).get("name")
                a = ad.parse(obj, generated.get((ad.id, name)))
                if a is not None:
                    a.source_targets = parse_source_targets((obj.get("metadata") or {}).get("annotations"))
                    found.append(a)
        for a in found:
            a.namespace = a.namespace or ns
            out.setdefault((ns, a.target_kind, a.target_name), []).append(a)
    if denied and failed_namespaces is not None:
        failed_namespaces.update(ns_list)
    return out


def discover_for_workloads(custom_objects_api, pairs, failed_namespaces: "set[str] | None" = None):
    """Discovery limited to the namespaces that hold a workload whose
    effective config is not `hpaMode: ignore`. With every workload on
    `ignore` the API is not touched at all. `pairs` is the sync's
    `[(WorkloadRecommendation, Config)]`; the adapters come from its
    `hpa_adapters` (the same for every pair)."""
    from src.hpa_adapters import adapters_for
    namespaces = sorted({rec.namespace for rec, cfg in pairs if cfg.resource.hpa_mode != IGNORE})
    if not namespaces:
        return {}
    ids = pairs[0][1].hpa_adapters if pairs else []
    return discover_autoscalers(custom_objects_api, namespaces, failed_namespaces,
                                adapters_for(ids))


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
    percentile, margin NOT applied), None when unknown. `load`: the workload-level
    load of the container (the request-window percentile of its usage SUMMED across
    the workload's pods), None / absent when unknown or not read yet. `peak`: the cpu peak
    of the container as an HPA sees it (the highest average across the workload's pods over
    the scale-out floor window), None / absent when unknown or not read yet.
    """
    name: str
    baseline: dict = field(default_factory=dict)
    new: dict = field(default_factory=dict)
    usage: dict = field(default_factory=dict)
    load: dict = field(default_factory=dict)
    peak: dict = field(default_factory=dict)
    # What to hold a request at when it must not move: the live CR value, else
    # the pod template's. Absent = the baseline.
    held: dict = field(default_factory=dict)
    # False for a container the tool does not size (skipContainers, or one
    # injected at admission): its request is part of the pod sum but not ours.
    sized: bool = True
    # True when the container's usage was left unqueried on purpose because the
    # container is held this sync anyway (cooldown, health hold): an unknown
    # usage is then expected, not a gap in the data.
    usage_skipped: bool = False

    def hold_value(self, resource: str):
        v = self.held.get(resource, self.baseline.get(resource))
        return v or None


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
    # "" | clamped | raised-for-headroom | held | held-usage-unknown | moved-by-bounds |
    # raised-for-scale-out | held-for-scale-out | held-scale-out-unknown
    request_action: str = ""
    detail: str = ""
    emit: bool = True          # carried onto the CR's spec.hpa
    # internals kept for `finalize_plan`
    scope: tuple[str, ...] = ()
    usage: int | None = None   # the usage the headroom was checked against (see usage_signal)
    # Which usage that was: "load" (workload load / load_replicas), "pod" (per-pod usage),
    # "pod-fallback" (per-pod usage because the workload load could not be read).
    usage_signal: str = ""
    load_replicas: int = 0
    planned_request: int = 0   # the pipeline's pod-level request, before the headroom raise
    headroom_need: int = 0     # pod-level request the headroom needs (0 = no raise needed)
    headroom_target: int = 0   # what the plan raised toward (need, limited by the anchor)
    # Peak check (cpu, headroom rule): the highest average across the workload's pods over
    # `peak_window` (None = not read or unreadable), the pod-level request that keeps the scale
    # point at or above it, and whether that request, not the percentile headroom, is the need.
    peak: int | None = None
    peak_window: str = ""
    peak_need: int = 0
    peak_binding: bool = False
    # What bounded the raised request after the plan (set by the caller): "growOnly",
    # "shrinkOnly", "maxChangePercent", "hpaRequestDeadbandPercent".
    bound_reasons: tuple = ()
    # Scale-out floor (cpu, adjust): the most replicas the autoscaler ran in the window (None =
    # not read), its minReplicas, the window, and the request it kept the cpu at (0 = none).
    scale_out_max: int | None = None
    scale_out_min: int = 0
    scale_out_window: str = ""
    scale_out_floor: int = 0
    saturated: bool = False
    from_cr: bool = False
    # The anchor: scale point as `request x percent` (so `/100` = base units)
    # and the autoscaler's own target it was derived from. Every target is
    # derived from it, never from the previous (rounded) target.
    anchor_sp: int = 0
    src: int = 0
    reanchored: bool = False

    @property
    def old_scale_point(self) -> float:
        if self.anchor_sp:
            return self.anchor_sp / 100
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
    # `metric_key` -> {"sp", "src"} for the anchor annotation.
    anchors: dict = field(default_factory=dict)
    # `(container, resource)` moves that are headroom raises: bounded by growOnly /
    # shrinkOnly / maxChangePercent even where an OOM exemption would skip the bound.
    headroom_raises: set = field(default_factory=set)

    def anchor_annotation(self, now: "int | None" = None, prior: "dict | None" = None,
                          refresh_after: "int | None" = None) -> "str | None":
        """Value of the CR's `kube-resource-updater.io/hpa-anchor` annotation.

        `now` (epoch seconds) stamps when the autoscaler was last seen. The stamp is
        only refreshed when it matters: with the same content as the stored anchor
        (`prior`, as `parse_anchor` returns it) the stored stamp is kept until it is
        `refresh_after` seconds old. Stamping every run would make every autoscaled
        workload's CR change on every sync (a commit / MR / apply each time)."""
        import json
        if not self.anchors:
            return None
        body = {"ref": f"{self.autoscaler.kind}/{self.autoscaler.name}", "m": self.anchors}
        if now is not None:
            seen = int(now)
            if (prior and prior.get("seen") is not None and refresh_after is not None
                    and prior.get("ref") == body["ref"]
                    and {k: _anchor_entry(v) for k, v in (prior.get("m") or {}).items()} == self.anchors
                    and 0 <= seen - prior["seen"] <= refresh_after):
                seen = prior["seen"]
            body["seen"] = seen
        return json.dumps(body, separators=(",", ":"), sort_keys=True)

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


_SANE_LOW, _SANE_HIGH = 0.2, 5
_SANE_CAP = 10 ** 15


def _anchor_entry(prior: dict) -> dict:
    """A parsed anchor entry back in its stored shape (None fields dropped)."""
    return {k: v for k, v in prior.items() if v is not None}


def _anchor_verdict(anch, src: int, p0: int, scope, unsized: int) -> "str | None":
    """Why a stored anchor entry must not be reused (`src` | `sanity` |
    `composition`), or None when it can be."""
    if not anch:
        return None
    if anch["src"] != src:
        return "src"
    sp = anch["sp"]
    # The scale point legitimately sits between request x (the autoscaler's own target) and
    # request x (the last target the tool asked for, `set`): the tool moves the target on
    # purpose (a bound, a lower request), so the window is taken over both, or the tool's own
    # moves would walk the anchor out of it and reset the target it had set.
    ts = [src] + ([anch["set"]] if anch.get("set") else [])
    lo_t, hi_t = min(ts), max(ts)
    if not (0 < sp < _SANE_CAP and _SANE_LOW * p0 * lo_t <= sp <= _SANE_HIGH * p0 * hi_t):
        return "sanity"
    if anch.get("names") is not None and (
            list(anch["names"]) != list(scope) or anch.get("fixed") != unsized):
        return "composition"
    return None


def _rhu(num: int, den: int) -> int:
    """Round-half-up of num/den for positive ints (HPA targets are integers)."""
    return (2 * num + den) // (2 * den)


def needed_target(sp: int, p1: int) -> int:
    """The target that keeps the scale point `sp` (= request x percent): round(sp / p1)."""
    return _rhu(sp, p1)


def target_for(sp: int, t0: int, p0: int, p1: int, *, mode: str, tmin: int, tmax: int,
               saturated: bool, deadband: int = 0) -> tuple[int, str]:
    """`(target, branch)` for a final pod-level request `p1`.

    `sp` is the anchored scale point, `t0` the target in effect now, `p0` the
    request the pods run with now. Bounds are widened to include `t0`: a
    target the operator already runs outside [tmin, tmax] is never pulled in
    just because the tool recalculated it. A change smaller than `deadband`
    points keeps `t0` (the anchor is unaffected, so nothing ratchets).
    """
    lo, hi = min(tmin, t0), max(tmax, t0)
    if mode == PRESERVE_UNLESS and saturated and p1 > p0:
        return t0, "saturated-increase"
    needed = needed_target(sp, p1)
    if lo <= needed <= hi:
        if needed == t0 or abs(needed - t0) < deadband:
            return t0, "unchanged"
        return needed, "adjusted"
    return (hi if needed > hi else lo), "bounded"


def headroom_bound(mode, sp, t0, p1, tmin, tmax) -> int | None:
    """The bound the target would be set to when the idle-HPA headroom rule applies (`adjust`,
    the needed target out of bounds, and the scale point dropping below the anchored one),
    else None."""
    if mode != ADJUST:
        return None
    lo, hi = min(tmin, t0), max(tmax, t0)
    needed = needed_target(sp, p1)
    if needed > hi or needed < lo:
        bound = hi if needed > hi else lo
        if bound * p1 < sp:
            return bound
    return None


def headroom_request(usage: int, headroom: float, bound: int) -> int:
    """The smallest pod-level request whose scale point at `bound`% stays `headroom` above
    `usage`."""
    return -(-int(usage * (1 + headroom) * 100) // bound)


def peak_request(peak: int, bound: int) -> int:
    """The smallest pod-level request whose scale point at `bound`% is not below `peak`. No
    margin is added: the HPA's own tolerance is the margin."""
    return -(-peak * 100 // bound)


def _decide_request(mode, sp, t0, p0, p1, usage, saturated, tmin, tmax, headroom,
                    oom_memory_up, peak=None) -> tuple[int, str]:
    """The pod-level request to use, and what (if anything) moved it. `peak` (the highest
    average across the workload's pods, None when not checked) joins the idle-HPA rule: the
    scale point may not drop below it either."""
    lo, hi = min(tmin, t0), max(tmax, t0)
    if mode in (PRESERVE, PRESERVE_UNLESS):
        if mode == PRESERVE_UNLESS and saturated and p1 > p0:
            return p1, ""
        s2 = 2 * sp
        p_min = s2 // (2 * hi + 1) + 1          # smallest p with round(sp/p) <= hi
        p_max = s2 // (2 * lo - 1)              # largest  p with round(sp/p) >= lo
        if p1 < p_min:
            return p_min, "clamped"
        if p1 > p_max and not oom_memory_up:
            return p_max, "clamped"
        return p1, ""
    if mode == ADJUST:
        bound = headroom_bound(mode, sp, t0, p1, tmin, tmax)
        if bound is not None:
            # Idle-HPA rule: the target sits at the nearest bound, and the
            # scale point may drop only while it stays above observed usage.
            if usage is None:
                return p1, "usage-unknown"
            min_req = headroom_request(usage, headroom, bound)
            if peak is not None:
                min_req = max(min_req, peak_request(peak, bound))
            if p1 < min_req:
                # The raise may go above the current request, but never past the request that
                # restores the anchored scale point at the bound (`ceil(sp / bound)`): beyond
                # it the target leaves the bound and the scale point stays the anchored one,
                # so a larger request would buy nothing. The current request stays a valid
                # ceiling too (what pods already run with). The per-sync change cap
                # (maxChangePercent) is applied to the raise by the caller.
                ceiling = max(p0, -(-sp // bound))
                return max(p1, min(min_req, ceiling)), "raised-for-headroom"
    return p1, ""


def hold_requests(containers: list[ContainerState], resources) -> dict:
    """`{container: {resource: held value | None}}` holding the given resources
    of every container the pipeline recommended a request for at its held
    value (None = the pod has no such request: drop it)."""
    out: dict = {}
    for c in containers:
        for r in sorted(resources):
            if c.new.get(r) is not None:
                out.setdefault(c.name, {})[r] = c.hold_value(r)
    return out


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


def _scope_load(containers: list[ContainerState], scope, resource: str, load_fn) -> int | None:
    """Workload load summed over the containers the metric is computed over (each read
    through `load_fn(name, resource)` when not known yet), None when any is unknown."""
    by_name = {c.name: c for c in containers}
    total = 0
    for name in scope:
        c = by_name[name]
        if c.usage_skipped:
            # Held this sync (cooldown, health hold): not queried, like its usage.
            return None
        if c.load.get(resource) is None and load_fn is not None and resource not in c.load:
            c.load[resource] = load_fn(name, resource)
        v = c.load.get(resource)
        if v is None:
            return None
        total += v
    return total


def _scope_peak(containers: list[ContainerState], scope, resource: str, peak_fn) -> int | None:
    """Peak summed over the containers the metric is computed over (each read through
    `peak_fn(name, resource)` when not known yet), None when any is unknown."""
    by_name = {c.name: c for c in containers}
    total = 0
    for name in scope:
        c = by_name[name]
        if c.peak.get(resource) is None and peak_fn is not None and resource not in c.peak:
            c.peak[resource] = peak_fn(name, resource)
        v = c.peak.get(resource)
        if v is None:
            return None
        total += v
    return total


def _scope_sums(containers: list[ContainerState], cur: dict, metric: HpaMetric):
    """`(managed names, fixed baseline sum, baseline sum, usage sum | None)`
    for the containers the metric is computed over, or `(None, reason)`."""
    r = metric.resource
    scope = [c for c in containers if metric.container in (None, c.name)]
    if not scope:
        return None, f"container {metric.container!r} not found"
    managed: list[str] = []
    fixed = p0 = unsized = 0
    usage: int | None = 0
    for c in scope:
        b = c.baseline.get(r)
        if not b or b <= 0:
            return None, f"container {c.name!r} has no {r} request to preserve"
        p0 += b
        if not c.sized:
            unsized += b
        if cur[c.name].get(r) is not None:
            managed.append(c.name)
        else:
            fixed += b
        u = c.usage.get(r)
        usage = None if (usage is None or u is None) else usage + u
    return (managed, fixed, p0, usage, tuple(c.name for c in scope), unsized), ""


def plan_autoscaler(
    a: Autoscaler,
    containers: list[ContainerState],
    rc,
    *,
    cr_hpa: dict | None = None,
    anchors: dict | None = None,
    oom_memory_up: bool = False,
    load_fn=None,
    scale_out_fn=None,
    peak_fn=None,
) -> HpaPlan:
    """Decide the new targets (and, in the `preserve` modes, clamped requests).

    `rc` carries `hpa_mode`, `hpa_target_min/max`, `hpa_skip_scaled_resources`
    and `hpa_scale_point_headroom`. `cr_hpa` is the live CR's `spec.hpa`: when
    it names this autoscaler, its targets are the baseline (they are what the
    tool last decided; the object itself may not have been re-admitted yet).
    `oom_memory_up` exempts memory increases from the `preserve` clamp — an
    OOM-driven request growth cannot wait.

    `load_fn(container, resource)` reads a container's workload load (see
    `ContainerState.load`) when the idle-HPA headroom check needs it and it is not
    known yet; with `hpa_headroom_load_signal` the headroom is checked against that
    load spread over minReplicas (never less than the per-pod usage), falling back to
    the per-pod usage when it cannot be read.

    `scale_out_fn(autoscaler)` returns the most replicas the autoscaler ran over
    `hpa_scale_out_floor_window` (None when it cannot be read); passed only in `adjust` with
    the window on. For a HorizontalPodAutoscaler's cpu metric, when that maximum exceeds
    minReplicas the pod's cpu request is never planned below the request the scale point was
    anchored on (`ceil(anchor sp / source target)`): the HPA reacts to bursts a percentile
    of the usage does not show, and every extra pod idles at its own baseline, so a lower
    request feeds the scale-out. The floor never raises past that anchored request. When
    the maximum cannot be read the request is not lowered below the current one this sync.

    `peak_fn(container, resource)` reads a container's cpu peak (see `ContainerState.peak`)
    over `hpa_scale_out_floor_window`; passed only in `adjust` with the load signal and that
    window on. When the idle-HPA headroom rule applies to a cpu metric, the request is also
    kept at or above `ceil(peak x 100 / bound)`: a percentile of the usage hides short bursts,
    and a scale point below a burst the pods really averaged makes the autoscaler scale out
    on the next one. It is read only when that rule applies, the usage is known and no
    container of the scope is held this sync; when it cannot be read only the percentile
    headroom is checked.

    Targets are derived from an **anchor** per metric (`anchors`, parsed from
    the CR's annotation): the scale point `request x source target` taken the
    first time the tool saw the autoscaler. It never changes while the
    autoscaler's own (manifest / operator) target is unchanged, so the
    rounding of one sync's target is not carried into the next and the scale
    point cannot drift or ratchet. When that own target differs from the
    anchor's — an operator edited it — the anchor is rebuilt from the
    operator's target and the pod's current request. With the webhook on, the
    live object holds the patched value; the value the webhook recorded
    before patching (`Autoscaler.source_targets`) is the operator's.
    """
    plan = HpaPlan(autoscaler=a)
    ref_id = f"{a.kind}/{a.name}"
    prior = (anchors or {}).get("m") or {} if (anchors or {}).get("ref") == ref_id else {}
    if (anchors or {}).get("m") and not prior:
        plan.notes.append(
            f"INFO the stored anchor belongs to {anchors.get('ref') or '?'}, not {ref_id} — "
            f"anchoring afresh on the autoscaler now in use")
    cur = {c.name: dict(c.new) for c in containers}
    cr_targets: dict[tuple[str, str | None], int] = {}
    if cr_hpa and (cr_hpa.get("ref") or {}).get("kind") == a.kind \
            and (cr_hpa.get("ref") or {}).get("name") == a.name:
        for e in cr_hpa.get("metrics") or []:
            t = _int_or_none(e.get("averageUtilization"))
            if t:
                cr_targets[(e.get("resource"), e.get("container") or None)] = t

    def _source(m: HpaMetric) -> int:
        """The autoscaler's own target: the manifest's / the operator's."""
        k = metric_key(m.resource, m.container)
        rec = a.source_targets.get(k)
        # The live value is the webhook's own patch when it equals what the
        # webhook recorded writing; then the recorded pre-patch value is the
        # real source.
        if rec is not None and m.target == rec["set"]:
            return rec["src"]
        # Likewise the value the tool last asked for (applied by hand when
        # the webhook is off) is the tool's own, not an edit. Any other live
        # value is somebody's own edit.
        anch = prior.get(k)
        if anch and m.target in (anch["src"], anch.get("set")):
            return anch["src"]
        return m.target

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
                base = c.hold_value(r)
                cur[c.name][r] = base
                plan.requests.setdefault(c.name, {})[r] = base
            if m.kind == UTILIZATION and m.target is not None:
                t0 = cr_targets.get(key, m.target)
                held = sum(c.hold_value(r) or 0 for c in scope_c)
                plan.metrics.append(MetricPlan(
                    r, m.container, a.kind, a.name, t0, t0, m.target, held, held, "skipped",
                    "held", "hpaSkipScaledResources: request not rightsized",
                    emit=key in cr_targets, from_cr=key in cr_targets))
            if metric_key(r, m.container) in prior:
                plan.anchors[metric_key(r, m.container)] = _anchor_entry(prior[metric_key(r, m.container)])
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
            if metric_key(m.resource, m.container) in prior:
                plan.anchors[metric_key(m.resource, m.container)] = \
                    _anchor_entry(prior[metric_key(m.resource, m.container)])
            continue
        managed, fixed, p0, usage, scope, unsized = scoped

        if m.kind != UTILIZATION or m.target is None:
            continue

        mkey = metric_key(r, m.container)
        src = _source(m)
        anch = prior.get(mkey)
        verdict = _anchor_verdict(anch, src, p0, scope, unsized)
        if anch and verdict is None:
            sp, t0, reanchored = anch["sp"], cr_targets.get(key, src), False
        else:
            sp, t0, reanchored = p0 * src, src, True
            if anch and verdict == "src":
                plan.notes.append(
                    f"INFO {r} target was changed from {anch['src']}% to {src}% on the autoscaler "
                    f"itself — re-anchoring the scale point on {src}% x the current request")
            elif anch and verdict == "sanity":
                plan.notes.append(
                    f"{r}: the stored scale-point anchor ({anch['sp']}) is not within {_SANE_LOW}x-"
                    f"{_SANE_HIGH}x of the current request x target ({p0} x {src}%) — not trusted, "
                    f"re-anchoring on the autoscaler's target")
            elif anch and verdict == "composition":
                plan.notes.append(
                    f"INFO {r}: the pod's container composition changed (was {anch['names']} with "
                    f"{anch['fixed']} unsized, now {list(scope)} with {unsized}) — re-anchoring")
        p1 = fixed + sum(cur[c][r] for c in managed)
        if p1 <= 0:
            plan.notes.append(f"{r} {UTILIZATION} target not adjusted: the recommended request is zero")
            continue
        exempt = oom_memory_up and r == "memory"
        signal = "pod"
        replicas = 0
        if r == "cpu" and getattr(rc, "hpa_headroom_load_signal", False) and headroom_bound(
                rc.hpa_mode, sp, t0, p1, rc.hpa_target_min, rc.hpa_target_max) is not None:
            # The HPA scales on the AVERAGE across pods at each instant, so the headroom is
            # checked against the workload's load as it would be spread over minReplicas,
            # not a per-pod percentile (with uneven load the hot pod drives the average).
            # CPU only: a pod's memory working set does not shrink when the load is spread
            # over more pods, so the summed memory over minReplicas would overstate it.
            load = _scope_load(containers, scope, r, load_fn)
            by_scope = {c.name: c for c in containers}
            held = any(by_scope[n].usage_skipped for n in scope)
            replicas = a.load_replicas
            if load is not None:
                per = -(-load // replicas)
                if usage is None or per >= usage:
                    usage, signal = per, "load"
            elif usage is not None and held:
                signal = "pod-held"
                plan.notes.append(
                    f"INFO {r}: the workload load was not queried (a container is held this "
                    f"sync) — the scale-point headroom is checked against the per-pod usage")
            elif usage is not None:
                signal = "pod-fallback"
                plan.notes.append(
                    f"INFO {r}: the workload load (usage summed across pods) could not be read — "
                    f"the scale-point headroom is checked against the per-pod usage instead")
        hr_usage = usage
        peak, peak_window, peak_need, peak_binding = None, "", 0, False
        if r == "cpu" and peak_fn is not None and usage is not None:
            bnd = headroom_bound(rc.hpa_mode, sp, t0, p1, rc.hpa_target_min, rc.hpa_target_max)
            by_scope = {c.name: c for c in containers}
            if bnd is not None and not any(by_scope[n].usage_skipped for n in scope):
                # The usage is a percentile, which hides short bursts: the scale point may not
                # drop below the highest average the pods really had either, or the first cut
                # itself makes the autoscaler scale out on the next burst.
                peak_window = rc.hpa_scale_out_floor_window
                peak = _scope_peak(containers, scope, r, peak_fn)
                if peak is None:
                    plan.notes.append(
                        f"INFO {r}: the peak of the workload's pods over the last {peak_window} "
                        f"could not be read — only the percentile headroom was checked")
                else:
                    peak_need = peak_request(peak, bnd)
        new_p1, action = _decide_request(
            rc.hpa_mode, sp, t0, p0, p1, usage, a.saturated, rc.hpa_target_min,
            rc.hpa_target_max, rc.hpa_scale_point_headroom, exempt, peak)
        planned = p1
        need = hr_target = 0
        if action == "raised-for-headroom":
            bnd = headroom_bound(rc.hpa_mode, sp, t0, p1, rc.hpa_target_min, rc.hpa_target_max)
            need = headroom_request(hr_usage, rc.hpa_scale_point_headroom, bnd)
            peak_binding = peak_need > need
            need = max(need, peak_need)
            hr_target = new_p1
        if action == "usage-unknown":
            # The headroom cannot be checked: hold the resource rather than
            # accept the lower scale point unchecked.
            by_name = {c.name: c for c in containers}
            for c in managed:
                hv = by_name[c].hold_value(r)
                cur[c][r] = hv
                plan.requests.setdefault(c, {})[r] = hv   # None = no current request: not written
            dropped = [c for c in managed if cur[c][r] is None]
            managed = [c for c in managed if cur[c][r] is not None]
            if dropped:
                plan.notes.append(
                    f"{r}: no current request to hold {', '.join(dropped)} at — its request is "
                    f"not written")
            if not managed:
                continue
            p1 = fixed + sum(cur[c][r] for c in managed)
            action = "held-usage-unknown"
            by_scope = {c.name: c for c in containers}
            unknown = [by_scope[n] for n in scope if by_scope[n].usage.get(r) is None]
            if unknown and all(c.usage_skipped for c in unknown):
                # Not queried on purpose: these containers keep their current values this
                # sync (cooldown, health hold), so there is no headroom to check.
                plan.notes.append(
                    f"INFO {r}: observed usage was not queried (the container is held this "
                    f"sync) — the request is held at its current value")
            else:
                plan.notes.append(
                    f"{r}: observed usage of the pod's containers is unknown, so the scale-point "
                    f"headroom cannot be checked — the request is held at its current value")
        elif new_p1 != p1 and managed and _spread(cur, managed, r, fixed, new_p1):
            for c in managed:
                plan.requests.setdefault(c, {})[r] = cur[c][r]
                if action == "raised-for-headroom":
                    plan.headroom_raises.add((c, r))
            p1 = fixed + sum(cur[c][r] for c in managed)
        elif new_p1 != p1:
            action = ""  # nothing could be moved (no managed container)
        so_max, so_floor = None, 0
        so_on = (r == "cpu" and rc.hpa_mode == ADJUST and scale_out_fn is not None
                 and a.kind == HPA_KIND)
        if so_on and managed:
            # Scale-out floor: an HPA that scaled out above minReplicas reacts to load the
            # usage percentile does not show, so the request it was anchored on stays.
            anchored = -(-sp // src)
            by_scope = {c.name: c for c in containers}
            held_c = any(by_scope[n].usage_skipped for n in scope)
            if p1 < anchored and not held_c:
                so_max = scale_out_fn(a)
                min_r = a.min_replicas if a.min_replicas and a.min_replicas >= 1 else 1
                want = None
                if so_max is None:
                    if p1 < p0:
                        want, so_action = p0, SCALE_OUT_UNKNOWN
                        plan.notes.append(
                            f"{r}: the autoscaler's replica history over the last "
                            f"{rc.hpa_scale_out_floor_window} could not be read (kube-state-metrics' "
                            f"kube_horizontalpodautoscaler_status_current_replicas), so the scale-out "
                            f"floor cannot be checked — the request is not lowered below the current "
                            f"{_fmt_qty(r, p0)} this sync")
                elif so_max > min_r:
                    want = anchored
                    so_action = SCALE_OUT_RAISED if anchored > p0 else SCALE_OUT_HELD
                if want is not None and want != p1 and _spread(cur, managed, r, fixed, want):
                    for c in managed:
                        plan.requests.setdefault(c, {})[r] = cur[c][r]
                        if want > p0:
                            plan.headroom_raises.add((c, r))
                    p1 = fixed + sum(cur[c][r] for c in managed)
                    action = so_action
                    so_floor = want
        target, branch = target_for(
            sp, t0, p0, p1, mode=rc.hpa_mode, tmin=rc.hpa_target_min, tmax=rc.hpa_target_max,
            saturated=a.saturated, deadband=rc.hpa_target_deadband)
        plan.metrics.append(MetricPlan(
            r, m.container, a.kind, a.name, t0, target, m.target, p0, p1, branch, action,
            scope=scope, usage=hr_usage, saturated=a.saturated, from_cr=key in cr_targets,
            anchor_sp=sp, src=src, reanchored=reanchored, usage_signal=signal,
            load_replicas=replicas, planned_request=planned, headroom_need=need,
            headroom_target=hr_target, scale_out_max=so_max,
            scale_out_min=(a.min_replicas or 1) if so_on else 0,
            scale_out_window=rc.hpa_scale_out_floor_window if so_on else "",
            scale_out_floor=so_floor, peak=peak, peak_window=peak_window, peak_need=peak_need,
            peak_binding=peak_binding))
        plan.anchors[mkey] = {"sp": sp, "src": src, "set": target, "names": list(scope),
                              "fixed": unsized}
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
        if total != mp.new_request and mp.request_action not in ("raised-for-headroom",
                                                                   *SCALE_OUT_ACTIONS):
            # (a headroom or scale-out raise that a bound cut short keeps its action: its
            # text says so)
            mp.request_action = "moved-by-bounds"
        mp.new_request = total
        mp.new_target, mp.branch = target_for(
            mp.anchor_sp, mp.old_target, mp.old_request, total, mode=rc.hpa_mode,
            tmin=rc.hpa_target_min, tmax=rc.hpa_target_max, saturated=mp.saturated,
            deadband=rc.hpa_target_deadband)
        _describe(mp, rc)
        entry = plan.anchors.get(metric_key(mp.resource, mp.container))
        if entry is not None:
            entry["set"] = mp.new_target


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
        needed = needed_target(mp.anchor_sp, mp.new_request) if mp.anchor_sp else mp.new_target
        if needed != mp.new_target:
            why += f" (recomputed {needed}%, within the {rc.hpa_target_deadband}-point deadband)"
    elif mp.branch == "adjusted":
        why = (f"target {mp.old_target}% -> {mp.new_target}% keeps the scale point "
               f"(round({_fmt_qty(mp.resource, mp.anchor_sp / 100)} x 100 / "
               f"{_fmt_qty(mp.resource, mp.new_request)}); anchored at "
               f"{_fmt_qty(mp.resource, mp.old_request)} x {mp.src}%)")
    elif mp.branch == "saturated-increase":
        why = (f"HPA is saturated at maxReplicas: target kept at {mp.old_target}%, "
               f"the larger request raises the scale point")
    elif mp.branch == "bounded":
        needed = needed_target(mp.anchor_sp, mp.new_request)
        why = (f"needed target {needed}% is outside [{rc.hpa_target_min}, {rc.hpa_target_max}]: "
               f"target set to the nearest bound {mp.new_target}%, scale point moves")
        if mp.usage is not None:
            why += (f"; usage {_fmt_qty(mp.resource, mp.usage)} ({_signal_text(mp)}) + "
                    f"{round(rc.hpa_scale_point_headroom * 100)}% headroom"
                    + (f" and the {mp.peak_window} peak {_fmt_qty(mp.resource, mp.peak)}"
                       if mp.peak is not None else "") + " checked")
        else:
            why += "; usage unknown, headroom not checked"
    else:
        why = mp.branch
    if mp.request_action == "held-usage-unknown":
        why += "; usage unknown, so the request is held (headroom cannot be checked)"
    elif mp.request_action == "moved-by-bounds":
        why += "; a request bound or floor moved the request off the planned value"
    elif mp.request_action == "clamped":
        why += "; request clamped to keep the scale point in bounds (preserve)"
    elif mp.request_action == "raised-for-headroom":
        why += _headroom_text(mp, rc)
    elif mp.request_action in SCALE_OUT_ACTIONS:
        why += _scale_out_text(mp)
    mp.detail = f"{base}; {why}"


def _signal_text(mp: MetricPlan) -> str:
    if mp.usage_signal == "load":
        return f"workload load over minReplicas {mp.load_replicas}"
    if mp.usage_signal == "pod-fallback":
        return "per-pod usage; the workload load could not be read"
    if mp.usage_signal == "pod-held":
        return "per-pod usage; the workload load was not queried, a container is held this sync"
    return "per-pod usage"


def _headroom_text(mp: MetricPlan, rc) -> str:
    """What the headroom raise actually did: the real before -> after, and why it stopped
    short when it did (the anchored scale point, or what bounded it: `bound_reasons`)."""
    q = lambda v: _fmt_qty(mp.resource, v)  # noqa: E731
    pct = round(rc.hpa_scale_point_headroom * 100)
    final, planned = mp.new_request, mp.planned_request or mp.new_request
    usage = (f"{q(mp.usage)} ({_signal_text(mp)})" if mp.usage is not None else "observed usage")
    need = mp.headroom_need or final
    if mp.peak_binding:
        # The peak, not the percentile headroom, set the need.
        peak = (f"; the workload's pods averaged up to {q(mp.peak)} in the last {mp.peak_window}, "
                f"more than the {pct}% headroom above usage {usage} covers — ")
        goal = f"the {q(need)} that keeps the scale point at or above that peak"
    else:
        peak = "; "
        goal = f"the {q(need)} that keeps the scale point {pct}% above usage {usage}"
    if final >= need:
        if mp.peak_binding:
            return (peak + f"request raised {q(planned)} -> {q(final)} so the scale point is not "
                           f"below that peak")
        return (f"; request raised {q(planned)} -> {q(final)} so the scale point stays {pct}% "
                f"above usage {usage}")
    if final == mp.old_request:
        moved = f"held at {q(final)}"
    elif final > planned:
        moved = f"raised {q(planned)} -> {q(final)}"
    else:
        moved = f"kept at {q(final)}"
    if final < (mp.headroom_target or need):
        reasons = list(mp.bound_reasons)
        if reasons == ["hpaRequestDeadbandPercent"]:
            reason = "kept by hpaRequestDeadbandPercent: the move is within the request deadband"
        elif reasons:
            reason = "capped by " + " / ".join(reasons)
        else:
            reason = "capped by a request ceiling or limit"
    else:
        reason = ("limited to the request that restores the anchored scale point; a larger "
                  "request would only lower the target")
    return f"{peak}request {moved}, short of {goal} ({reason})"


def _scale_out_text(mp: MetricPlan) -> str:
    """What the scale-out floor did, with the real before -> after and what bounded it."""
    q = lambda v: _fmt_qty(mp.resource, v)  # noqa: E731
    final, planned, floor = mp.new_request, mp.planned_request or mp.new_request, mp.scale_out_floor
    if mp.request_action == SCALE_OUT_UNKNOWN:
        return (f"; the autoscaler's replica history over the last {mp.scale_out_window} could not "
                f"be read, so the scale-out floor cannot be checked — the request is held at "
                f"{q(final)} instead of {q(planned)}")
    head = (f"; the autoscaler ran up to {mp.scale_out_max} replicas (minReplicas "
            f"{mp.scale_out_min}) in the last {mp.scale_out_window} — ")
    if final >= floor:
        return head + f"the request is kept at the anchored {q(floor)} instead of {q(planned)}"
    reasons = list(mp.bound_reasons)
    if reasons == ["hpaRequestDeadbandPercent"]:
        reason = "kept by hpaRequestDeadbandPercent: the move is within the request deadband"
    elif reasons:
        reason = "capped by " + " / ".join(reasons)
    else:
        reason = "capped by a request ceiling or limit"
    moved = f"held at {q(final)}" if final == mp.old_request else f"raised {q(planned)} -> {q(final)}"
    return head + f"request {moved}, short of the anchored {q(floor)} ({reason})"
