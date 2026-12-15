"""
ResourceOverride → in-place pod resize.

When a `ResourceOverride` changes, resize the RUNNING pods it matches through
the `pods/resize` subresource (Kubernetes in-place pod vertical scaling, GA in
1.35) instead of restarting the workload. Singletons, StatefulSets and JVMs get
the new requests without losing their process.

Opt-in, two switches like autoRollout:

  1. `webhook.inPlaceResize.enabled` turns on the machinery (this trigger and
     the `pods` get/list + `pods/resize` patch RBAC). On its own it resizes nothing.
  2. Per workload, first layer that sets it wins:

         kube-resource-updater.inPlaceResize: "true|false"

     on the Deployment / StatefulSet / DaemonSet, else on its Namespace, else
     `webhook.inPlaceResize.defaultEnabled` (default false).

Precedence over autoRollout: a workload opted in here is NOT restarted by the
rollout trigger on a CR change. Its pods are resized in place; the rollout is
the fallback, used (when autoRollout is enabled for the workload) only when a
pod's change cannot be applied in place:

  - `infeasible`             the kubelet reports `PodResizePending` reason
                             `Infeasible` (static CPU/memory manager, swap,
                             not enough node capacity ever, ...);
  - `rejected`               the apiserver refuses the resize (422: QoS change it
                             validated, node allocatable exceeded, Windows node);
  - `qos_change`             the new resources would change the pod's QoS class;
  - `restart_policy`         a changed resource has `resizePolicy: RestartContainer`
                             and `allowRestartContainer` is off;
  - `request_exceeds_limit`  the new request is above the limit that stays;
  - `limits_only`            only limits differ and `limits` is off;
  - `unsupported_change`     a request/limit is removed, or a resource other
                             than cpu/memory changes.

`Deferred` is not a fallback: the kubelet keeps retrying. With autoRollout off
(or not enabled for the workload) a fallback is a WARNING and a metric only.

Safety rules, enforced per container:

  - The target is computed by `build_patches`, the very function the admission
    path uses, from the CRs the cache holds now, so a resized pod ends up with
    exactly the resources a new pod would be admitted with.
  - Only cpu/memory REQUESTS are changed by default. Limits only with
    `webhook.inPlaceResize.limits: true`: JVM/.NET/Node runtimes size heap and
    threads from the limit at start and never re-read it. A limit change that
    is not applied in place waits for the next natural restart.
  - Never changes the QoS class, never leaves a request above its limit, never
    touches a container whose `resizePolicy` would restart it (unless
    `allowRestartContainer`). Init containers are never touched (like admission).

Pacing: per workload, a debounce window (`debounceSeconds`) coalesces CR
changes; then at most `maxConcurrent` pods are being resized at once with at
least `podIntervalSeconds` between two patches. A pod counts as in progress
until the kubelet reports the result or `observeTimeoutSeconds` pass.

Replicas: every webhook replica sees the same CR event. Coordination needs no
marker and no extra write permission. Every resize PATCH carries the
`resourceVersion` the replica just read (optimistic concurrency, checked by the
apiserver before the resize strategy runs), and the plan is recomputed from the
pod itself: a pod that already carries the target needs no patch. Two replicas
racing on a pod: one PATCH lands, the other gets 409, re-reads, finds the pod
already resized and counts `deduplicated`. A replica whose CR cache lags the
apiserver could resize pods back to an older value; before resizing, each
contributing CR is read from the apiserver and the job is deferred while the
cache holds an older generation. (A `rolled-for`-style marker on the pod is not
possible through `pods/resize`, which ignores metadata; writing it would need
`patch pods`, which also allows changing a pod's image.)

Seed: like the rollout trigger, the CR cache seeds the last-known resources
after every (re)list; seeding never resizes.
"""
from __future__ import annotations

import copy
import datetime
import threading
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field

from kubernetes import client
from kubernetes.client.rest import ApiException
from kubernetes.utils import parse_quantity

from src import log as _log_module
from src import metrics as _metrics
from src.overrides import is_in_place_resize_enabled, is_workload_skipped
from src.webhook_cache import CRD_GROUP, CRD_PLURAL, CRD_VERSION, NamespaceCache, ResourceOverride
from src.webhook_patch import build_patches
from src.webhook_rollout import _cr_marker, _resources_signature, workload_objects_matching

_log = _log_module.get(__name__)

# Only these can be resized in place (Kubernetes docs, "Limitations").
RESIZABLE = ("cpu", "memory")
# Compare-and-swap rounds on one pod before giving up for this job.
_CAS_ATTEMPTS = 5
# Ticks a job waits for a lagging CR cache before resizing anyway is never: it
# is dropped (the next CR event or watch reconnect brings the cache up to date).
_STALE_CACHE_DEFERS = 30

RESULTS = ("applied", "in_progress", "deferred", "infeasible", "deduplicated", "skipped", "error")
FALLBACK_REASONS = ("infeasible", "rejected", "qos_change", "restart_policy",
                    "request_exceeds_limit", "limits_only", "unsupported_change")


# --------------------------------------------------------------------------- #
# Pure planning                                                                #
# --------------------------------------------------------------------------- #

def _unescape(segment: str) -> str:
    return segment.replace("~1", "/").replace("~0", "~")


def desired_pod(pod: dict, overrides: list[ResourceOverride]) -> dict:
    """The pod as admission would produce it: `build_patches` applied to a copy."""
    out = copy.deepcopy(pod)
    for op in build_patches(pod, overrides):
        parts = [_unescape(p) for p in op.path.lstrip("/").split("/")]
        node = out
        for part in parts[:-1]:
            node = node[int(part)] if isinstance(node, list) else node.setdefault(part, {})
        last = parts[-1]
        if op.op == "remove":
            node.pop(last, None)
        else:
            node[last] = copy.deepcopy(op.value)
    return out


def _qty(value) -> object:
    try:
        return parse_quantity(str(value))
    except (ValueError, ArithmeticError):
        return str(value)


def _same(a, b) -> bool:
    if a is None or b is None:
        return a is b
    return _qty(a) == _qty(b)


def _diff(cur: dict, want: dict) -> tuple[dict, set[str], set[str]]:
    """`(changed {key: new}, removed keys, all differing keys)` between two
    resource maps, comparing quantities by value (`0.1` == `100m`)."""
    changed = {k: v for k, v in want.items() if not _same(cur.get(k), v)}
    removed = {k for k in cur if k not in want}
    return changed, removed, set(changed) | removed


def qos_class(containers: Iterable[dict], init_containers: Iterable[dict] = ()) -> str:
    """Kubernetes QoS class from container resources (cpu and memory only)."""
    all_c = list(containers) + list(init_containers)
    any_set = False
    guaranteed = True
    for c in all_c:
        res = c.get("resources") or {}
        req, lim = res.get("requests") or {}, res.get("limits") or {}
        for r in RESIZABLE:
            if r in req or r in lim:
                any_set = True
            if r not in lim:
                guaranteed = False
            elif r in req and not _same(req[r], lim[r]):
                guaranteed = False
    if not any_set:
        return "BestEffort"
    return "Guaranteed" if guaranteed else "Burstable"


@dataclass
class ResizePlan:
    """What to send to `pods/resize` for one pod, and what cannot be done in place."""
    # container -> {"requests": {res: new}, "limits": {res: new}} (only changed keys)
    changes: dict[str, dict[str, dict[str, str]]] = field(default_factory=dict)
    # container -> {"requests": {res: old}, "limits": {res: old}} for the log line
    before: dict[str, dict[str, dict[str, str]]] = field(default_factory=dict)
    # (container, reason) skipped; reason in FALLBACK_REASONS
    skipped: list[tuple[str, str]] = field(default_factory=list)
    # containers whose limit change waits for the next restart (limits off)
    held_limits: list[str] = field(default_factory=list)

    @property
    def fallback_reason(self) -> str | None:
        return self.skipped[0][1] if self.skipped else None

    def body(self, resource_version: str | None = None) -> dict:
        """Strategic-merge body for `pods/resize`: containers merge by name and
        resource maps merge by key, so only the changed values are sent."""
        containers = []
        for name, ch in sorted(self.changes.items()):
            res = {k: dict(v) for k, v in ch.items() if v}
            containers.append({"name": name, "resources": res})
        out: dict = {"spec": {"containers": containers}}
        if resource_version:
            out["metadata"] = {"resourceVersion": resource_version}
        return out


def _request_exceeds_limit(requests: dict, limits: dict) -> bool:
    for r in RESIZABLE:
        if r in requests and r in limits:
            req, lim = _qty(requests[r]), _qty(limits[r])
            if not isinstance(req, str) and not isinstance(lim, str) and req > lim:
                return True
    return False


def _policy(container: dict, resource: str) -> str:
    for p in container.get("resizePolicy") or []:
        if p.get("resourceName") == resource:
            return p.get("restartPolicy") or "NotRequired"
    return "NotRequired"


def plan_resize(pod: dict, overrides: list[ResourceOverride], *,
                allow_limits: bool = False, allow_restart_container: bool = False) -> ResizePlan:
    """Plan the in-place resize that brings `pod` to what admission would give it."""
    plan = ResizePlan()
    want_pod = desired_pod(pod, overrides)
    cur_containers = (pod.get("spec") or {}).get("containers") or []
    want_by_name = {c.get("name"): c for c in (want_pod.get("spec") or {}).get("containers") or []}
    after: list[dict] = []
    for c in cur_containers:
        name = c.get("name")
        cur = c.get("resources") or {}
        want = (want_by_name.get(name) or {}).get("resources") or {}
        cur_req, cur_lim = dict(cur.get("requests") or {}), dict(cur.get("limits") or {})
        want_req, want_lim = dict(want.get("requests") or {}), dict(want.get("limits") or {})
        req_changed, req_removed, req_keys = _diff(cur_req, want_req)
        lim_changed, lim_removed, lim_keys = _diff(cur_lim, want_lim)
        after.append(c)
        if not req_keys and not lim_keys:
            continue
        if (req_keys | lim_keys) - set(RESIZABLE) or req_removed or (allow_limits and lim_removed):
            plan.skipped.append((name, "unsupported_change"))
            continue
        if not allow_limits:
            if lim_keys:
                plan.held_limits.append(name)
            lim_changed = {}
        if not req_changed and not lim_changed:
            plan.skipped.append((name, "limits_only"))
            continue
        new_req = {**cur_req, **req_changed}
        new_lim = {**cur_lim, **lim_changed}
        if _request_exceeds_limit(new_req, new_lim):
            plan.skipped.append((name, "request_exceeds_limit"))
            continue
        if not allow_restart_container and any(
                _policy(c, r) == "RestartContainer" for r in set(req_changed) | set(lim_changed)):
            plan.skipped.append((name, "restart_policy"))
            continue
        plan.changes[name] = {"requests": req_changed, "limits": lim_changed}
        plan.before[name] = {"requests": {k: cur_req.get(k) for k in req_changed},
                             "limits": {k: cur_lim.get(k) for k in lim_changed}}
        after[-1] = {**c, "resources": {**cur, "requests": new_req,
                                        **({"limits": new_lim} if new_lim else {})}}
    if plan.changes:
        init = (pod.get("spec") or {}).get("initContainers") or []
        if qos_class(after, init) != qos_class(cur_containers, init):
            # The apiserver would reject it; the whole pod is left for the rollout.
            plan.skipped.insert(0, ("*", "qos_change"))
            plan.changes, plan.before = {}, {}
    return plan


def describe(plan: ResizePlan, container: str) -> str:
    """`cpu 90m->63m, memory 608Mi->443Mi` (+ `limits ...` when limits change)."""
    ch, before = plan.changes[container], plan.before[container]
    parts = [f"{r} {before['requests'].get(r) or '-'}->{v}" for r, v in sorted(ch["requests"].items())]
    parts += [f"limits.{r} {before['limits'].get(r) or '-'}->{v}" for r, v in sorted(ch["limits"].items())]
    return ", ".join(parts)


def resize_state(pod: dict) -> tuple[str, str]:
    """`(state, message)` from the pod's resize conditions: `infeasible`,
    `deferred`, `in_progress`, `error` or `none`."""
    for cond in (pod.get("status") or {}).get("conditions") or []:
        if cond.get("status") not in (None, "True"):
            continue
        t, reason = cond.get("type"), cond.get("reason") or ""
        if t == "PodResizePending":
            return ("infeasible" if reason == "Infeasible" else "deferred"), cond.get("message") or ""
        if t == "PodResizeInProgress":
            return ("error" if reason == "Error" else "in_progress"), cond.get("message") or ""
    return "none", ""


def _actuated(pod: dict, containers: Iterable[str]) -> bool:
    """True when `status.containerStatuses[].resources` reflects the spec for
    every container in `containers`."""
    spec = {c.get("name"): (c.get("resources") or {}) for c in (pod.get("spec") or {}).get("containers") or []}
    status = {s.get("name"): (s.get("resources") or None)
              for s in (pod.get("status") or {}).get("containerStatuses") or []}
    for name in containers:
        got = status.get(name)
        if got is None:
            return False
        for key in ("requests", "limits"):
            want = {k: v for k, v in (spec.get(name, {}).get(key) or {}).items() if k in RESIZABLE}
            have = got.get(key) or {}
            if any(not _same(have.get(k), v) for k, v in want.items()):
                return False
    return True


def pod_owned_by(pod: dict, kind: str, name: str) -> bool:
    """True when the pod belongs to workload `kind/name` (a Deployment through
    its ReplicaSet `<name>-<pod-template-hash>`)."""
    meta = pod.get("metadata") or {}
    for ref in meta.get("ownerReferences") or []:
        if kind == "Deployment" and ref.get("kind") == "ReplicaSet":
            hash_ = (meta.get("labels") or {}).get("pod-template-hash")
            if hash_ and ref.get("name") == f"{name}-{hash_}":
                return True
        elif ref.get("kind") == kind and ref.get("name") == name:
            return True
    return False


def _as_dict(obj) -> dict:
    if isinstance(obj, dict):
        return obj
    return client.ApiClient().sanitize_for_serialization(obj)


# --------------------------------------------------------------------------- #
# Trigger                                                                      #
# --------------------------------------------------------------------------- #

@dataclass
class _Job:
    """One workload's resize: debounced, then its pods one batch at a time."""
    fire_at: datetime.datetime
    annotations: dict[str, str] = field(default_factory=dict)
    selector: dict[str, str] = field(default_factory=dict)
    cr_names: set[str] = field(default_factory=set)
    markers: dict[str, tuple[str, int]] = field(default_factory=dict)
    queue: list[str] | None = None            # pod names still to resize; None = not started
    in_flight: dict[str, tuple[datetime.datetime, tuple[str, ...]]] = field(default_factory=dict)
    last_patch_at: datetime.datetime | None = None
    fallback: str | None = None
    stale_defers: int = 0


class InPlaceResizer:
    """Watches CR changes and resizes the running pods of opted-in workloads.

    Public surface mirrors `RolloutTrigger`: `seed`, `handle_event`, `start`,
    `stop`, `stats`. `enabled_for(ns_annotations, workload_annotations)` is the
    predicate the rollout trigger uses to leave these workloads alone.
    """

    def __init__(
        self,
        core_api: client.CoreV1Api,
        apps_api: client.AppsV1Api,
        ns_cache: NamespaceCache,
        cr_lookup: Callable[[str, dict], list[ResourceOverride]],
        helm_default_enabled: bool,
        *,
        cr_get: Callable[[str, str], ResourceOverride | None] | None = None,
        custom_api: client.CustomObjectsApi | None = None,
        rollout_trigger=None,
        allow_limits: bool = False,
        allow_restart_container: bool = False,
        debounce_seconds: int = 30,
        max_concurrent: int = 1,
        pod_interval_seconds: int = 2,
        observe_timeout_seconds: int = 120,
        dry_run: bool = False,
    ):
        self._core = core_api
        self._apps = apps_api
        self._ns_cache = ns_cache
        self._lookup = cr_lookup
        self._cr_get = cr_get
        self._custom = custom_api
        self._rollout = rollout_trigger
        self._helm_default = helm_default_enabled
        self._allow_limits = allow_limits
        self._allow_restart = allow_restart_container
        self._debounce = max(1, int(debounce_seconds))
        self._max_concurrent = max(1, int(max_concurrent))
        self._pod_interval = datetime.timedelta(seconds=max(0, int(pod_interval_seconds)))
        self._observe_timeout = datetime.timedelta(seconds=max(1, int(observe_timeout_seconds)))
        self._dry_run = dry_run
        self._known: dict[tuple[str, str], tuple] = {}
        self._jobs: dict[tuple[str, str, str], _Job] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # ── lifecycle ──────────────────────────────────────────────────────────

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._tick_loop, name="webhook-inplace-resize",
                                        daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)

    def stats(self) -> tuple[int, int]:
        """`(workloads waiting or resizing, pods being resized)`."""
        with self._lock:
            return len(self._jobs), sum(len(j.in_flight) for j in self._jobs.values())

    def attach_rollout(self, rollout_trigger) -> None:
        """The `RolloutTrigger` that restarts a workload on fallback (None = WARNING only)."""
        self._rollout = rollout_trigger

    def enabled_for(self, ns_annotations, workload_annotations) -> bool:
        return is_in_place_resize_enabled(self._helm_default, ns_annotations, workload_annotations)

    # ── CR events ──────────────────────────────────────────────────────────

    def seed(self, overrides: Iterable[ResourceOverride]) -> None:
        """Record every listed CR as last-known state. Never resizes."""
        with self._lock:
            for ro in overrides:
                self._known[(ro.namespace, ro.name)] = _resources_signature(ro)

    def handle_event(self, event_type: str, ro: ResourceOverride,
                     old_ro: ResourceOverride | None) -> None:
        key = (ro.namespace, ro.name)
        if event_type == "DELETED":
            with self._lock:
                self._known.pop(key, None)
                for jkey, job in list(self._jobs.items()):
                    if jkey[0] == ro.namespace and job.queue is None:
                        job.cr_names.discard(ro.name)
                        job.markers.pop(ro.name, None)
                        if not job.cr_names:
                            del self._jobs[jkey]
            return
        if event_type not in ("ADDED", "MODIFIED"):
            return
        signature = _resources_signature(ro)
        with self._lock:
            baseline = _resources_signature(old_ro) if old_ro is not None else self._known.get(key)
            self._known[key] = signature
        if baseline is not None and baseline == signature:
            return
        if not self._ns_cache.is_enabled(ro.namespace):
            return
        try:
            workloads = workload_objects_matching(self._apps, ro)
        except ApiException as exc:
            _log.warning("[resize] failed to list workloads in %s: %s — skipping %s",
                         ro.namespace, exc, ro.name)
            return
        ns_annotations = self._ns_cache.annotations(ro.namespace)
        for kind, obj in workloads:
            meta = obj.metadata
            annotations = dict((meta.annotations if meta else None) or {})
            if not self.enabled_for(ns_annotations, annotations):
                continue
            sel = getattr(getattr(obj.spec, "selector", None), "match_labels", None) or {}
            self._schedule(ro.namespace, kind, meta.name, annotations, dict(sel), ro)

    def _schedule(self, namespace, kind, name, annotations, selector, ro: ResourceOverride) -> None:
        now = datetime.datetime.now(datetime.timezone.utc)
        key = (namespace, kind, name)
        with self._lock:
            job = self._jobs.get(key)
            if job is None:
                job = self._jobs[key] = _Job(fire_at=now)
            # A change during a running job restarts its pod walk after the window
            # (pods still being observed keep their slot).
            job.fire_at = now + datetime.timedelta(seconds=self._debounce)
            job.queue = None
            job.annotations, job.selector = annotations, selector or job.selector
            job.cr_names.add(ro.name)
            job.markers[ro.name] = _cr_marker(ro)
        _log.info("[resize] scheduled in-place resize of %s/%s %s in %ds (trigger CR: %s/%s)",
                  namespace, kind, name, self._debounce, namespace, ro.name)

    # ── ticking ────────────────────────────────────────────────────────────

    _tick_interval = 1.0

    def _tick_loop(self) -> None:
        while not self._stop.wait(self._tick_interval):
            try:
                self.tick()
            except Exception:
                _log.exception("[resize] tick failed — will retry on the next tick")

    def tick(self, now: datetime.datetime | None = None) -> None:
        """One scheduling round: start due jobs, observe in-flight pods, patch
        the next pods within `maxConcurrent` / `podIntervalSeconds`."""
        now = now or datetime.datetime.now(datetime.timezone.utc)
        with self._lock:
            items = list(self._jobs.items())
        for key, job in items:
            for pod_name in list(job.in_flight):
                self._observe(key, job, pod_name, now)
            if job.queue is None:
                if job.fire_at > now:
                    continue
                if not self._start(key, job):
                    continue
            # Local reference: a CR event may reset `job.queue` from the watch thread.
            queue = job.queue
            while queue and len(job.in_flight) < self._max_concurrent:
                if job.last_patch_at is not None and now - job.last_patch_at < self._pod_interval:
                    break
                self._resize_pod(key, job, queue.pop(0), now)
            if job.queue is not None and not job.queue and not job.in_flight:
                self._finish(key, job)

    def drain(self, max_ticks: int = 50) -> None:
        """Run ticks with an advancing clock until every job is done (tests)."""
        now = datetime.datetime.now(datetime.timezone.utc)
        for _ in range(max_ticks):
            with self._lock:
                if not self._jobs:
                    return
            now = now + datetime.timedelta(seconds=max(self._debounce, 1) + 1)
            self.tick(now)

    def _start(self, key, job: _Job) -> bool:
        namespace, kind, name = key
        if not self._cache_is_current(namespace, job):
            job.stale_defers += 1
            if job.stale_defers >= _STALE_CACHE_DEFERS:
                _log.warning("[resize] %s/%s %s: CR cache still behind the apiserver after %d "
                             "checks — dropping this resize", namespace, kind, name, job.stale_defers)
                with self._lock:
                    self._jobs.pop(key, None)
            return False
        try:
            pods = self._core.list_namespaced_pod(
                namespace, label_selector=",".join(f"{k}={v}" for k, v in sorted(job.selector.items())))
        except Exception as exc:  # noqa: BLE001
            _log.warning("[resize] could not list pods of %s/%s %s: %s", namespace, kind, name, exc)
            _metrics.inc("resource_updater_webhook_inplace_resized_total", result="error")
            with self._lock:
                self._jobs.pop(key, None)
            return False
        names = []
        for p in getattr(pods, "items", None) or []:
            pd = _as_dict(p)
            meta = pd.get("metadata") or {}
            if not pod_owned_by(pd, kind, name):
                continue
            names.append(meta.get("name"))
        job.queue = sorted(names)
        return True

    def _cache_is_current(self, namespace: str, job: _Job) -> bool:
        """False while the apiserver holds a newer generation of a contributing CR
        than this replica's cache: resizing now could write an older value."""
        if self._custom is None or self._cr_get is None:
            return True
        for cr_name in sorted(job.cr_names):
            cached = self._cr_get(namespace, cr_name)
            if cached is None:
                continue
            try:
                live = self._custom.get_namespaced_custom_object(
                    CRD_GROUP, CRD_VERSION, namespace, CRD_PLURAL, cr_name)
            except Exception as exc:  # noqa: BLE001
                if getattr(exc, "status", None) == 404:
                    continue
                return False
            live_gen = int(((live or {}).get("metadata") or {}).get("generation") or 0)
            if live_gen > cached.generation:
                return False
        return True

    def _plan(self, pod: dict) -> ResizePlan:
        meta = pod.get("metadata") or {}
        overrides = self._lookup(meta.get("namespace") or "", meta.get("labels") or {})
        return plan_resize(pod, overrides, allow_limits=self._allow_limits,
                           allow_restart_container=self._allow_restart)

    def _resize_pod(self, key, job: _Job, pod_name: str, now: datetime.datetime) -> None:
        namespace = key[0]
        conflicted = False
        for _ in range(_CAS_ATTEMPTS):
            try:
                pod = _as_dict(self._core.read_namespaced_pod(pod_name, namespace))
            except Exception as exc:  # noqa: BLE001
                if getattr(exc, "status", None) != 404:
                    _log.warning("[resize] could not read pod %s/%s: %s", namespace, pod_name, exc)
                    _metrics.inc("resource_updater_webhook_inplace_resized_total", result="error")
                return
            meta = pod.get("metadata") or {}
            if meta.get("deletionTimestamp") or (pod.get("status") or {}).get("phase") != "Running":
                return
            if is_workload_skipped(meta.get("annotations") or {}):
                return
            plan = self._plan(pod)
            if plan.fallback_reason:
                self._skip(job, namespace, pod_name, plan)
                return
            if not plan.changes:
                # Already at the target: admitted after the change, or resized by
                # another replica whose PATCH beat ours (our 409).
                if conflicted:
                    _log.info("[resize] %s/%s was already resized for this change by another "
                              "replica — skipping", namespace, pod_name)
                    _metrics.inc("resource_updater_webhook_inplace_resized_total",
                                 result="deduplicated")
                return
            if plan.held_limits:
                _log.info("[resize] %s/%s: limit change of %s not applied in place "
                          "(webhook.inPlaceResize.limits=false); it applies at the next restart",
                          namespace, pod_name, ", ".join(sorted(plan.held_limits)))
            if self._dry_run:
                for c in sorted(plan.changes):
                    _log.info("[resize] DRY RUN: would resize %s/%s %s: %s",
                              namespace, pod_name, c, describe(plan, c))
                return
            try:
                self._core.patch_namespaced_pod_resize(
                    pod_name, namespace, plan.body(meta.get("resourceVersion")))
            except Exception as exc:  # noqa: BLE001
                status = getattr(exc, "status", None)
                if status == 409:
                    # Another replica (or the kubelet) wrote the pod: re-read, re-plan.
                    conflicted = True
                    continue
                if status == 404:
                    return
                _metrics.inc("resource_updater_webhook_inplace_resized_total", result="error")
                if status == 422:
                    _log.warning("[resize] %s/%s: the apiserver rejected the in-place resize: %s",
                                 namespace, pod_name, getattr(exc, "body", None) or exc)
                    self._mark_fallback(job, "rejected")
                else:
                    _log.warning("[resize] %s/%s: resize failed (status=%s): %s",
                                 namespace, pod_name, status, exc)
                return
            job.last_patch_at = now
            for c in sorted(plan.changes):
                _log.info("[resize] %s/%s %s: %s", namespace, pod_name, c, describe(plan, c))
            job.in_flight[pod_name] = (now + self._observe_timeout, tuple(sorted(plan.changes)))
            return
        else:
            _log.warning("[resize] %s/%s: gave up after %d conflicting writes",
                         namespace, pod_name, _CAS_ATTEMPTS)
            _metrics.inc("resource_updater_webhook_inplace_resized_total", result="error")
            return

    def _skip(self, job: _Job, namespace: str, pod_name: str, plan: ResizePlan) -> None:
        reason = plan.fallback_reason
        what = ", ".join(f"{c} ({r})" for c, r in plan.skipped)
        _log.info("[resize] %s/%s: not resized in place: %s", namespace, pod_name, what)
        _metrics.inc("resource_updater_webhook_inplace_resized_total", result="skipped")
        self._mark_fallback(job, reason)

    def _mark_fallback(self, job: _Job, reason: str) -> None:
        if job.fallback is None:
            job.fallback = reason
            _metrics.inc("resource_updater_webhook_inplace_fallback_total", reason=reason)

    def _observe(self, key, job: _Job, pod_name: str, now: datetime.datetime) -> None:
        namespace = key[0]
        deadline, containers = job.in_flight[pod_name]
        try:
            pod = _as_dict(self._core.read_namespaced_pod(pod_name, namespace))
        except Exception as exc:  # noqa: BLE001
            if getattr(exc, "status", None) == 404:
                job.in_flight.pop(pod_name, None)
                return
            pod = None
        result = None
        if pod is not None:
            state, message = resize_state(pod)
            if state == "infeasible":
                _log.warning("[resize] %s/%s: kubelet reports the resize Infeasible: %s",
                             namespace, pod_name, message or "(no message)")
                result = "infeasible"
                self._mark_fallback(job, "infeasible")
            elif state == "deferred":
                _log.info("[resize] %s/%s: resize Deferred by the kubelet (it retries): %s",
                          namespace, pod_name, message or "(no message)")
                result = "deferred"
            elif state == "error":
                _log.warning("[resize] %s/%s: resize actuation error: %s",
                             namespace, pod_name, message or "(no message)")
                result = "error"
            elif state == "none" and _actuated(pod, containers):
                result = "applied"
        if result is None and now >= deadline:
            result = "in_progress"
            _log.info("[resize] %s/%s: resize still in progress after %ss; no longer waiting",
                      namespace, pod_name, int(self._observe_timeout.total_seconds()))
        if result is not None:
            job.in_flight.pop(pod_name, None)
            _metrics.inc("resource_updater_webhook_inplace_resized_total", result=result)

    def _finish(self, key, job: _Job) -> None:
        with self._lock:
            if self._jobs.get(key) is job:
                del self._jobs[key]
        if job.fallback is None:
            return
        namespace, kind, name = key
        scheduled = False
        if self._rollout is not None:
            scheduled = self._rollout.fallback(namespace, kind, name, job.annotations,
                                               dict(job.markers), job.fallback)
        if not scheduled:
            _log.warning("[resize] %s/%s %s: some pods could not be resized in place (%s) and "
                         "autoRollout is not enabled for this workload; those pods keep their old "
                         "values until their next restart", namespace, kind, name, job.fallback)
