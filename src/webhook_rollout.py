"""
ResourceOverride → workload auto-rollout.

When a `ResourceOverride` is created or updated and resource values
actually changed, optionally restart the workloads it patches so the
running pods pick up the new spec without waiting for an unrelated
event (release, node drain, scale).

Same trick `kubectl rollout restart` uses: stamp
`kubectl.kubernetes.io/restartedAt: <RFC3339>` on the workload's
PodTemplate annotations. Kubelet sees the template hash change and
rolls the pods (respecting `maxUnavailable` / PDB).

Hierarchy of opt-in (first layer that explicitly sets the annotation
wins; otherwise fall through):

    Workload annotation `kube-resource-updater.autoRollout: "true|false"`
        ↓
    Namespace annotation (same key)
        ↓
    Release default (`webhook.autoRollout.defaultEnabled`, default false)

`webhook.autoRollout.enabled` only turns this trigger on (the machinery). A
workload that is not opted in is never restarted; each CR change that skips one
for that reason is logged once at INFO (`[auto-rollout] ... not enabled for
this workload`) and counted in
`resource_updater_webhook_rollout_skipped_not_opted_in_total`.

A debounce window coalesces rapid CR updates that target the same
workload — a multi-CR MR merge → 1 restart per affected workload, not N.

With more than one webhook replica every replica handles the same CR watch
event, so each would restart the same workload. They coordinate through the
workload itself, with no extra infrastructure: before stamping `restartedAt` a
replica reads the workload and PATCHes the annotation
`kube-resource-updater.io/rolled-for: <marker>` together with the restart,
guarded by the `resourceVersion` it read (optimistic concurrency). The marker is
a map `<CR uid>/<CR generation>[,...]`, one entry per CR that changed the
workload. The replica whose PATCH lands restarts the workload; the other gets
409 Conflict, re-reads and skips when the marker already covers every CR change
it holds (same uid, generation >= its own). A replica that lags behind therefore
never restarts for, or overwrites, an older generation, and a replica that saw
only a subset of the CRs is covered by a marker written for the full set. A later
CR change has a higher generation, so it restarts again (even when the resources
flip back to an earlier value). The winner merges its entries into the existing
marker (the last 16 CRs are kept).

Residual behaviour: if a replica fires for CR 1 alone before another has fired
for CRs 1 and 2, the second marker is not covered and the workload restarts once
more. The debounce window makes that rare (both replicas see both events within
milliseconds); the cost is one extra rollout, never a missed one.

Restarts fire only when a CR's resources differ from the last state the
webhook knew for it. The CR cache seeds that state from every (re)list, so
watch replays and reconnects do not restart anything on their own. Due
restarts are rate-limited: at most `max_concurrent` workload rollouts in
progress at once (a rollout counts until its controller reports it complete,
or `rollout_timeout_seconds`, or three status reads in a row fail), and at least `min_interval_seconds` between
two restarts. The rest stay queued — a sync that changes 50 CRs rolls the
workloads one after another, not all together.

In-place resize (`src/webhook_resize.py`, `webhook.inPlaceResize.enabled`) takes
precedence: a workload opted in to it is not restarted here on a CR change. The
resizer patches its running pods in place and calls `fallback()` only for a
change it cannot apply in place (Infeasible on the node, a QoS change, a
RestartContainer policy, ...). `fallback()` then schedules the normal restart,
still subject to this workload's autoRollout opt-in.

Skips when the spec didn't actually change. The CR cache passes the
old + new container payloads; we only fire when at least one
`requests` / `limits` field differs. Edits that only touch labels,
selectors or empty annotations are no-ops.

Skips, too, when the CR's values are already in effect on the workload's running
pods (with a CoreV1Api; None keeps the old behaviour). A CR seen for the first
time has no baseline, so on a fresh install every CR the first sync writes would
otherwise restart its workload, including those whose values the pods already run.
In effect means: every non-terminating pod (no deletionTimestamp, phase not
Succeeded / Failed) matched by the workload's `spec.selector.matchLabels` has
every container the CR names, and every `requests` / `limits` key the CR sets
equals the pod spec's value by quantity (`100m` == `0.1`); keys the CR does not
set are ignored, and a CR that spells `limits: {}` (remove limits) needs a pod
without limits. Pod status (allocatedResources, resize) is not read. Zero such
pods, a workload without matchLabels, or a failed pod listing (WARNING) count as
not in effect: the restart is scheduled as before. Logged at INFO and counted in
`resource_updater_webhook_rollout_skipped_already_in_effect_total`. Applies to
the CR-change path only, never to `fallback()`.
"""
from __future__ import annotations

import datetime
import hashlib
import threading
from dataclasses import dataclass, field
from collections.abc import Callable, Iterable

from kubernetes import client
from kubernetes.utils import parse_quantity

from src import log as _log_module
from src import metrics as _metrics
from src.overrides import is_auto_rollout_enabled
from src.webhook_cache import (
    ContainerOverride,
    NamespaceCache,
    ResourceOverride,
)

_log = _log_module.get(__name__)


@dataclass
class _PendingRestart:
    """One workload waiting for its debounced restart timer to fire.

    `attempt` tracks how many PATCH attempts have already failed for this
    workload. Bumped each time `_restart_workload` re-inserts after a
    transient ApiException; reset to 0 on success. Capped at
    `_PATCH_MAX_ATTEMPTS` — beyond that the entry is dropped and the
    rollout waits for the next CR event.
    """
    fire_at: datetime.datetime
    cr_names: set[str] = field(default_factory=set)
    attempt: int = 0
    # Marker `(uid, generation)` of the latest change per contributing CR (see
    # `_cr_marker`); what the workload is stamped with so replicas restart it once.
    markers: dict[str, tuple[str, int]] = field(default_factory=dict)


# Bounded retry on transient PATCH failure. Three retries with
# exponential backoff (30s, 60s, 120s) covers most transient PDB blocks
# and apiserver flakes without spinning forever on a permanent failure.
_PATCH_MAX_ATTEMPTS = 3
_PATCH_BACKOFF_BASE_S = 30

# Annotation on the workload (NOT its pod template, so it never rolls pods by
# itself) recording the change a restart was issued for.
ROLLED_FOR_ANNOTATION = "kube-resource-updater.io/rolled-for"
# CR entries kept in the marker annotation (a workload is covered by one or two CRs;
# the cap bounds the annotation when CRs are recreated, each with a new uid).
_MARKER_MAX_ENTRIES = 16
# Read + resourceVersion-guarded PATCH rounds before giving up on one restart
# attempt. A conflict is either the other replica winning (the re-read then
# shows its marker) or an unrelated write (a controller's status update); both
# resolve within a round or two.
_CAS_ATTEMPTS = 5

# kind -> (read method, patch method) on AppsV1Api.
_WORKLOAD_API = {
    "Deployment": ("read_namespaced_deployment", "patch_namespaced_deployment"),
    "StatefulSet": ("read_namespaced_stateful_set", "patch_namespaced_stateful_set"),
    "DaemonSet": ("read_namespaced_daemon_set", "patch_namespaced_daemon_set"),
}

# A rollout whose status cannot be read this many ticks in a row stops
# counting against maxConcurrent — the queue must not stall on a workload the
# webhook can no longer observe.
_READ_ERRORS_BEFORE_RELEASE = 3


class RolloutTrigger:
    """Watches CR ADD/MODIFY events and restarts the matching workloads.

    Public surface:
      handle_event(event_type, ro, old_ro)  — invoked from the CR cache.
                                               event_type in {"ADDED",
                                               "MODIFIED"}; old_ro is
                                               None on ADD.
      start()                                — spawn the debounce timer
                                               daemon. Idempotent.
      stop()                                 — signal the daemon to exit.
    """

    def __init__(
        self,
        apps_api: client.AppsV1Api,
        ns_cache: NamespaceCache,
        helm_default_enabled: bool,
        debounce_seconds: int = 30,
        max_concurrent: int = 1,
        min_interval_seconds: int = 0,
        rollout_timeout_seconds: int = 600,
        dry_run: bool = False,
        in_place_enabled: "Callable[[dict, dict], bool] | None" = None,
        workload_lister: "Callable[[ResourceOverride], list[tuple]] | None" = None,
        core_api: "client.CoreV1Api | None" = None,
    ):
        self._apps = apps_api
        # Lists the workload's pods to skip a restart whose CR values they already
        # run. None = no check, every CR change restarts as before.
        self._core = core_api
        # `(ns_annotations, workload_annotations) -> bool`: True when the
        # in-place resizer owns this workload's CR changes (it calls
        # `fallback()` when it cannot resize). None = in-place resize off,
        # every opted-in workload is restarted as before.
        self._in_place_enabled = in_place_enabled
        # `ro -> [(kind, name, annotations[, selector])]` (selector: the workload's
        # `spec.selector.matchLabels`, None when unknown). With in-place resize on, the
        # resizer's listing of the same CR event, so both decide on the same
        # workloads (a workload the resizer owns is never skipped here on the
        # strength of a listing the resizer did not see). None = list here.
        self._workload_lister = workload_lister
        # config.dryRun: log the restarts that would happen, perform none.
        self._dry_run = dry_run
        self._ns_cache = ns_cache
        self._helm_default = helm_default_enabled
        self._debounce = max(1, debounce_seconds)
        # 0 (or negative) = unlimited, the pre-limit behaviour.
        self._max_concurrent = max(0, int(max_concurrent))
        self._min_interval = datetime.timedelta(seconds=max(0, int(min_interval_seconds)))
        self._rollout_timeout = datetime.timedelta(seconds=max(1, int(rollout_timeout_seconds)))
        # Workloads restarted whose rollout has not completed yet → PATCH time.
        self._in_flight: dict[tuple[str, str, str], datetime.datetime] = {}
        # Consecutive rollout-status read errors per in-flight workload; the
        # slot is released after `_READ_ERRORS_BEFORE_RELEASE` in a row.
        self._read_errors: dict[tuple[str, str, str], int] = {}
        self._last_fire_at: datetime.datetime | None = None
        # Last-known resources per CR `(namespace, name)` — the baseline that
        # decides whether an event is a real change or a replay.
        self._known: dict[tuple[str, str], tuple] = {}
        self._pending: dict[tuple[str, str, str], _PendingRestart] = {}
        # (namespace, kind, workload, CR name) -> CR marker last reported as
        # "not opted in": the INFO line and the counter fire once per CR
        # generation, not once per event or per replay.
        self._not_opted_in_reported: dict[tuple[str, str, str, str], tuple[str, int]] = {}
        # Key is (namespace, target_kind, target_name) — kind ("Deployment"
        # / "StatefulSet" / "DaemonSet") matters because workloads of
        # different kinds can share a name in the same namespace.
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------------ #
    # Lifecycle                                                            #
    # ------------------------------------------------------------------ #

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._tick_loop, name="webhook-rollout-trigger", daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=self._debounce + 5)

    # ------------------------------------------------------------------ #
    # CR event entrypoint                                                  #
    # ------------------------------------------------------------------ #

    def seed(self, overrides: Iterable[ResourceOverride]) -> None:
        """Record the resources of every listed CR as last-known state.

        Called by the CR cache after each (re)list. Seeding never restarts:
        a CR seen for the first time in a list is what pods were already
        admitted with (or will be, at their next admission).
        """
        with self._lock:
            for ro in overrides:
                self._known[(ro.namespace, ro.name)] = _resources_signature(ro)

    def handle_event(
        self,
        event_type: str,
        ro: ResourceOverride,
        old_ro: ResourceOverride | None,
    ) -> None:
        """Decide whether to schedule a workload restart for this CR event.

        Skips silently when:
          - event isn't ADDED/MODIFIED (DELETED cancels pending entries);
          - neither the resource values nor the selector changed vs the
            previous cached version (same container set + same
            requests/limits + same matchLabels);
          - the namespace is not selected by the namespace policy;
          - selector matches no workload in the namespace;
          - the resolved hierarchy says auto-rollout is off for the
            target workload (INFO once per CR generation);
          - the CR's values are already in effect on every running pod of
            the workload (INFO, see `cr_in_effect`; needs a CoreV1Api).

        On DELETED: removes every pending entry whose cr_names set contains
        ro.name in ro.namespace.  A workload entry whose last contributing CR
        was deleted has its restart cancelled to prevent a spurious rolling
        restart after the operator removes the ResourceOverride.

        Logs a warning and skips on apiserver errors during the workload
        lookup — the rollout is best-effort, the next event will retry.
        """
        key = (ro.namespace, ro.name)
        if event_type == "DELETED":
            with self._lock:
                self._known.pop(key, None)
                for k in [k for k in self._not_opted_in_reported
                          if k[0] == ro.namespace and k[3] == ro.name]:
                    del self._not_opted_in_reported[k]
            self._cancel_pending_for_cr(ro.namespace, ro.name)
            return

        if event_type not in ("ADDED", "MODIFIED"):
            return

        # No-op guard, for ADDED and MODIFIED alike: compare against the
        # cached previous version when the cache has one, else against the
        # last state this trigger saw (seeded from the initial list). A watch
        # replay (ADDED for an object already cached, a duplicate MODIFIED)
        # carries the same resources and is dropped here. Only a CR never
        # seen before has no baseline and is always a candidate.
        signature = _resources_signature(ro)
        with self._lock:
            baseline = _resources_signature(old_ro) if old_ro is not None else self._known.get(key)
            self._known[key] = signature
        if baseline is not None and baseline == signature:
            _log.debug(
                "[rollout] %s/%s: resources and selector unchanged vs last-known state, skip",
                ro.namespace, ro.name,
            )
            return

        # Same namespace policy the admission path uses: a CR left in a namespace
        # the policy does not (or no longer) select must not restart workloads.
        if not self._ns_cache.is_enabled(ro.namespace):
            _log.debug(
                "[rollout] %s/%s: namespace not selected by the namespace policy, skip",
                ro.namespace, ro.name,
            )
            return

        try:
            workloads = (self._workload_lister(ro) if self._workload_lister is not None
                         else self._workloads_matching(ro))
        except Exception as exc:  # noqa: BLE001 — ApiException and transport errors alike
            _log.warning(
                "[rollout] failed to list workloads in %s: %s — skipping rollout for %s",
                ro.namespace, exc, ro.name,
            )
            return

        if not workloads:
            _log.debug(
                "[rollout] %s/%s: selector matched no Deployment / StatefulSet / DaemonSet",
                ro.namespace, ro.name,
            )
            return

        ns_annotations = self._ns_cache.annotations(ro.namespace)
        for kind, name, workload_annotations, *rest in workloads:
            if self._in_place_enabled is not None and self._in_place_enabled(
                    ns_annotations, workload_annotations):
                _log.debug(
                    "[rollout] %s/%s %s: in-place resize is enabled for this workload; "
                    "restart only on its fallback", ro.namespace, kind, name,
                )
                continue
            if not is_auto_rollout_enabled(self._helm_default, ns_annotations, workload_annotations):
                self._report_not_opted_in(ro, kind, name)
                continue
            running = self._in_effect_pods(ro, kind, name, rest[0] if rest else None)
            if running is not None:
                self._skip_in_effect(ro, kind, name, running)
                continue
            if self._dry_run:
                _log.info(
                    "[rollout] DRY RUN: would restart %s %s/%s (ResourceOverride %s changed)",
                    kind, ro.namespace, name, ro.name,
                )
                continue
            self._schedule(ro.namespace, kind, name, ro.name, _cr_marker(ro))

    def fallback(
        self,
        namespace: str,
        kind: str,
        name: str,
        workload_annotations: dict[str, str],
        cr_markers: "dict[str, tuple[str, int]]",
        reason: str,
    ) -> bool:
        """Restart a workload the in-place resizer could not bring in line.

        Same opt-in as a CR change (workload > namespace > defaultEnabled), same
        debounce, rate limit and replica dedupe (`rolled-for` marker). Returns
        True when a restart was scheduled, False when autoRollout is not enabled
        for the workload (the caller logs the WARNING)."""
        ns_annotations = self._ns_cache.annotations(namespace)
        if not is_auto_rollout_enabled(self._helm_default, ns_annotations, workload_annotations):
            return False
        if self._dry_run:
            _log.info("[rollout] DRY RUN: would restart %s %s/%s (in-place resize fallback: %s)",
                      kind, namespace, name, reason)
            return True
        for cr_name, marker in sorted(cr_markers.items()):
            self._schedule(namespace, kind, name, cr_name, marker)
        _log.info("[rollout] %s %s/%s: restart scheduled as in-place resize fallback (%s)",
                  kind, namespace, name, reason)
        return True

    def _in_effect_pods(self, ro: ResourceOverride, kind: str, name: str,
                        selector: "dict[str, str] | None") -> int | None:
        """Number of running pods of the workload, when the CR's values are already
        in effect on every one of them; None when a restart is due (or the check is
        off, the selector unknown, no pod runs, or listing the pods failed)."""
        if self._core is None or not selector:
            return None
        try:
            pods = self._core.list_namespaced_pod(
                ro.namespace, label_selector=",".join(f"{k}={v}" for k, v in sorted(selector.items())))
            return cr_in_effect(ro, getattr(pods, "items", None) or [])
        except Exception as exc:  # noqa: BLE001 — ApiException, transport errors, odd shapes
            _log.warning(
                "[rollout] %s %s/%s: could not list pods to check whether ResourceOverride %s is "
                "already in effect (%s) — restarting as usual", kind, ro.namespace, name, ro.name, exc,
            )
            return None

    def _skip_in_effect(self, ro: ResourceOverride, kind: str, name: str, running: int) -> None:
        """The pods already run this CR's values: no restart for this change. A
        restart still pending for an earlier change of the same CR is withdrawn
        (its values are superseded); one other CRs contributed to stays."""
        _metrics.inc("resource_updater_webhook_rollout_skipped_already_in_effect_total", kind=kind)
        if self._dry_run:
            _log.info(
                "[rollout] DRY RUN: would skip %s %s/%s: ResourceOverride %s already in effect on "
                "all %d running pods, no restart", kind, ro.namespace, name, ro.name, running,
            )
            return
        key = (ro.namespace, kind, name)
        with self._lock:
            entry = self._pending.get(key)
            if entry is not None:
                entry.cr_names.discard(ro.name)
                entry.markers.pop(ro.name, None)
                if not entry.cr_names:
                    del self._pending[key]
        _log.info(
            "[rollout] %s %s/%s: ResourceOverride %s already in effect on all %d running pods, "
            "no restart", kind, ro.namespace, name, ro.name, running,
        )

    def _report_not_opted_in(self, ro: ResourceOverride, kind: str, name: str) -> None:
        """The CR changed, the machinery is on, and this workload is not opted
        in: say so once per CR generation. Without it the change is silent and
        pods keep the old values until some unrelated restart."""
        marker = _cr_marker(ro)
        report_key = (ro.namespace, kind, name, ro.name)
        with self._lock:
            if self._not_opted_in_reported.get(report_key) == marker:
                return
            self._not_opted_in_reported[report_key] = marker
        _log.info(
            "[auto-rollout] %s/%s/%s: override changed but auto-rollout is not enabled "
            "for this workload (annotate Namespace or workload with "
            "kube-resource-updater.autoRollout: \"true\"); pods pick up new values on next restart",
            ro.namespace, kind, name,
        )
        _metrics.inc("resource_updater_webhook_rollout_skipped_not_opted_in_total", kind=kind)

    # ------------------------------------------------------------------ #
    # Internal: workload lookup                                            #
    # ------------------------------------------------------------------ #

    def _workloads_matching(
        self, ro: ResourceOverride,
    ) -> list[tuple[str, str, dict[str, str], "dict[str, str] | None"]]:
        """Return (kind, name, annotations, selector) tuples for every Deployment,
        StatefulSet, or DaemonSet in the CR's namespace whose pod template
        labels include every key/value of `ro.selector_match_labels`.

        We list rather than label-select on the apiserver because the CR's
        selector matches POD labels (set on the PodTemplate), and the
        cluster-side label selector on `Deployment.spec.template.metadata.labels`
        doesn't work as a server-side filter. Listing the whole namespace is
        cheap (≤ a few dozen workloads per namespace in practice).
        """
        return [(kind, item.metadata.name,
                 dict((item.metadata.annotations if item.metadata else None) or {}),
                 workload_selector(item))
                for kind, item in workload_objects_matching(self._apps, ro)]

    # ------------------------------------------------------------------ #
    # Internal: debounce + apply                                           #
    # ------------------------------------------------------------------ #

    def _schedule(self, namespace: str, kind: str, name: str, cr_name: str,
                  marker: "tuple[str, int] | None" = None) -> None:
        """Bump the debounce timer for (namespace, kind, name).

        Multiple events landing inside a single window collapse into one
        restart fired `debounce_seconds` after the LAST event — the
        common multi-CR-merge case results in one rolling restart per
        affected workload.
        """
        now = datetime.datetime.now(datetime.timezone.utc)
        fire_at = now + datetime.timedelta(seconds=self._debounce)
        key = (namespace, kind, name)
        with self._lock:
            entry = self._pending.get(key)
            if entry is None:
                entry = _PendingRestart(fire_at=fire_at)
                self._pending[key] = entry
            else:
                entry.fire_at = fire_at  # extend the window
            entry.cr_names.add(cr_name)
            if marker is not None:
                entry.markers[cr_name] = marker
        _log.info(
            "[rollout] scheduled restart of %s/%s %s in %ds (trigger CR: %s/%s)",
            namespace, kind, name, self._debounce, namespace, cr_name,
        )

    def _cancel_pending_for_cr(self, namespace: str, cr_name: str) -> None:
        """Remove pending restarts that were triggered solely by the deleted CR.

        Called on DELETED events.  Iterates over self._pending and removes
        cr_name from every entry's cr_names set that belongs to the same
        namespace.  An entry whose cr_names set becomes empty after removal
        is dropped entirely — there are no remaining CRs that contributed to
        this restart, so firing it would be a spurious rollout.

        Entries that still have other contributing CR names are left in place;
        their timers continue normally.
        """
        with self._lock:
            to_drop = []
            for key, entry in self._pending.items():
                key_ns = key[0]
                if key_ns != namespace:
                    continue
                entry.cr_names.discard(cr_name)
                entry.markers.pop(cr_name, None)
                if not entry.cr_names:
                    to_drop.append(key)
                    _log.info(
                        "[rollout] cancelled pending restart of %s/%s %s "
                        "— triggering CR %s/%s was deleted",
                        key_ns, key[1], key[2], namespace, cr_name,
                    )
            for key in to_drop:
                del self._pending[key]

    # Seconds between ticks; fire_at granularity is ~1s, no need to spin.
    _tick_interval = 1.0

    def _tick_loop(self) -> None:
        # One failing tick (connection error, unexpected API shape) must not
        # kill the daemon thread: it would die silently and no workload would
        # ever be restarted again until the pod restarts.
        while not self._stop.wait(self._tick_interval):
            try:
                self._fire_due()
            except Exception:
                _log.exception("[rollout] tick failed — will retry on the next tick")
        # Drain remaining timers on shutdown.
        try:
            self._fire_due(force=True)
        except Exception:
            _log.exception("[rollout] shutdown drain failed")

    def _fire_due(self, *, force: bool = False) -> None:
        """Restart due workloads within the concurrency / interval budget.

        `force` (shutdown drain, tests) fires every pending entry regardless
        of timers and limits.
        """
        now = datetime.datetime.now(datetime.timezone.utc)
        budget = None if force else self._restart_budget(now)
        with self._lock:
            due = sorted(
                ((k, e) for k, e in self._pending.items() if force or e.fire_at <= now),
                key=lambda kv: kv[1].fire_at,
            )
            ready = due if budget is None else due[:budget]
            for key, _entry in ready:
                del self._pending[key]
            queued = len(due) - len(ready)
        if queued:
            _log.debug("[rollout] %d due restart(s) queued (in progress: %d, max %d)",
                       queued, len(self._in_flight), self._max_concurrent)
        for key, entry in ready:
            self._restart_workload(key, entry)

    def _restart_budget(self, now: datetime.datetime) -> int | None:
        """How many restarts may fire now; None = unlimited."""
        if self._min_interval and self._last_fire_at is not None \
                and now - self._last_fire_at < self._min_interval:
            return 0
        budget: int | None = None
        if self._max_concurrent:
            self._refresh_in_flight(now)
            budget = max(0, self._max_concurrent - len(self._in_flight))
        if self._min_interval:
            budget = 1 if budget is None else min(budget, 1)
        return budget

    def _refresh_in_flight(self, now: datetime.datetime) -> None:
        """Drop in-flight rollouts that completed, vanished or timed out."""
        for key, started in list(self._in_flight.items()):
            if now - started >= self._rollout_timeout:
                _log.warning("[rollout] %s/%s %s did not finish rolling out within %ss — "
                             "no longer counted against maxConcurrent",
                             key[0], key[1], key[2], int(self._rollout_timeout.total_seconds()))
                _metrics.inc("resource_updater_webhook_rollout_timeouts_total")
                self._release(key)
                continue
            try:
                done = self._rollout_complete(*key)
                self._read_errors.pop(key, None)
            except Exception as exc:  # noqa: BLE001 — ApiException, connection errors, odd shapes
                if getattr(exc, "status", None) == 404:
                    done = True
                else:
                    n = self._read_errors.get(key, 0) + 1
                    self._read_errors[key] = n
                    _log.warning("[rollout] could not read rollout status of %s/%s %s "
                                 "(%d/%d): %s", key[0], key[1], key[2], n,
                                 _READ_ERRORS_BEFORE_RELEASE, exc)
                    done = n >= _READ_ERRORS_BEFORE_RELEASE
                    if done:
                        _metrics.inc("resource_updater_webhook_rollout_errors_total",
                                     reason="status_read_errors")
                        _log.warning("[rollout] releasing the maxConcurrent slot of %s/%s %s "
                                     "after %d consecutive status read errors",
                                     key[0], key[1], key[2], n)
            if done:
                self._release(key)

    def stats(self) -> tuple[int, int]:
        """`(restarts waiting, restarts in flight)` — for metrics."""
        with self._lock:
            return len(self._pending), len(self._in_flight)

    def _release(self, key: tuple[str, str, str]) -> None:
        self._in_flight.pop(key, None)
        self._read_errors.pop(key, None)

    def _rollout_complete(self, namespace: str, kind: str, name: str) -> bool:
        """True when the workload's controller reports the rollout finished."""
        if kind == "Deployment":
            obj = self._apps.read_namespaced_deployment(name, namespace)
        elif kind == "StatefulSet":
            obj = self._apps.read_namespaced_stateful_set(name, namespace)
        elif kind == "DaemonSet":
            obj = self._apps.read_namespaced_daemon_set(name, namespace)
        else:
            return True
        st = getattr(obj, "status", None)
        if st is None:
            return False  # controller has not reported yet
        meta = getattr(obj, "metadata", None)
        if (st.observed_generation or 0) < ((meta.generation if meta else 0) or 0):
            return False
        if kind == "DaemonSet":
            want = st.desired_number_scheduled or 0
            return (st.updated_number_scheduled or 0) >= want and (st.number_available or 0) >= want
        spec = getattr(obj, "spec", None)
        want = spec.replicas if spec is not None and spec.replicas is not None else 1
        ready = st.available_replicas if kind == "Deployment" else st.ready_replicas
        return (st.updated_replicas or 0) >= want and (ready or 0) >= want

    def _restart_workload(
        self, key: tuple[str, str, str], entry: _PendingRestart,
    ) -> None:
        """Patch the workload's PodTemplate annotations with restartedAt.

        Mirrors what `kubectl rollout restart` does. Kubelet diffs the
        template, sees the annotation map changed, treats it as a new
        revision and rolls. PDB / maxUnavailable are honoured by the
        Deployment / StatefulSet controllers — we don't need any extra
        guards here.

        Across webhook replicas exactly one restart is issued per CR change:
        see `_stamp_and_restart` (marker annotation + resourceVersion guard).

        Retry policy on ApiException:
          - 404 (workload deleted between schedule and fire): drop entry.
          - any other status: re-insert with exponential backoff up to
            `_PATCH_MAX_ATTEMPTS` retries, then give up. Without this,
            pre-fix a single PDB-blocked PATCH silently dropped the
            rollout — pods kept stale resources until the operator made
            another CR change.
        """
        namespace, kind, name = key
        cr_names = entry.cr_names
        if kind not in _WORKLOAD_API:
            _log.warning("[rollout] unsupported workload kind %s for %s/%s",
                         kind, namespace, name)
            return
        marker = _workload_marker(entry.markers)
        try:
            issued = self._stamp_and_restart(kind, namespace, name, marker)
        except Exception as exc:  # noqa: BLE001 — ApiException and transport errors alike
            status = getattr(exc, "status", None)
            if status == 404:
                # Workload deleted between schedule and PATCH. Drop the
                # entry — there is nothing to roll.
                _log.info(
                    "[rollout] %s %s/%s not found at PATCH time — dropping pending restart",
                    kind, namespace, name,
                )
                return
            entry.attempt += 1
            _metrics.inc("resource_updater_webhook_rollout_errors_total", reason="restart_failed")
            if entry.attempt >= _PATCH_MAX_ATTEMPTS:
                _log.warning(
                    "[rollout] PATCH %s %s/%s gave up after %d attempts (last: %s) — "
                    "pod restart not applied; next CR event will re-schedule",
                    kind, namespace, name, entry.attempt, exc,
                )
                return
            backoff = _PATCH_BACKOFF_BASE_S * (2 ** (entry.attempt - 1))
            next_fire = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=backoff)
            _log.warning(
                "[rollout] PATCH %s %s/%s failed (attempt %d/%d, status=%s): %s — "
                "retrying in %ds",
                kind, namespace, name, entry.attempt, _PATCH_MAX_ATTEMPTS,
                status, exc, backoff,
            )
            entry.fire_at = next_fire
            with self._lock:
                # Merge with whatever may have landed for the same key
                # during the failed PATCH. Take the LATER fire_at so a
                # fresh CR event extending the debounce window still wins.
                existing = self._pending.get(key)
                if existing is not None:
                    existing.cr_names |= entry.cr_names
                    existing.markers = {**entry.markers, **existing.markers}
                    existing.fire_at = max(existing.fire_at, entry.fire_at)
                    existing.attempt = max(existing.attempt, entry.attempt)
                else:
                    self._pending[key] = entry
            return
        # Success — clear attempt counter (defensive; entry was already
        # removed from _pending in _fire_due, but if a concurrent re-add
        # raced in we want the new entry to start fresh).
        entry.attempt = 0
        now = datetime.datetime.now(datetime.timezone.utc)
        self._last_fire_at = now
        # Restarted here or by another replica, the rollout is in progress: it
        # counts against maxConcurrent / minIntervalSeconds either way.
        self._in_flight[key] = now
        if issued:
            _metrics.inc("resource_updater_webhook_rollout_restarts_total", kind=kind)
            _log.info(
                "[rollout] restarted %s %s/%s (CRs: %s)",
                kind, namespace, name, ", ".join(sorted(cr_names)),
            )
        else:
            _metrics.inc("resource_updater_webhook_rollout_deduplicated_total", kind=kind)
            _log.info(
                "[rollout] %s %s/%s was already restarted for this change by another "
                "replica — skipping (CRs: %s)",
                kind, namespace, name, ", ".join(sorted(cr_names)),
            )

    def _stamp_and_restart(self, kind: str, namespace: str, name: str,
                           marker: "dict[str, int]") -> bool:
        """Restart the workload unless a replica already did for `marker`.

        Compare-and-swap on the workload: read it, return False when its
        `rolled-for` annotation already covers `marker` (every CR at that
        generation or newer), else PATCH the merged marker and `restartedAt` in
        one request carrying the `resourceVersion` just read.
        The apiserver rejects that PATCH with 409 when the object changed since —
        another replica won the race, or a controller wrote status — so loop:
        the re-read shows the winner's marker (return False) or a fresh version
        to retry on. True means this replica issued the restart.
        """
        read_name, patch_name = _WORKLOAD_API[kind]
        read, patch = getattr(self._apps, read_name), getattr(self._apps, patch_name)
        last: Exception | None = None
        for _ in range(_CAS_ATTEMPTS):
            obj = read(name, namespace)
            meta = getattr(obj, "metadata", None)
            annotations = (getattr(meta, "annotations", None) or {}) if meta is not None else {}
            existing = _parse_marker(annotations.get(ROLLED_FOR_ANNOTATION))
            if marker and _covers(existing, marker):
                return False
            metadata: dict = {}
            if marker:
                metadata["annotations"] = {
                    ROLLED_FOR_ANNOTATION: _format_marker(_merge_marker(existing, marker))}
            version = getattr(meta, "resource_version", None) if meta is not None else None
            if version:
                metadata["resourceVersion"] = version
            body = {
                "spec": {
                    "template": {
                        "metadata": {
                            "annotations": {
                                "kubectl.kubernetes.io/restartedAt":
                                    datetime.datetime.now(datetime.timezone.utc)
                                        .isoformat().replace("+00:00", "Z"),
                            },
                        },
                    },
                },
            }
            if metadata:
                body["metadata"] = metadata
            try:
                patch(name, namespace, body)
                return True
            except Exception as exc:  # noqa: BLE001
                if getattr(exc, "status", None) != 409:
                    raise
                last = exc
        assert last is not None
        raise last


# --------------------------------------------------------------------------- #
# Helpers                                                                      #
# --------------------------------------------------------------------------- #

def workload_objects_matching(apps: client.AppsV1Api, ro: ResourceOverride) -> list[tuple[str, object]]:
    """`(kind, object)` for every Deployment, StatefulSet and DaemonSet in the CR's
    namespace whose pod template labels satisfy the CR's selector. Shared by the
    rollout trigger and the in-place resizer so both act on the same workloads."""
    deps = apps.list_namespaced_deployment(ro.namespace).items
    sts = apps.list_namespaced_stateful_set(ro.namespace).items
    dss = apps.list_namespaced_daemon_set(ro.namespace).items
    out: list[tuple[str, object]] = []
    for kind, items in (("Deployment", deps), ("StatefulSet", sts), ("DaemonSet", dss)):
        for item in items:
            tmpl = (item.spec.template if item.spec else None)
            tmpl_meta = (tmpl.metadata if tmpl else None)
            tmpl_labels = (tmpl_meta.labels if tmpl_meta else None) or {}
            if _labels_match(ro.selector_match_labels, tmpl_labels):
                out.append((kind, item))
    return out


def workload_selector(obj) -> "dict[str, str] | None":
    """The workload's `spec.selector.matchLabels`, or None when it has none (a
    selector made of matchExpressions only, or an object of another shape): the
    pods cannot be listed by it, so the in-effect check does not run."""
    sel = getattr(getattr(getattr(obj, "spec", None), "selector", None), "match_labels", None)
    if not isinstance(sel, dict) or not sel:
        return None
    if not all(isinstance(k, str) and isinstance(v, str) for k, v in sel.items()):
        return None
    return dict(sel)


def _as_dict(obj) -> dict:
    if isinstance(obj, dict):
        return obj
    return client.ApiClient().sanitize_for_serialization(obj)


def _same_quantity(want, have) -> bool:
    """Two resource quantities by value (`100m` == `0.1`, `1Gi` == `1024Mi`); the
    raw strings when either does not parse. A missing value never matches."""
    if want is None or have is None:
        return False
    try:
        return parse_quantity(str(want)) == parse_quantity(str(have))
    except (ValueError, ArithmeticError):
        return str(want) == str(have)


def _in_effect_on_pod(ro: ResourceOverride, pod: dict) -> bool:
    """True when every container the CR names runs, in this pod's spec, every
    `requests` / `limits` value the CR sets (keys the CR does not set are ignored;
    `limits: {}` spelled out needs a container without limits)."""
    containers = {c.get("name"): c for c in ((pod.get("spec") or {}).get("containers") or [])}
    for co in ro.containers:
        c = containers.get(co.name)
        if c is None:
            return False
        res = c.get("resources") or {}
        for field_name, want in (("requests", co.requests), ("limits", co.limits)):
            have = res.get(field_name) or {}
            if any(not _same_quantity(v, have.get(k)) for k, v in (want or {}).items()):
                return False
        if co.limits_set and not co.limits and res.get("limits"):
            return False
    return True


def cr_in_effect(ro: ResourceOverride, pods: Iterable) -> int | None:
    """Number of running pods when the CR is in effect on all of them, else None.

    Running = not terminating (no deletionTimestamp) and phase not Succeeded /
    Failed. Zero running pods is None: nothing proves the values are in effect,
    so the restart is scheduled as it was before this check existed."""
    running = 0
    for p in pods:
        pd = _as_dict(p)
        if (pd.get("metadata") or {}).get("deletionTimestamp"):
            continue
        if (pd.get("status") or {}).get("phase") in ("Succeeded", "Failed"):
            continue
        if not _in_effect_on_pod(ro, pd):
            return None
        running += 1
    return running or None


def _labels_match(selector: dict[str, str], labels: dict[str, str]) -> bool:
    """Standard matchLabels semantics: every (k, v) in the selector must
    appear unchanged in the labels dict. Empty selector returns False so
    a malformed CR doesn't match every workload in the cluster — same
    rule the cache enforces (see _parse() in src/webhook_cache.py).
    """
    if not selector:
        return False
    for k, v in selector.items():
        if labels.get(k) != v:
            return False
    return True


def _cr_marker(ro: ResourceOverride) -> tuple[str, int]:
    """`(uid, generation)` of this revision of the CR: the same pair on every
    replica for the same change, a higher generation for the next. A CR the cache
    parsed without a uid (hand-built objects, tests) falls back to a hash of its
    resources with generation 0."""
    if ro.uid:
        return ro.uid, ro.generation
    return "sig-" + hashlib.sha256(repr(_resources_signature(ro)).encode()).hexdigest()[:16], 0


def _workload_marker(markers: dict[str, tuple[str, int]]) -> dict[str, int]:
    """The CR changes a workload restart covers: highest generation per uid."""
    out: dict[str, int] = {}
    for uid, gen in markers.values():
        if uid:
            out[uid] = max(gen, out.get(uid, gen))
    return dict(sorted(out.items()))


def _parse_marker(value: str | None) -> dict[str, int]:
    """`u1/3,u2/2` -> {u1: 3, u2: 2}; anything unparseable is ignored."""
    out: dict[str, int] = {}
    for part in (value or "").split(","):
        uid, sep, gen = part.strip().rpartition("/")
        if sep and uid and gen.isdigit():
            out[uid] = int(gen)
    return out


def _format_marker(marker: dict[str, int]) -> str:
    return ",".join(f"{uid}/{gen}" for uid, gen in marker.items())


def _covers(existing: dict[str, int], ours: dict[str, int]) -> bool:
    """True when the workload was already restarted for every change in `ours`."""
    return all(existing.get(uid, -1) >= gen for uid, gen in ours.items())


def _merge_marker(existing: dict[str, int], ours: dict[str, int]) -> dict[str, int]:
    """`existing` with `ours` folded in (highest generation per uid, the entries
    just written last), bounded to the newest `_MARKER_MAX_ENTRIES`."""
    merged = dict(existing)
    for uid, gen in ours.items():
        merged[uid] = max(gen, merged.pop(uid, gen))
    return dict(list(merged.items())[-_MARKER_MAX_ENTRIES:])


def _resources_signature(ro: ResourceOverride) -> tuple:
    """Order-independent, hashable view of what a CR does to pods: its per-container
    resources AND its selector. A selector change with the same resources still changes
    which pods get them (a CR whose selector matched no pod, corrected to the labels the
    pods carry, has never been applied), so it restarts like a resource change."""
    return (
        tuple(sorted(
            (c.name, tuple(sorted(c.requests.items())), tuple(sorted(c.limits.items())))
            for c in ro.containers
        )),
        tuple(sorted((getattr(ro, "selector_match_labels", None) or {}).items())),
    )


def _resources_changed(old: ResourceOverride, new: ResourceOverride) -> bool:
    """True if any container's `requests` or `limits` differ between old and new.

    Normalises by container name so reordering is a no-op. Containers
    present in only one side counts as changed (an added / removed
    container materially affects the resulting pod spec).
    """
    def _index(containers: Iterable[ContainerOverride]) -> dict[str, ContainerOverride]:
        return {c.name: c for c in containers}

    a, b = _index(old.containers), _index(new.containers)
    if set(a) != set(b):
        return True
    for name in a:
        if a[name].requests != b[name].requests or a[name].limits != b[name].limits:
            return True
    return False
