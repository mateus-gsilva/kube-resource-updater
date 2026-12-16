"""
ResourceOverride → autoscaler re-admission.

The admission handler (`/mutate-hpa`, `src/webhook_hpa.py`) writes the CR's
`spec.hpa` targets onto an autoscaler only while the apiserver admits that
object: on its CREATE or UPDATE. A CR change alone therefore never reached the
live autoscaler — its targets stayed at the old values until some unrelated
write (a GitOps sync, `kubectl apply`).

This trigger closes that gap the way `src/webhook_rollout.py` does for pods.
When a CR with `spec.hpa` is added or modified (and for every cached CR after
each list, so drift that predates the process is repaired too) it reads the
autoscaler the CR names and, when admission would rewrite a target on it,
*touches* it: a metadata-only PATCH of the annotation

    kube-resource-updater.io/hpa-readmitted-for: <CR uid>/<CR generation>

The apiserver then re-admits the object through the webhook's own
`autoscalers.kube-resource-updater.io` entry (it matches UPDATE), and the
admission handler applies the targets. The touch never writes `spec`: admission
stays the single writer of targets.

"Needed" is decided by the admission code itself (`target_changes`): an object
the handler would answer with an empty patch — every target equal, the skip
annotation, an owner reference, a metric the CR has no entry for — is not
touched.

Replicas. Every webhook replica sees the same CR event. The first to touch
makes the targets equal, so the others read an autoscaler that needs nothing
and skip. Two that read it at the same moment are separated by the
`resourceVersion` the touch carries: the loser gets 409 Conflict, re-reads once
and finds the work done. Each event waits `settle_seconds` before it is
processed, so the replica that admits the touch has normally seen the CR change
too. If it had not, it applied the old targets; its own handling of the event
then finds them different and touches once more. For that reason a marker that
already names this CR generation does not suppress a touch while the targets
still differ — but one process touches an autoscaler at most once per CR
generation, so nothing loops.

After a touch the autoscaler is read once more. Targets applied: INFO with
old → new. Still different (the autoscaler webhook entry has `failurePolicy:
Ignore`, which hides an error or a timeout; or the MutatingWebhookConfiguration
does not select the namespace): one WARNING and
`resource_updater_webhook_hpa_readmit_still_differs_total`, and no retry until
the CR changes again or the webhook restarts.

Work is done on its own thread, one autoscaler at a time with
`interval_seconds` between two, so neither the CR watch nor the apiserver is
held up by a list of several hundred CRs.

Gates: the trigger exists only with `webhook.hpa.enabled` and
`webhook.hpa.readmitOnChange`; the CR's namespace must be selected by the
namespace policy; a scaler adapter's object is handled only when its adapter is
in `config.hpaAdapters`; `config.dryRun` logs the touch that would happen.
"""
from __future__ import annotations

import hashlib
import threading
import time
from collections.abc import Callable, Iterable

from src import log as _log_module
from src import metrics as _metrics
from src.hpa import HPA_KIND
from src.hpa_adapters import adapter_for_kind
from src.webhook_cache import HpaOverride, NamespaceCache, ResourceOverride
from src.webhook_hpa import target_changes

_log = _log_module.get(__name__)

# Annotation on the autoscaler recording the CR change it was last touched for.
READMITTED_FOR_ANNOTATION = "kube-resource-updater.io/hpa-readmitted-for"

_HPA_API = ("autoscaling", "v2", "horizontalpodautoscalers")

# A failed read or touch (403, transport error, a second 409) is not retried for
# the same CR generation before this long: CR events repeat (every status write
# is one), and each would log the same WARNING.
_ERROR_RETRY_SECONDS = 300.0

_ERROR_REASONS = {403: "forbidden", 404: "not_found", 409: "conflict"}


class HpaReadmitter:
    """Touches the autoscaler a changed ResourceOverride names so admission
    applies the CR's targets.

    Public surface (same shape as `RolloutTrigger`):
      handle_event(event_type, ro, old_ro)  — CR cache event callback.
      seed(overrides)                       — CR cache seed callback (every list).
      start() / stop()                      — the worker thread.
    """

    def __init__(
        self,
        custom_api,
        ns_cache: NamespaceCache,
        *,
        adapter_ids: Iterable[str] = (),
        dry_run: bool = False,
        settle_seconds: float = 2.0,
        interval_seconds: float = 0.2,
        sleep: "Callable[[float], object] | None" = None,
    ):
        # CustomObjectsApi: reads and patches by group / version / plural, which
        # is what a scaler adapter declares, and returns the object as the plain
        # dict the admission code compares.
        self._api = custom_api
        self._ns_cache = ns_cache
        self._adapter_ids = frozenset(str(a).lower() for a in adapter_ids or ())
        self._dry_run = dry_run
        self._settle = max(0.0, float(settle_seconds))
        self._interval = max(0.0, float(interval_seconds))
        self._stop = threading.Event()
        # Pause between two autoscalers; interruptible by stop(). Tests inject one.
        self._sleep = sleep if sleep is not None else self._stop.wait
        self._lock = threading.Lock()
        # CR (namespace, name) -> (CR, monotonic time it becomes due). A newer
        # event for the same CR replaces the queued one.
        self._queue: dict[tuple[str, str], tuple[ResourceOverride, float]] = {}
        # CR -> the state (`_state`) already handled: in line, touched, reported,
        # or nothing to do. An event carrying the same state is a replay.
        self._done: dict[tuple[str, str], tuple] = {}
        # CR -> (state, monotonic time) of a failure that may be retried later.
        self._failed: dict[tuple[str, str], tuple[tuple, float]] = {}
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------------ #
    # Lifecycle                                                            #
    # ------------------------------------------------------------------ #

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._loop, name="webhook-hpa-readmit", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)

    # ------------------------------------------------------------------ #
    # CR cache callbacks                                                   #
    # ------------------------------------------------------------------ #

    def seed(self, overrides: Iterable[ResourceOverride]) -> None:
        """Queue every listed CR with `spec.hpa` that this process has not
        handled yet. The first list is the startup sweep: it repairs an
        autoscaler that drifted while no trigger was running (an upgrade from a
        version without one). A later list queues only what changed."""
        queued = sum(1 for ro in overrides if self._enqueue(ro, delay=0.0))
        if queued:
            _log.info("[hpa-readmit] %d ResourceOverride(s) with spec.hpa queued for an autoscaler "
                      "check (one every %.1fs)", queued, self._interval)

    def handle_event(self, event_type: str, ro: ResourceOverride,
                     old_ro: ResourceOverride | None) -> None:
        """ADDED / MODIFIED: queue the CR's autoscaler for a check. DELETED, or
        a CR that no longer has `spec.hpa`: forget it."""
        key = (ro.namespace, ro.name)
        if event_type == "DELETED" or (event_type in ("ADDED", "MODIFIED") and ro.hpa is None):
            with self._lock:
                self._queue.pop(key, None)
                self._done.pop(key, None)
                self._failed.pop(key, None)
            return
        if event_type in ("ADDED", "MODIFIED"):
            self._enqueue(ro, delay=self._settle)

    def _enqueue(self, ro: ResourceOverride, *, delay: float) -> bool:
        if ro.hpa is None:
            return False
        key, state, now = (ro.namespace, ro.name), _state(ro), time.monotonic()
        with self._lock:
            if self._done.get(key) == state:
                return False
            failed = self._failed.get(key)
            if failed is not None and failed[0] == state and now - failed[1] < _ERROR_RETRY_SECONDS:
                return False
            self._queue[key] = (ro, now + delay)
        return True

    # ------------------------------------------------------------------ #
    # Worker                                                               #
    # ------------------------------------------------------------------ #

    _tick_interval = 0.5

    def _loop(self) -> None:
        # One failing pass must not kill the thread: no autoscaler would be
        # re-admitted again until the pod restarts.
        while not self._stop.wait(self._tick_interval):
            try:
                self.run_pending()
            except Exception:
                _log.exception("[hpa-readmit] pass failed — will retry on the next tick")

    def stats(self) -> int:
        """Autoscaler checks waiting."""
        with self._lock:
            return len(self._queue)

    def run_pending(self, *, force: bool = False) -> int:
        """Process the queued CRs that are due, one at a time with
        `interval_seconds` between two. `force` (tests) ignores the settle
        delay. Returns how many were processed."""
        processed = 0
        while not self._stop.is_set():
            now = time.monotonic()
            with self._lock:
                key = next((k for k, (_ro, due) in self._queue.items() if force or due <= now), None)
                ro = self._queue.pop(key)[0] if key is not None else None
            if ro is None:
                break
            if processed and self._interval:
                self._sleep(self._interval)
            processed += 1
            try:
                self._process(ro)
            except Exception:  # noqa: BLE001 — never lose the rest of the queue to one CR
                _log.exception("[hpa-readmit] %s/%s: unexpected error", ro.namespace, ro.name)
        return processed

    def _process(self, ro: ResourceOverride) -> None:
        hpa = ro.hpa
        if hpa is None:
            return
        key, state = (ro.namespace, ro.name), _state(ro)
        # Same namespace policy the admission path uses. Not recorded as done:
        # the namespace may be selected later.
        if not self._ns_cache.is_enabled(ro.namespace):
            _log.debug("[hpa-readmit] %s/%s: namespace not selected by the namespace policy, skip",
                       ro.namespace, ro.name)
            return
        api = self._api_for(hpa.kind)
        if api is None:
            _log.debug("[hpa-readmit] %s/%s: no enabled scaler adapter for kind %s, skip",
                       ro.namespace, ro.name, hpa.kind)
            self._mark_done(key, state)
            return
        try:
            self._readmit(ro, hpa, api)
        except Exception as exc:  # noqa: BLE001 — ApiException and transport errors alike
            status = getattr(exc, "status", None)
            reason = _ERROR_REASONS.get(status, "api_error")
            _metrics.inc("resource_updater_webhook_hpa_readmit_errors_total", reason=reason)
            if status == 404:
                # Nothing to touch; when the autoscaler is created, its CREATE
                # is admitted with the CR's targets.
                _log.warning("[hpa-readmit] %s %s/%s named by ResourceOverride %s not found — "
                             "nothing to re-admit", hpa.kind, ro.namespace, hpa.name, ro.name)
                self._mark_done(key, state)
                return
            _log.warning("[hpa-readmit] %s %s/%s: could not re-admit for ResourceOverride %s "
                         "(%s%s): %s — its targets stay as they are until the autoscaler is next "
                         "written or the ResourceOverride changes",
                         hpa.kind, ro.namespace, hpa.name, ro.name, reason,
                         f", status {status}" if status else "", exc)
            with self._lock:
                self._failed[key] = (state, time.monotonic())
            return
        self._mark_done(key, state)

    def _mark_done(self, key: tuple[str, str], state: tuple) -> None:
        with self._lock:
            self._done[key] = state
            self._failed.pop(key, None)

    def _api_for(self, kind: str) -> "tuple[str, str, str] | None":
        """`(group, version, plural)` of the autoscaler kind, None when it is a
        scaler adapter's kind and that adapter is not enabled (no RBAC, no
        webhook rule for it)."""
        if kind == HPA_KIND:
            return _HPA_API
        adapter = adapter_for_kind(kind)
        if adapter is None or adapter.id not in self._adapter_ids:
            return None
        return adapter.group, adapter.version, adapter.plural

    def _readmit(self, ro: ResourceOverride, hpa: HpaOverride, api: tuple[str, str, str]) -> None:
        """Read the autoscaler, touch it when admission would change it, read it
        again and report. Raises on an API error (the caller logs)."""
        group, version, plural = api
        marker = _format_marker(ro)
        where = f"{hpa.kind} {ro.namespace}/{hpa.name}"
        changes: list = []
        for attempt in (1, 2):
            live = self._api.get_namespaced_custom_object(group, version, ro.namespace, plural, hpa.name)
            changes = target_changes(live, hpa)
            if not changes:
                _log.debug("[hpa-readmit] %s already carries the targets of ResourceOverride %s, "
                           "no re-admission", where, ro.name)
                return
            if self._dry_run:
                _log.info("[hpa-readmit] DRY RUN: would re-admit %s (ResourceOverride %s: %s)",
                          where, ro.name, _describe(changes))
                return
            metadata: dict = {"annotations": {READMITTED_FOR_ANNOTATION: marker}}
            version_read = (live.get("metadata") or {}).get("resourceVersion")
            if version_read:
                # Optimistic concurrency: 409 when another replica (or anything
                # else) wrote the object since the read above.
                metadata["resourceVersion"] = version_read
            try:
                self._api.patch_namespaced_custom_object(
                    group, version, ro.namespace, plural, hpa.name, body={"metadata": metadata})
                break
            except Exception as exc:  # noqa: BLE001
                if getattr(exc, "status", None) != 409 or attempt == 2:
                    raise
                _log.debug("[hpa-readmit] %s changed between read and touch (409), re-reading once", where)
        after = self._api.get_namespaced_custom_object(group, version, ro.namespace, plural, hpa.name)
        left = target_changes(after, hpa)
        if not left:
            _metrics.inc("resource_updater_webhook_hpa_readmitted_total", kind=hpa.kind)
            _log.info("[hpa-readmit] re-admitted %s for ResourceOverride %s: %s",
                      where, ro.name, _describe(changes))
            return
        _metrics.inc("resource_updater_webhook_hpa_readmit_still_differs_total", kind=hpa.kind)
        _log.warning(
            "[hpa-readmit] %s still differs from ResourceOverride %s after re-admission (%s): the "
            "autoscaler webhook did not apply the targets (its failurePolicy is Ignore, which hides "
            "an error or a timeout; or the MutatingWebhookConfiguration does not select this "
            "namespace). Not retried until the ResourceOverride changes again",
            where, ro.name, _describe(left))


# --------------------------------------------------------------------------- #
# Helpers                                                                      #
# --------------------------------------------------------------------------- #

def _cr_marker(ro: ResourceOverride) -> tuple[str, int]:
    """`(uid, generation)` of this revision of the CR: the same pair on every
    replica. A CR parsed without a uid (hand-built objects, tests) falls back to
    a hash of its `spec.hpa` with generation 0."""
    if ro.uid:
        return ro.uid, ro.generation
    return "sig-" + hashlib.sha256(repr(ro.hpa).encode()).hexdigest()[:16], 0


def _format_marker(ro: ResourceOverride) -> str:
    uid, generation = _cr_marker(ro)
    return f"{uid}/{generation}"


def _state(ro: ResourceOverride) -> tuple:
    """What a handled CR is remembered by: its revision and its `spec.hpa`."""
    return _cr_marker(ro), ro.hpa


def _describe(changes: list) -> str:
    """`cpu 70→88, memory/app 90→58` from `target_changes` triples."""
    return ", ".join(f"{key} {'unset' if have is None else have}→{want}" for key, have, want in changes)
