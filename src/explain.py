"""`explain`: why does this workload get these resources? Read-only.

Runs the sync's own computation for ONE workload — the same discovery,
annotation resolution, live-CR baseline, OOM scan and `_build_containers_payload`
pipeline — and prints the decision records it produces. It never writes: no
git, no apply, no status patch, no event, and no telemetry run is started
(no spans, no push). The only I/O is reads of the cluster API and Prometheus.

    python main.py explain <namespace>/<workload>
    python main.py explain <namespace>/<kind>/<workload> --json

`<kind>` (deployment, statefulset, daemonset, cronjob) is only needed when two
workloads of different kinds share a name.
"""
from __future__ import annotations

import json
import sys
from typing import Any, TextIO

from kubernetes.client.rest import ApiException

from src import decisions as _decisions
from src import log as _log_module
from src.namespaces import NamespacePolicy
from src.overrides import (
    auto_rollout_decision,
    in_place_resize_decision,
    is_workload_skipped,
    resolve_for_workload,
    resolve_skip_containers,
)
from src.prometheus import _safe_exc, probe_data_access
from src.workload import list_workloads
from src.writeback_webhook import (
    CR_NAME_MAX,
    _build_containers_payload,
    _hpa_step_for,
    build_pod_requests_lookup,
    list_pods,
    cr_name_collisions,
    cr_name_for,
    detect_oom_events,
    fetch_oom_state,
    resolve_workload_policy,
)

KINDS = ("deployment", "statefulset", "daemonset", "cronjob")


class _ScrubbedStream:
    """A text stream that removes registered secrets (Prometheus credentials, URL
    userinfo) from everything written to it: explain prints values it computed
    from cluster and Prometheus data, and must never echo a credential."""

    def __init__(self, stream: TextIO) -> None:
        self._stream = stream

    def write(self, text: str) -> int:
        return self._stream.write(_log_module.scrub_text(text))

    def flush(self) -> None:
        flush = getattr(self._stream, "flush", None)
        if flush:
            flush()


def parse_target(target: str) -> tuple[str, str | None, str] | None:
    """`ns/name` or `ns/kind/name` -> (namespace, kind|None, name); None when malformed."""
    parts = [p for p in (target or "").split("/")]
    if len(parts) == 2 and all(parts):
        return parts[0], None, parts[1]
    if len(parts) == 3 and all(parts) and parts[1].lower() in KINDS:
        return parts[0], parts[1].lower(), parts[2]
    return None


# --------------------------------------------------------------------------- #
# Computation                                                                  #
# --------------------------------------------------------------------------- #

def run_explain(target: str, cfg, *, apps_api, batch_api, core_api, custom_api,
                as_json: bool = False, out: TextIO | None = None, err: TextIO | None = None) -> int:
    """Compute and print the decision for `target`. Returns a process exit code.

    Results go to `out`; errors and warnings to `err` (stderr), so `--json` on
    stdout stays machine-readable. A cluster read that fails is an error, never
    a guess: a baseline that could not be read is not "no CR yet".
    """
    out = _ScrubbedStream(out or sys.stdout)
    err = _ScrubbedStream(err or sys.stderr)
    parsed = parse_target(target)
    if parsed is None:
        print(f"explain: bad target {target!r}; use <namespace>/<workload> "
              f"or <namespace>/<kind>/<workload> (kind: {', '.join(KINDS)})", file=err)
        return 2
    namespace, kind, name = parsed

    try:
        ns_obj = core_api.read_namespace(namespace)
    except ApiException as exc:
        print(f"explain: could not read namespace {namespace}: {exc.status} {exc.reason}", file=err)
        return 1
    ns_annotations = dict(getattr(getattr(ns_obj, "metadata", None), "annotations", None) or {})
    notes: list[str] = []
    # The sync's own namespace selection: annotation, includeNamespaces /
    # excludeNamespaces / defaultEnabled, and the namespaces that are never managed.
    selected, why = NamespacePolicy.from_config(cfg).decide(namespace, ns_annotations)
    if not selected:
        notes.append(f"namespace {namespace} is not opted in ({why}): a sync would skip it; "
                     "this is what it WOULD compute")

    failed: set[str] = set()
    everything = list_workloads(apps_api, [namespace], batch_api=batch_api, failed_namespaces=failed)
    if failed:
        print(f"explain: could not list the workloads of {namespace} (see the log above); "
              "refusing to answer from a partial list", file=err)
        return 1
    found = [w for w in everything
             if w.target_name == name and (kind is None or w.target_kind.lower() == kind)]
    if not found:
        print(f"explain: workload {namespace}/{name} not found "
              "(Deployment, StatefulSet, DaemonSet or CronJob)", file=err)
        return 1
    if len(found) > 1:
        kinds = ", ".join(sorted(w.target_kind for w in found))
        print(f"explain: {namespace}/{name} exists as more than one kind ({kinds}); "
              f"say which with {namespace}/<kind>/{name}", file=err)
        return 1
    rec = found[0]

    # The CR the sync would read and write for this workload: same naming as `_build_entries`.
    cr_name = cr_name_for(rec, cr_name_collisions(everything))
    if len(cr_name) > CR_NAME_MAX:
        print(f"explain: {namespace}/{name}: the CR name {cr_name!r} is {len(cr_name)} characters, over the "
              f"{CR_NAME_MAX} limit: a sync SKIPS this workload (cr_name_too_long); nothing is computed. "
              "Rename the workload to fit.", file=out)
        return 0

    if is_workload_skipped(rec.annotations):
        notes.append("the workload carries kube-resource-updater.skip=true: a sync skips it")

    try:
        eff = resolve_for_workload(cfg, ns_annotations, rec.annotations,
                                   namespace_name=namespace, workload_name=rec.target_name)
        rec.skip_containers = resolve_skip_containers(cfg.skip_containers, ns_annotations, rec.annotations)
    except Exception as exc:  # noqa: BLE001 — the sync isolates this too
        print(f"explain: could not resolve the overrides of {namespace}/{name} "
              f"({type(exc).__name__}: {_safe_exc(exc)}); the sync would skip it", file=err)
        return 1

    rollout = rollout_line(cfg, rec.target_kind, ns_annotations, rec.annotations)
    in_place = in_place_line(cfg, rec.target_kind, ns_annotations, rec.annotations)
    if in_place:
        rollout = f"{in_place[0].upper() + in_place[1:]}\n{rollout[0].upper() + rollout[1:]}"

    live_failed: set[str] = set()
    state = fetch_oom_state(custom_api, [namespace], failed_namespaces=live_failed)
    if live_failed:
        print(f"explain: could not read the ResourceOverrides of {namespace} (RBAC or API error, see the log "
              "above); refusing to guess the current values or call this a first write", file=err)
        return 1
    oom_state = state.get((namespace, cr_name))

    policy = resolve_workload_policy(cfg, ns_annotations, rec.annotations)
    events: dict = {}
    if cfg.resource.oom_detection_enabled:
        oom_failed: set[str] = set()
        found_events = detect_oom_events(core_api, [namespace], {(namespace, rec.target_name)},
                                         failed_namespaces=oom_failed)
        if oom_failed:
            print(f"explain: could not scan the pods of {namespace} for OOM kills (see the log above); "
                  "the OOM inputs would be wrong, so no answer is given", file=err)
            return 1
        events = {c: ev for (ns, wl, c), ev in found_events.items()
                  if (ns, wl) == (namespace, rec.target_name)}

    # The sync aborts here when Prometheus holds no data for this caller (empty
    # tenant, rejected credentials). A read-only command reports it and still
    # answers: one attempt, no retries, nothing aborted.
    if cfg.prometheus_url and getattr(cfg, "prometheus_sanity_query", ""):
        ok, detail, _retryable = probe_data_access(cfg.prometheus_url, cfg.prometheus_sanity_query)
        if not ok:
            notes.append(f"the Prometheus data-access check FAILED ({detail}); a sync would abort "
                         "before writing anything, and the values below may be empty or wrong")

    # The HPA-aware step, with the sync's own discovery (autoscalers of this namespace,
    # the requests of a running pod). A read that fails is reported, and the shared
    # step then holds the scaled resources exactly as the sync would.
    hpa_step, hpa_out = None, {}
    if eff.resource.hpa_mode != "ignore":
        from src.hpa import discover_for_workloads
        hpa_failed: set[str] = set()
        autoscalers = discover_for_workloads(custom_api, [(rec, eff)], hpa_failed)
        pods_by_ns, pods_failed = list_pods(core_api, [namespace])
        if hpa_failed:
            notes.append("autoscaler discovery failed or is not permitted here: a sync would hold "
                         "the scaled resources at their live values")
        if pods_failed:
            notes.append("the pods of the namespace could not be listed: a sync would hold the "
                         "scaled resources (no running pod to read the request sum from)")
        pod_lookup = build_pod_requests_lookup(pods_by_ns, {(namespace, rec.target_name)})
        hpa_step = _hpa_step_for(rec, eff, oom_state, autoscalers, hpa_failed, set(), pod_lookup)

    for note in notes:
        print(f"NOTE: {note}", file=err if as_json else out)
    try:
        with _decisions.capture() as records:
            _build_containers_payload(
                rec, eff,
                oom_state=oom_state, oom_events=events, oom_eligible=policy.oom_eligible,
                oom_floor_enabled=policy.oom_floor_enabled, oom_floor_reset=policy.oom_floor_reset,
                health_gate_enabled=policy.health_gate_enabled,
                hpa_step=hpa_step, hpa_out=hpa_out,
            )
    except Exception as exc:  # noqa: BLE001 — same isolation as the sync's per-workload build
        _decisions.abort(type(exc).__name__)
        print(f"explain: computing {namespace}/{name} failed ({type(exc).__name__}: {_safe_exc(exc)}); "
              "the sync would log [workload-error] and skip it", file=err)
        return 1
    records = list(records)

    if as_json:
        # The auto-rollout line is human output only: --json stays exactly the
        # decision records (consumers often read stdout and stderr together).
        for record in records:
            print(json.dumps(record, separators=(",", ":"), default=str), file=out)
        return 0
    print(render(rec, eff, records, [], live=oom_state is not None, hpa=hpa_out, rollout=rollout), file=out)
    return 0


# --------------------------------------------------------------------------- #
# Rendering                                                                    #
# --------------------------------------------------------------------------- #

_ROLLOUT_KINDS = ("Deployment", "StatefulSet", "DaemonSet")
_ROLLOUT_SOURCE = {
    "workload": "workload annotation kube-resource-updater.autoRollout",
    "namespace": "namespace annotation kube-resource-updater.autoRollout",
    "default": "no annotation; release default webhook.autoRollout.defaultEnabled",
}


def rollout_line(cfg, kind: str, ns_annotations, workload_annotations) -> str:
    """Whether a change of this workload's ResourceOverride restarts its pods.

    Same hierarchy as the webhook (workload > namespace > release default), and
    the machinery switch the chart passed in (`webhook.autoRollout.enabled`)."""
    if kind not in _ROLLOUT_KINDS:
        return (f"auto-rollout: not applicable to a {kind}; each new run's pods are admitted "
                "with the current values")
    if not getattr(cfg, "auto_rollout_enabled", False):
        return ("auto-rollout: off in this release (webhook.autoRollout.enabled=false); "
                "pods pick up new values on next restart")
    enabled, layer = auto_rollout_decision(getattr(cfg, "auto_rollout_default_enabled", False),
                                           ns_annotations, workload_annotations)
    if enabled:
        return (f"auto-rollout: enabled for this workload ({_ROLLOUT_SOURCE[layer]}); the webhook "
                "restarts it when its ResourceOverride changes")
    return (f"auto-rollout: not enabled for this workload ({_ROLLOUT_SOURCE[layer]}); pods pick up "
            "new values on next restart (annotate Namespace or workload with "
            "kube-resource-updater.autoRollout: \"true\")")


_IN_PLACE_SOURCE = {
    "workload": "workload annotation kube-resource-updater.inPlaceResize",
    "namespace": "namespace annotation kube-resource-updater.inPlaceResize",
    "default": "no annotation; release default webhook.inPlaceResize.defaultEnabled",
}


def in_place_line(cfg, kind: str, ns_annotations, workload_annotations) -> str:
    """Whether a change of this workload's ResourceOverride resizes its running
    pods in place (and so takes precedence over auto-rollout). Empty when the
    release does not run the in-place machinery (the line would only add noise)."""
    if kind not in _ROLLOUT_KINDS or not getattr(cfg, "in_place_resize_enabled", False):
        return ""
    enabled, layer = in_place_resize_decision(getattr(cfg, "in_place_resize_default_enabled", False),
                                              ns_annotations, workload_annotations)
    if enabled:
        return (f"in-place resize: enabled for this workload ({_IN_PLACE_SOURCE[layer]}); the webhook "
                "resizes its running pods' requests in place when its ResourceOverride changes, and "
                "restarts it (auto-rollout below) only for a change it cannot apply in place")
    return (f"in-place resize: not enabled for this workload ({_IN_PLACE_SOURCE[layer]}); "
            "a change follows auto-rollout below")


def _fmt(value: Any, resource: str) -> str:
    if value is None:
        return "—"
    if resource == "cpu":
        return f"{value}m"
    gi, mi = 1 << 30, 1 << 20
    if value >= gi and value % gi == 0:
        return f"{value // gi}Gi"
    return f"{round(value / mi)}Mi"


def _pair(d: dict | None, resource: str) -> str:
    d = d or {}
    return f"request {_fmt(d.get('request'), resource)}  limit {_fmt(d.get('limit'), resource)}"


# The opt-in memory-safety / throttle stages (docs/reference.md "Memory safety" and
# "Throttle-aware CPU"): each says what it measured and what it decided.
_SAFETY_STAGES = ("mem_near_miss", "oom_floor_decay", "mem_peak_floor",
                  "cpu_throttle_bump", "cpu_throttle_decay", "cpu_throttle_floor")


def _pct(v: Any) -> str:
    return "—" if v is None else f"{v * 100:.1f}%"


def _safety_line(st: dict, name: str, resource: str) -> str:
    d = st.get("detail") or {}
    stage, res = st["stage"], d.get("result")
    moves = []
    b, a = st.get("before") or {}, st.get("after") or {}
    for field in ("request", "limit"):
        if b.get(field) != a.get(field):
            moves.append(f"{field} {_fmt(b.get(field), resource)} -> {_fmt(a.get(field), resource)}")
    moved = ("  " + "; ".join(moves)) if moves else ""
    if stage == "mem_near_miss":
        if res == "no_signal":
            why = "no limit series (kube_pod_container_resource_limits / container_spec_memory_limit_bytes) or no timestamp"
            return f"      {name} no signal ({why})"
        return (f"      {name} {res}: peak {_pct(d.get('ratio'))} of the limit over {d.get('window')} "
                f"(threshold {d.get('threshold_percent'):g}%"
                + (f", at {d['at']}, limit {_fmt(d.get('limit_bytes'), 'memory')}" if d.get("at") else "") + ")")
    if stage == "oom_floor_decay" or stage == "cpu_throttle_decay":
        unit = "memory" if stage == "oom_floor_decay" else "cpu"
        if d.get("reason") and not res:
            return f"      {name} not applicable ({d['reason']})"
        frm, to = d.get("floor_from"), d.get("floor_to")
        text = f"{res}: floor {_fmt(frm, unit)}" + (f" -> {_fmt(to, unit)}" if res == "stepped" else
                                                    " -> removed" if res == "removed" else "")
        age = f", {d['age_days']:g}d of {d['delay_days']:g}d ({d['days']:g}d x backoff {d['backoff']})" \
            if d.get("age_days") is not None else ""
        return f"      {name} {text}{age}"
    if stage == "mem_peak_floor":
        if d.get("reason"):
            return f"      {name} not applicable ({d['reason']})"
        if res == "no_data":
            return f"      {name} no data for the {d.get('window')} window"
        cov = f", {d['coverage'] * 100:.0f}% of the window had data" if d.get("coverage") is not None else ""
        text = (f"{d.get('window')} peak {_fmt(d.get('peak_bytes'), 'memory')} +{d['margin'] * 100:g}% = "
                f"{_fmt(d.get('bound_bytes'), 'memory')}{cov}")
        return f"      {name} {'FIRED' if st['fired'] else 'covered'}: {text}{moved}"
    if stage == "cpu_throttle_bump":
        if d.get("reason"):
            return f"      {name} not applicable ({d['reason']})"
        base = (f"p95 throttled {_pct(d.get('ratio_p95'))} over {d.get('window')} "
                f"({d.get('samples')} samples, threshold {d.get('threshold_percent'):g}%, "
                f"running limit {_fmt(d.get('running_limit_m'), 'cpu')})")
        return f"      {name} {'FIRED' if st['fired'] else res}: {base}{moved}"
    # cpu_throttle_floor
    return (f"      {name} {'FIRED' if st['fired'] else 'no change'}: sticky floor "
            f"{_fmt(d.get('floor_m'), 'cpu')}{moved}")


def _stage_line(st: dict, resource: str) -> str:
    name = f"{st['stage']:<21}"
    if not st["evaluated"]:
        return f"      {name} not evaluated"
    detail = st.get("detail") or {}
    if st["stage"] == "health_gate":
        return f"      {name} {'HELD: ' + str(detail.get('reason')) if st['fired'] else 'passed'}"
    if st["stage"] == "source":
        return f"      {name} {detail.get('source')}: {_pair(st.get('after'), resource)}"
    if st["stage"] == "hpa":
        verdict = detail.get("action") or "?"
        reason = f" ({detail['reason']})" if detail.get("reason") else ""
        moved = "" if not st["fired"] else "  " + "; ".join(
            f"{f} {_fmt((st.get('before') or {}).get(f), resource)} -> {_fmt((st.get('after') or {}).get(f), resource)}"
            for f in ("request", "limit") if (st.get("before") or {}).get(f) != (st.get("after") or {}).get(f))
        return f"      {name} {verdict}{reason}{moved}"
    if st["stage"] == "apply_threshold":
        if st["fired"]:
            return f"      {name} HELD (apply_threshold): {detail.get('reason')}; {_pair(st.get('after'), resource)}"
        return f"      {name} written ({detail.get('reason')})"
    if st["stage"] in _SAFETY_STAGES:
        return _safety_line(st, name, resource)
    b, a = st.get("before") or {}, st.get("after") or {}
    if not st["fired"]:
        return f"      {name} no change"
    moves = []
    for field in ("request", "limit"):
        if b.get(field) != a.get(field):
            moves.append(f"{field} {_fmt(b.get(field), resource)} -> {_fmt(a.get(field), resource)}")
    extra = {k: v for k, v in detail.items() if v not in (None, False)}
    if st["stage"] == "oom_bump" and "trap_limit_bytes" in extra:
        # The stage's before/after is the pipeline's value; the bump itself starts from the limit
        # the container ran with when it was killed, which can be higher (an earlier bump).
        extra["running_limit"] = _fmt(extra.pop("trap_limit_bytes"), resource)
    note = f"   ({', '.join(f'{k}={v}' for k, v in extra.items())})" if extra else ""
    return f"      {name} FIRED  {'; '.join(moves)}{note}"


def _hpa_lines(hpa: dict | None) -> list[str]:
    """The HPA-aware plan: what the autoscaler target would become, and why."""
    if not hpa or hpa.get("outcome") in (None, "none", "ignore"):
        return []
    lines = ["", f"HPA-aware plan: {hpa['outcome']}"]
    for mp in hpa.get("report") or []:
        scope = f"{mp.resource}" + (f"/{mp.container}" if mp.container else "")
        lines.append(f"  {mp.autoscaler_kind}/{mp.autoscaler_name} {scope}: target {mp.old_target}% -> "
                     f"{mp.new_target}% (live {mp.live_target}%)  {mp.detail}")
    if hpa.get("section"):
        lines.append("  spec.hpa written to the CR: " + json.dumps(hpa["section"], separators=(",", ":")))
    return lines


def render(rec, eff, records: list[dict], notes: list[str], *, live: bool, hpa: dict | None = None,
           rollout: str | None = None) -> str:
    lines = [f"kube-resource-updater explain: {rec.namespace}/{rec.target_name} ({rec.target_kind})",
             "Read-only: nothing is written; this is the decision a sync would make now."]
    if rollout:
        lines.append(rollout[0].upper() + rollout[1:])
    lines += [f"NOTE: {n}" for n in notes]
    if not live:
        lines.append("No live ResourceOverride yet: every value below would be a first write.")
    if not records:
        lines.append("No container produced a decision (all skipped by skipContainers, or the "
                     "workload was skipped by a config check; see the warnings above).")
        lines += _hpa_lines(hpa)
        return "\n".join(lines)
    containers = list(dict.fromkeys(r["container"] for r in records))
    for container in containers:
        lines += ["", f"Container {container}"]
        for r in [x for x in records if x["container"] == container]:
            res = r["resource"]
            unit = "millicores" if res == "cpu" else "bytes, shown as Mi/Gi"
            lines.append(f"  {res} ({unit})")
            cur = r["inputs"].get("current")
            lines.append(f"    live CR          {_pair(cur, res) if cur else 'none (first write)'}")
            prom = r["inputs"]["prometheus"]
            raw, am, margins = prom.get("raw") or {}, prom.get("after_margin") or {}, prom.get("margins") or {}
            cfg = r["config"]
            pct = cfg.get("cpu_percentile" if res == "cpu" else "mem_percentile")
            rw = cfg.get("cpu_request_window" if res == "cpu" else "mem_request_window")
            lw = cfg.get("cpu_limit_window" if res == "cpu" else "mem_limit_window")
            lines.append(f"    Prometheus raw   request {_fmt(raw.get('request'), res)} (p{round((pct or 0) * 100)} "
                         f"over {rw})  limit {_fmt(raw.get('limit'), res)} (max over {lw})")
            if am:
                rm, lm = margins.get("request"), margins.get("limit")
                lines.append(f"    after margin     request {_fmt(am.get('request'), res)} "
                             f"(+{round((rm or 0) * 100)}%)  limit {_fmt(am.get('limit'), res)} "
                             f"(+{round((lm or 0) * 100)}%)")
            health = r["inputs"].get("health") or {}
            if health.get("restarts") is not None or health.get("cpu_samples") is not None:
                lines.append(f"    sample quality   restarts {health.get('restarts')}/"
                             f"{health.get('max_restarts')}  samples cpu {health.get('cpu_samples')}/"
                             f"{health.get('cpu_expected')} mem {health.get('mem_samples')}/"
                             f"{health.get('mem_expected')}")
            lines.append("    guards, in order:")
            lines += [_stage_line(st, res) for st in r["stages"]]
            em = r.get("emitted")
            outcome = r["outcome"] + (f" ({r['reason']})" if r["reason"] else "")
            if r["outcome"] == "omitted":
                lines.append(f"    result           {outcome}: nothing would be written for this container")
            else:
                verdict = "changed vs live CR" if r["changed"] else "same as live CR"
                written = f"{em['request'] or '—'} / {em['limit'] or '—'}" if em else "—"
                lines.append(f"    result           {_pair({'request': r['recommended_request'], 'limit': r['recommended_limit']}, res)}"
                             f"  [{outcome}, {verdict}]  written: request/limit = {written}")
    lines += _hpa_lines(hpa)
    return "\n".join(lines)
