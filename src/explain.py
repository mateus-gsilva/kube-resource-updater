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

from src import decisions as _decisions
from src.overrides import (
    is_health_gate_enabled,
    is_namespace_enabled,
    is_oom_detection_enabled,
    is_oom_floor_enabled,
    is_oom_floor_reset_requested,
    is_workload_skipped,
    resolve_for_workload,
    resolve_skip_containers,
)
from src.workload import list_workloads
from src.writeback_webhook import (
    _build_containers_payload,
    detect_oom_events,
    fetch_oom_state,
)

KINDS = ("deployment", "statefulset", "daemonset", "cronjob")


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
                as_json: bool = False, out: TextIO | None = None) -> int:
    """Compute and print the decision for `target`. Returns a process exit code."""
    out = out or sys.stdout
    parsed = parse_target(target)
    if parsed is None:
        print(f"explain: bad target {target!r}; use <namespace>/<workload> "
              f"or <namespace>/<kind>/<workload> (kind: {', '.join(KINDS)})", file=out)
        return 2
    namespace, kind, name = parsed

    ns_obj = core_api.read_namespace(namespace)
    ns_annotations = dict(getattr(getattr(ns_obj, "metadata", None), "annotations", None) or {})
    notes: list[str] = []
    if not is_namespace_enabled(ns_annotations):
        notes.append(f"namespace {namespace} is not opted in "
                     "(kube-resource-updater.enabled != \"true\"): a sync would skip it; "
                     "this is what it WOULD compute")

    found = [w for w in list_workloads(apps_api, [namespace], batch_api=batch_api)
             if w.target_name == name and (kind is None or w.target_kind.lower() == kind)]
    if not found:
        print(f"explain: workload {namespace}/{name} not found "
              "(Deployment, StatefulSet, DaemonSet or CronJob)", file=out)
        return 1
    if len(found) > 1:
        kinds = ", ".join(sorted(w.target_kind for w in found))
        print(f"explain: {namespace}/{name} exists as more than one kind ({kinds}); "
              f"say which with {namespace}/<kind>/{name}", file=out)
        return 1
    rec = found[0]

    if is_workload_skipped(rec.annotations):
        notes.append("the workload carries kube-resource-updater.skip=true: a sync skips it")

    eff = resolve_for_workload(cfg, ns_annotations, rec.annotations,
                               namespace_name=namespace, workload_name=rec.target_name)
    rec.skip_containers = resolve_skip_containers(cfg.skip_containers, ns_annotations, rec.annotations)

    state = fetch_oom_state(custom_api, [namespace])
    cr_names = (rec.target_name, f"{rec.target_kind.lower()}-{rec.target_name}")
    oom_state = next((state[(namespace, n)] for n in cr_names if (namespace, n) in state), None)

    eligible = is_oom_detection_enabled(True, ns_annotations, rec.annotations)
    events: dict = {}
    if eff.resource.oom_detection_enabled:
        found_events = detect_oom_events(core_api, [namespace], {(namespace, rec.target_name)})
        events = {c: ev for (ns, wl, c), ev in found_events.items()
                  if (ns, wl) == (namespace, rec.target_name)}

    with _decisions.capture() as records:
        _build_containers_payload(
            rec, eff,
            oom_state=oom_state, oom_events=events, oom_eligible=eligible,
            oom_floor_enabled=is_oom_floor_enabled(cfg.resource.oom_floor_enabled,
                                                   ns_annotations, rec.annotations),
            oom_floor_reset=is_oom_floor_reset_requested(ns_annotations, rec.annotations),
            health_gate_enabled=is_health_gate_enabled(cfg.resource.health_gate_enabled,
                                                       ns_annotations, rec.annotations),
        )
    records = list(records)

    if as_json:
        for record in records:
            print(json.dumps(record, separators=(",", ":"), default=str), file=out)
        return 0
    print(render(rec, eff, records, notes, live=oom_state is not None), file=out)
    return 0


# --------------------------------------------------------------------------- #
# Rendering                                                                    #
# --------------------------------------------------------------------------- #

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


def _stage_line(st: dict, resource: str) -> str:
    name = f"{st['stage']:<17}"
    if not st["evaluated"]:
        return f"      {name} not evaluated"
    detail = st.get("detail") or {}
    if st["stage"] == "health_gate":
        return f"      {name} {'HELD: ' + str(detail.get('reason')) if st['fired'] else 'passed'}"
    if st["stage"] == "source":
        return f"      {name} {detail.get('source')}: {_pair(st.get('after'), resource)}"
    b, a = st.get("before") or {}, st.get("after") or {}
    if not st["fired"]:
        return f"      {name} no change"
    moves = []
    for field in ("request", "limit"):
        if b.get(field) != a.get(field):
            moves.append(f"{field} {_fmt(b.get(field), resource)} -> {_fmt(a.get(field), resource)}")
    extra = {k: v for k, v in detail.items() if v not in (None, False)}
    note = f"   ({', '.join(f'{k}={v}' for k, v in extra.items())})" if extra else ""
    return f"      {name} FIRED  {'; '.join(moves)}{note}"


def render(rec, eff, records: list[dict], notes: list[str], *, live: bool) -> str:
    lines = [f"kube-resource-updater explain: {rec.namespace}/{rec.target_name} ({rec.target_kind})",
             "Read-only: nothing is written; this is the decision a sync would make now."]
    lines += [f"NOTE: {n}" for n in notes]
    if not live:
        lines.append("No live ResourceOverride yet: every value below would be a first write.")
    if not records:
        lines.append("No container produced a decision (all skipped by skipContainers, or the "
                     "workload was skipped by a config check; see the warnings above).")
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
    return "\n".join(lines)
