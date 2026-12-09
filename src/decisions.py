"""Decision records: why one container's resources ended up where they did.

For every container of every workload, one run produces one **decision** that
captures every input, every guard that ran (in order, with before/after) and the
final value. It is emitted as one JSON log line per container *per resource*
(`cpu`, `memory`) so that a log pipeline can label on `namespace`, `workload`,
`container`, `resource`, `run_id` and `trace_id`, and so that a tuning script
can read one row per decision without joining anything.

Off by default (one line per container per run adds up): enable with
`KRU_DECISION_RECORDS=true`. `kru explain` uses the same records, rendered for a
human, and always collects them.

Schema `kru.decision/v1` (documented in docs/reference.md):

  schema, namespace, workload, kind, container, resource, unit
  outcome        emitted | held | omitted
  reason         held: restarts|insufficient-data|no-restart-signal;
                 omitted: no_prometheus_data|prometheus_query_failed|
                          health_hold_no_committed_cr
  changed        true when this resource's emitted values differ from the live CR (or none exists)
  current_*, prometheus_*_raw, recommended_*, *_delta_ratio, oom_bump_applied
  config         effective settings this decision used (this resource only)
  flags          policy switches (growOnly, shrinkOnly, dryRun, ...)
  inputs         prometheus raw + after-margin, sample coverage, restarts, live CR,
                 pod-template values, OOM state, the queries that ran
  stages[]       STAGES in order; each {stage, evaluated, fired, before, after, detail}
  emitted        the strings written to the CR, or null

`unit` is `m` (millicores) for cpu and `By` (bytes) for memory; every number in
the record for that resource is in that unit. `run_id`, `trace_id` and `span_id`
are added to the log line by the logger, not stored here.
"""
from __future__ import annotations

import dataclasses
import json
import os
from contextlib import contextmanager
from typing import Any, Iterator

from . import log as _log_module
from . import runstats as _runstats

_log = _log_module.get(__name__)

SCHEMA = "kru.decision/v1"
RESOURCES = ("cpu", "memory")
UNITS = {"cpu": "m", "memory": "By"}

# Execution order of the pipeline in `_build_containers_payload`. A decision
# always lists all of them; one that did not run is `evaluated: false`. A stage a
# later feature adds (anything not named here) is appended after these, in call order.
STAGES = (
    "health_gate",       # sample-quality gate: crash-loop / too few samples
    "source",            # where the starting values came from (detail.source)
    "bounds_initial",    # floors / ceilings / rounding applied to the Prometheus values
    "oom_bump",          # fresh OOMKilled event raises the memory limit
    "oom_floor",         # sticky floor from earlier bumps
    "grow_shrink",       # growOnly / shrinkOnly against the live CR
    "max_change",        # maxChangePercent per-sync cap
    "floors_final",      # floors / ceilings re-applied; hard invariants win
    "cpu_limit_policy",  # emitCpuLimits=false drops limits.cpu
)

_TRUE = ("1", "true", "yes", "on")


def records_enabled() -> bool:
    return (os.environ.get("KRU_DECISION_RECORDS") or "").strip().lower() in _TRUE


# ── capture sink (explain, tests) ────────────────────────────────────────────

_sink: list | None = None


@contextmanager
def capture() -> Iterator[list]:
    """Collect every record instead of logging it (always on, regardless of the env switch)."""
    global _sink
    prev, _sink = _sink, []
    try:
        yield _sink
    finally:
        _sink = prev


# ── value helpers ────────────────────────────────────────────────────────────

def _cpu_m(value: Any) -> int | None:
    if not value:
        return None
    from .writeback import _parse_cpu_m
    return _parse_cpu_m(str(value))


def _mem_b(value: Any) -> int | None:
    if not value:
        return None
    from .writeback import _parse_memory_bytes
    return _parse_memory_bytes(str(value)) or None


def flatten(res: dict | None) -> dict[str, dict[str, int | None]]:
    """`{"requests": {...}, "limits": {...}}` -> `{cpu: {request, limit}, memory: {...}}` (m / bytes)."""
    res = res or {}
    req, lim = res.get("requests") or {}, res.get("limits") or {}
    return {
        "cpu": {"request": _cpu_m(req.get("cpu")), "limit": _cpu_m(lim.get("cpu"))},
        "memory": {"request": _mem_b(req.get("memory")), "limit": _mem_b(lim.get("memory"))},
    }


def _ratio(new: float | None, old: float | None) -> float | None:
    if new is None or not old:
        return None
    return round(new / old - 1, 4)


class ContainerDecision:
    """Everything one container's pipeline did. Build it with the call-site hooks."""

    def __init__(self, rec, container, cfg, *, live: dict | None, oom_state: dict | None) -> None:
        self.namespace = rec.namespace
        self.workload = rec.target_name
        self.kind = rec.target_kind
        self.container = container.container_name
        self.cfg = cfg
        self.live = flatten(live) if live else None
        self.template = (flatten(getattr(container, "template_resources", None))
                         if getattr(container, "template_resources", None) else None)
        self.oom_prior = {"floor_bytes": ((oom_state or {}).get("floor") or {}).get(self.container)}
        self.outcome = "omitted"
        self.reason = ""
        self.changed = False
        self.health: dict[str, Any] = {}
        self.prom: dict[str, Any] = {}
        self.queries: list[dict] = []
        self.oom_event: dict | None = None
        self.oom_bump: dict | None = None
        self._stages: dict[str, dict] = {}
        self._order: list[str] = []
        self._res: dict | None = None            # flat snapshot after the last stage
        self.final: dict | None = None
        self.emitted: dict | None = None
        _set_active(self)
        _runstats.register_decision(self)

    # ── hooks (one per call site) ───────────────────────────────────────────

    def verdict(self, verdict) -> None:
        """The sample-quality gate's answer (`HoldVerdict`) and the facts behind it."""
        held = bool(getattr(verdict, "held", False))
        self.health = {"evaluated": True, "held": held,
                       "reason": getattr(verdict, "reason", "") or None,
                       "detail": getattr(verdict, "detail", "") or None,
                       **(getattr(verdict, "facts", None) or {})}
        self._record("health_gate", None, evaluated=True, fired=held,
                     detail={"reason": getattr(verdict, "reason", "") or None})
        if held:
            self.outcome, self.reason = "held", getattr(verdict, "reason", "")

    def source(self, name: str, res: dict) -> None:
        """Where the starting values came from: prometheus | cooldown | health_hold | cold_start_oom."""
        flat = flatten(res)
        if name == "prometheus":
            # `source` is what Prometheus produced after margin; `bounds_initial` is
            # what floors / ceilings / rounding turned that into.
            self._record("source", self._prom_after_margin() or flat, evaluated=True, fired=True,
                         detail={"source": name})
            self._record("bounds_initial", flat, evaluated=True)
        else:
            self._record("source", flat, evaluated=True, fired=True, detail={"source": name})
            self._record("bounds_initial", None, evaluated=False)

    def prometheus(self, prom) -> None:
        """`PromValues` (after margin) plus the raw values before margin."""
        raw = getattr(prom, "raw", None) or {}
        rc = self.cfg.resource
        self.prom = {
            "raw": {"cpu": {"request": raw.get("cpu_request"), "limit": raw.get("cpu_limit")},
                    "memory": {"request": raw.get("memory_request"), "limit": raw.get("memory_limit")}},
            "after_margin": {"cpu": {"request": prom.cpu_request_m, "limit": prom.cpu_limit_m},
                             "memory": {"request": prom.memory_request_bytes,
                                        "limit": prom.memory_limit_bytes}},
            "margins": {"cpu": {"request": rc.effective_cpu_request_margin,
                                "limit": rc.effective_cpu_limit_margin},
                        "memory": {"request": rc.effective_mem_request_margin,
                                   "limit": rc.effective_mem_limit_margin}},
        }

    def _prom_after_margin(self) -> dict | None:
        am = self.prom.get("after_margin")
        if not am:
            return None
        return {r: dict(v) for r, v in am.items()}

    def stage(self, name: str, res: dict, *, evaluated: bool = True,
              fired: bool | None = None, **detail: Any) -> None:
        """Record the values after guard `name` (`res` is the pipeline's dict)."""
        self._record(name, flatten(res), evaluated=evaluated, fired=fired, detail=detail or None)

    def omit(self, reason: str) -> None:
        """The container produced nothing this run."""
        if self.outcome == "held":
            return   # a held container that has nothing committed stays "held"
        if reason == "no_prometheus_data" and any(q["result"] == "error" for q in self.queries):
            reason = "prometheus_query_failed"
        self.outcome, self.reason = "omitted", reason

    def oom_event_seen(self, *, trap_limit_bytes: int, finished_at: str, fresh: bool) -> None:
        self.oom_event = {"trap_limit_bytes": trap_limit_bytes, "finished_at": finished_at,
                          "fresh": fresh}

    def oom_applied(self, *, from_bytes: int, to_bytes: int, factor: float) -> None:
        self.oom_bump = {"from_bytes": from_bytes, "to_bytes": to_bytes, "factor": factor}

    def note_query(self, kind: str, result: str, seconds: float, series: int | None) -> None:
        self.queries.append({"kind": kind, "result": result, "series": series,
                             "duration_ms": round(seconds * 1000, 1)})

    # ── internals ───────────────────────────────────────────────────────────

    def _record(self, name: str, after: dict | None, *, evaluated: bool, fired: bool | None = None,
                detail: dict | None = None) -> None:
        if name not in self._order:
            self._order.append(name)
        if not evaluated:
            self._stages[name] = {"stage": name, "evaluated": False, "fired": False}
            return
        prev = self._res
        if after is None:
            after = prev
        if fired is None:
            fired = prev != after
        self._stages[name] = {"stage": name, "evaluated": True, "fired": bool(fired),
                              "_before": prev, "_after": after, "detail": detail or None}
        if after is not None:
            self._res = {r: dict(v) for r, v in after.items()}

    def fired_stages(self) -> list[str]:
        """Stages that changed a value (not the bookkeeping `health_gate` / `source`)."""
        return [n for n in self._order
                if n not in ("health_gate", "source") and self._stages[n].get("fired")]

    def finalize(self, entry: dict | None) -> None:
        """Set the final value from the CR entry the pipeline emitted (None: nothing emitted)."""
        if entry is None:
            self.final, self.emitted = None, None
            if self.outcome != "held":
                self.outcome = "omitted"
            return
        res = {"requests": entry.get("requests") or {}, "limits": entry.get("limits") or {}}
        self.final = flatten(res)
        self.emitted = {"cpu": {"request": res["requests"].get("cpu"), "limit": res["limits"].get("cpu")},
                        "memory": {"request": res["requests"].get("memory"),
                                   "limit": res["limits"].get("memory")}}
        if self.outcome != "held":
            self.outcome, self.reason = "emitted", ""
        live = self.live
        self.changed = (live is None) or any(self.final[r] != live[r] for r in RESOURCES)
        # Something moved the value after the last recorded stage (a guard added
        # later without its own hook): surface it instead of hiding it.
        if self._res is not None and self._res != self.final:
            self._record("post_pipeline", self.final, evaluated=True, fired=True,
                         detail={"note": "changed after the last recorded stage"})

    # ── output ──────────────────────────────────────────────────────────────

    def summaries(self) -> list:
        out = []
        for r in RESOURCES:
            if self.final is None and self.outcome == "omitted":
                continue
            div = 1000.0 if r == "cpu" else 1.0
            fin = (self.final or {}).get(r) or {}
            cur = (self.live or {}).get(r) or {}
            raw = (self.prom.get("raw") or {}).get(r) or {}

            def scale(v):
                return None if v is None else v / div
            out.append(_runstats.ContainerSummary(
                namespace=self.namespace, workload=self.workload, container=self.container,
                resource=r, current_request=scale(cur.get("request")), current_limit=scale(cur.get("limit")),
                raw_request=scale(raw.get("request")), raw_limit=scale(raw.get("limit")),
                recommended_request=scale(fin.get("request")), recommended_limit=scale(fin.get("limit")),
                oom_bump_applied=self.oom_bump is not None,
                unit="core" if r == "cpu" else "byte"))
        return out

    def records(self) -> list[dict]:
        return [self._record_for(r) for r in RESOURCES]

    def _config_for(self, resource: str) -> dict:
        other = "mem" if resource == "cpu" else "cpu"
        full = dataclasses.asdict(self.cfg.resource)
        rc = {k: v for k, v in full.items() if other not in k}
        return rc

    def _flags(self) -> dict:
        c = self.cfg
        return {"grow_only": c.grow_only, "shrink_only": c.shrink_only, "dry_run": c.dry_run,
                "create_mr": c.create_mr, "writeback_mode": getattr(c, "writeback_mode", None)}

    def _record_for(self, resource: str) -> dict:
        cur = (self.live or {}).get(resource) or {}
        fin = (self.final or {}).get(resource) or {}
        raw = (self.prom.get("raw") or {}).get(resource) or {}
        am = (self.prom.get("after_margin") or {}).get(resource) or {}
        stages = []
        ordered = [n for n in STAGES] + [n for n in self._order if n not in STAGES]
        for name in ordered:
            st = self._stages.get(name)
            if st is None or not st["evaluated"]:
                stages.append({"stage": name, "evaluated": False, "fired": False})
                continue
            b = (st["_before"] or {}).get(resource) if st["_before"] else None
            a = (st["_after"] or {}).get(resource) if st["_after"] else None
            fired = bool(st["fired"]) if name in ("health_gate", "source") else (b != a)
            stages.append({"stage": name, "evaluated": True, "fired": fired,
                           "before": b, "after": a, "detail": st.get("detail")})
        rec = {
            "schema": SCHEMA,
            "namespace": self.namespace, "workload": self.workload, "kind": self.kind,
            "container": self.container, "resource": resource, "unit": UNITS[resource],
            "outcome": self.outcome, "reason": self.reason or None,
            "changed": (self.final is not None
                        and (self.live is None or self.final[resource] != self.live[resource])),
            "current_request": cur.get("request"), "current_limit": cur.get("limit"),
            "prometheus_request_raw": raw.get("request"), "prometheus_limit_raw": raw.get("limit"),
            "recommended_request": fin.get("request"), "recommended_limit": fin.get("limit"),
            "request_delta_ratio": _ratio(fin.get("request"), cur.get("request")),
            "limit_delta_ratio": _ratio(fin.get("limit"), cur.get("limit")),
            "oom_bump_applied": self.oom_bump is not None if resource == "memory" else None,
            "config": self._config_for(resource),
            "flags": self._flags(),
            "inputs": {
                "prometheus": {"raw": raw or None, "after_margin": am or None,
                               "margins": (self.prom.get("margins") or {}).get(resource)},
                "health": self.health or None,
                "current": cur or None,
                "template": (self.template or {}).get(resource) if self.template else None,
                "oom": ({"prior_floor_bytes": self.oom_prior["floor_bytes"], "event": self.oom_event,
                         "bump": self.oom_bump} if resource == "memory" else None),
                "queries": self.queries or None,
            },
            "stages": stages,
            "emitted": (self.emitted or {}).get(resource) if self.emitted else None,
        }
        return rec


# ── active decision (the one the Prometheus query hook reports to) ────────────

_active: ContainerDecision | None = None


def _set_active(decision: ContainerDecision | None) -> None:
    global _active
    _active = decision


def note_query(kind: str, result: str, seconds: float, series: int | None) -> None:
    if _active is not None:
        _active.note_query(kind, result, seconds, series)


# ── emission ─────────────────────────────────────────────────────────────────

def begin(rec, container, cfg, *, live: dict | None = None,
          oom_state: dict | None = None) -> ContainerDecision:
    return ContainerDecision(rec, container, cfg, live=live, oom_state=oom_state)


def finalize(decisions: list[ContainerDecision], payload: list[dict]) -> None:
    """Close every decision against the emitted payload and emit its records."""
    by_name = {p.get("name"): p for p in payload}
    for d in decisions:
        d.finalize(by_name.get(d.container))
        _emit(d)
    _set_active(None)


def summary_message(record: dict) -> str:
    def v(x):
        return "—" if x is None else x
    guards = [s["stage"] for s in record["stages"]
              if s["evaluated"] and s["fired"] and s["stage"] not in ("health_gate", "source")]
    tail = f" guards={','.join(guards)}" if guards else ""
    return (f"[decision] {record['namespace']}/{record['workload']}/{record['container']} "
            f"{record['resource']} {record['outcome']}"
            f"{' (' + record['reason'] + ')' if record['reason'] else ''}: "
            f"request {v(record['current_request'])}→{v(record['recommended_request'])} "
            f"limit {v(record['current_limit'])}→{v(record['recommended_limit'])} "
            f"[{record['unit']}]{tail}")


def _emit(d: ContainerDecision) -> None:
    try:
        records = d.records()
        if _sink is not None:
            _sink.extend(records)
            return
        if not records_enabled():
            return
        for record in records:
            msg = summary_message(record)
            if _log_module.is_json():
                _log.info(msg, extra=record)
            else:
                _log.info("%s %s", msg, json.dumps(record, separators=(",", ":"), default=str))
    except Exception as exc:   # noqa: BLE001 — a record must never break the sync
        _log.debug("[decision] record dropped: %s", exc)
