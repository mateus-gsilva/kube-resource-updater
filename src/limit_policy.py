"""Limit policy: how a container's LIMIT is decided, per resource.

Pure functions applied by `_build_containers_payload` (src/writeback_webhook.py).
Motivation: runtimes that size themselves from the container limit at render
time (e.g. a JVM heap taken from the memory limit) must not see the limit move
under them, and admission policies commonly require limits >= requests.

Policies (per resource, cpu and memory):

  compute              the limit is whatever the Prometheus peak / multipliers
                       produced (the historical behaviour).
  raiseLimitsIfNeeded  the pod-template limit is the base (the template is
                       the source of truth, and where a switch away from
                       `compute` lands again); it is raised to request x ratio
                       only while the new request exceeds it (never below the
                       request, trimmed by the configured max-limit bound).
  keepLimits           no limit is computed: the pod keeps its template limit
                       and the request is clamped to it.

The admission webhook replaces a container's whole `limits` sub-tree whenever
the CR carries a non-empty one, so a kept limit is *pinned* (emitted with the
template value) whenever any other limit is emitted, and omitted otherwise.
`passthrough` reports which limits equal the template's own value.
"""
from __future__ import annotations

from src import log as _log_module
from src.writeback import _fmt_memory, _parse_cpu_m, _parse_memory_bytes

_log = _log_module.get(__name__)

COMPUTE = "compute"
RAISE = "raiseLimitsIfNeeded"
KEEP = "keepLimits"

_MIB = 1 << 20
MIN_RAISE_RATIO = 1.0
MAX_RAISE_RATIO = 10.0


def _safe_ratio(ratio) -> float:
    """Finite ratio inside [1, 10]; NaN/inf/garbage fall back to 1.0."""
    try:
        r = float(ratio)
    except (TypeError, ValueError):
        return MIN_RAISE_RATIO
    if r != r or r in (float("inf"), float("-inf")):
        return MIN_RAISE_RATIO if r != r else (MAX_RAISE_RATIO if r > 0 else MIN_RAISE_RATIO)
    return min(max(r, MIN_RAISE_RATIO), MAX_RAISE_RATIO)


def _parser(key: str):
    return _parse_cpu_m if key == "cpu" else _parse_memory_bytes


def _fmt(key: str, n: int) -> str:
    return f"{n}m" if key == "cpu" else _fmt_memory(str(n))


def _max_limit(bounds, key: str) -> int:
    if key == "cpu":
        return getattr(bounds, "max_cpu_limit_m", 0) or 0
    return (getattr(bounds, "max_memory_limit_mi", 0) or 0) * _MIB


def apply_limit_policy(
    res: dict,
    *,
    cpu_policy: str,
    memory_policy: str,
    raise_ratio: float,
    live: dict | None = None,
    template: dict | None = None,
    bounds,
    oom_limit_bytes: int = 0,
    emit_cpu_limits: bool = True,
) -> tuple[dict, set[str], list[str]]:
    """Apply the policies to `res`; return `(res, passthrough, notes)`.

    `template` is `{"requests": {...}, "limits": {...}}` of the pod-template
    container (`live`, the live CR container, is accepted for callers but the
    limit base is always the template). `oom_limit_bytes` is the
    memory limit an OOM bump or sticky floor imposes (0 = none): it raises a
    kept/preserved memory limit, because relieving the OOM is the point of the
    bump. `passthrough` holds the resources whose final limit equals the
    template's own value. `notes` are human-readable lines for the log.
    """
    raise_ratio = _safe_ratio(raise_ratio)
    out = {
        "requests": dict((res or {}).get("requests") or {}),
        "limits": dict((res or {}).get("limits") or {}),
    }
    passthrough: set[str] = set()
    notes: list[str] = []
    tmpl_limits = (template or {}).get("limits") or {}

    for key, policy in (("cpu", cpu_policy), ("memory", memory_policy)):
        if policy not in (RAISE, KEEP):
            continue
        if key == "cpu" and not emit_cpu_limits:
            # emitCpuLimits=false removes the CPU limit altogether; the
            # global switch wins over the policy, and with no limit in force
            # there is nothing to clamp the request against.
            out["limits"].pop("cpu", None)
            continue
        parse = _parser(key)
        tmpl = tmpl_limits.get(key)
        # Both policies start from the pod TEMPLATE limit: it is what runtimes
        # that size themselves from the limit were configured against, and it
        # is where a switch away from `compute` must land again. raiseLimits
        # only goes above it while the request needs it.
        base = tmpl
        base_n = parse(base) if base else 0
        limit_n, limit_s = base_n, (base if base_n else None)
        req = out["requests"].get(key)
        req_n = parse(req) if req else 0

        if policy == RAISE and limit_n and req_n > limit_n:
            target = int(-(-req_n * raise_ratio // 1))  # ceil
            ceiling = _max_limit(bounds, key)
            if ceiling:
                target = min(target, ceiling)
            limit_n = max(target, req_n)
            limit_s = _fmt(key, limit_n)
            notes.append(f"{key} limit raised {base} -> {limit_s} (request {req} exceeded it)")

        if key == "memory" and oom_limit_bytes > limit_n and (limit_n or oom_limit_bytes):
            limit_n = oom_limit_bytes
            limit_s = _fmt(key, limit_n)

        if policy == KEEP and limit_n and req_n > limit_n:
            out["requests"][key] = limit_s
            notes.append(f"{key} request {req} clamped to the kept limit {limit_s}")

        if limit_n:
            out["limits"][key] = limit_s
            if tmpl and parse(tmpl) == limit_n:
                passthrough.add(key)
        else:
            out["limits"].pop(key, None)
    return out, passthrough, notes


def ensure_limit_covers_request(res: dict) -> dict:
    """Last invariant on every emitted container: limit >= request.

    A pod whose request exceeds its limit is rejected by the apiserver after
    the webhook has mutated it, so this is enforced for every policy.
    """
    reqs = res.get("requests") or {}
    lims = res.get("limits") or {}
    fixed = dict(lims)
    for key in ("cpu", "memory"):
        parse = _parser(key)
        if reqs.get(key) and lims.get(key) and parse(lims[key]) < parse(reqs[key]):
            fixed[key] = reqs[key]
    if fixed == lims:
        return res
    out = dict(res)
    out["limits"] = fixed
    return out
