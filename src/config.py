"""
Process-wide configuration.

Single-cluster, single-Prometheus, single-Git-repo target. Per-namespace and
per-workload tunables live as annotations and are layered on top of this
Config by `src/overrides.py` when each workload is processed. The chart
ConfigMap is the only source of truth for cluster-wide defaults; the
deprecated env-var path stays around as a fallback for local development
(`Config.from_env`) and emits a warning when used in production.
"""
import logging
import math
import os
import re
from dataclasses import dataclass, field, fields
from pathlib import Path

_log = logging.getLogger(__name__)

# PromQL the sync runs before any work; it must return at least one series.
# A series the tool itself reads, so "answers but holds no data for this
# caller" (e.g. a wrong tenant) is caught. "" disables the check.
DEFAULT_SANITY_QUERY = "count(container_memory_working_set_bytes)"

CONFIG_FILE = "/etc/kube-resource-updater/config.yaml"


def _bool(val, default: bool = False) -> bool:
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        return val.lower() in ("1", "true", "yes")
    return default


def _parse_csv(val) -> list[str]:
    """Parse a CSV string into a list of stripped, non-empty entries.

    Mirrors `src/overrides._parse_skip_containers` so the helm-default and
    annotation-layer parsers agree on whitespace handling.
    """
    if not val:
        return []
    if isinstance(val, list):
        return [str(x).strip() for x in val if str(x).strip()]
    return [name.strip() for name in str(val).split(",") if name.strip()]


def _opt_float(val) -> "float | None":
    # Only an absent key (None) or empty string means "unset → fall back to
    # margin_fraction". An explicit 0 is a VALID margin (zero headroom) and
    # must be honored — the old `or val == 0 or val == "0"` arms silently
    # turned a deliberate `cpuRequestMargin: 0` into the 0.10 fallback.
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _hpa_mode(val) -> str:
    """Normalise an `hpaMode` value to its canonical spelling.

    An unrecognised value is returned unchanged so `Config.validate()` can
    reject it with the allowed list instead of the loader guessing.
    """
    from src.hpa import normalize_mode
    return normalize_mode(str(val if val is not None else "ignore")) or str(val)


# Spellings of "off" for `hpaScaleOutFloorWindow` (YAML 1.1 reads a bare `off` as false).
_WINDOW_OFF = ("", "0", "off", "false", "none", "no")


def _scale_out_window(val, default: str = "7d") -> str:
    """`hpaScaleOutFloorWindow`: a Prometheus duration, or "" when turned off ("0", "off",
    "", false). Anything else is kept as given so `Config.validate()` rejects it."""
    if val is None:
        return default
    v = str(val).strip()
    if v.lower() in _WINDOW_OFF or re.fullmatch(r"(0+(s|m|h|d|w|y))+", v):
        return ""
    return v


def _int_bound(val, default: int = 0, *, field: str = "") -> int:
    """Convert a ConfigMap value to an int, guarding against YAML bool coercion.

    YAML 1.1 parses unquoted ``true``/``false`` as Python bool. An operator
    who writes ``maxCpuRequestM: true`` (intending to "enable" the feature, not
    knowing that 0 = disabled) gets ``int(True) == 1``, which silently caps
    every workload to 1m CPU — a functional bomb that passes ``validate()``
    because the bounds check short-circuits on ``max_val == 0`` (disabled).

    This helper detects the bool case, emits a WARNING (so the operator sees
    the misconfiguration without an outright crash), and returns ``default``
    (0 = disabled, the safe fallback for all bound fields).
    """
    if isinstance(val, bool):
        _log.warning(
            "[config] %s: value %r is a boolean — YAML parsed an unquoted "
            "'true'/'false'. Numeric bound fields use 0 to mean 'disabled', "
            "not a boolean flag. Treating as %d (disabled). "
            "Quote the value (e.g. '%d') if you intended that exact number.",
            field or "bound field",
            val,
            default,
            int(val),
        )
        return default
    return int(val)


# Recommendation goal presets: (request percentile, request margin) per
# resource. "balanced" matches the built-in defaults while marginFraction
# stays 0.10 (it pins the request margin at 0.10 otherwise). CPU is compressible (a short peak above the request is throttled,
# not killed), so "savings" can sit lower than memory's; memory is not, so
# "reliability" goes to p99. Limits are untouched — they come from
# max_over_time, the limit margins and the OOM path.
GOAL_PRESETS: dict[str, dict[str, tuple[float, float]]] = {
    "cpu": {"savings": (0.80, 0.05), "balanced": (0.90, 0.10), "reliability": (0.95, 0.20)},
    "mem": {"savings": (0.85, 0.05), "balanced": (0.90, 0.10), "reliability": (0.99, 0.20)},
}
GOALS: tuple[str, ...] = ("savings", "balanced", "reliability")


def _goal(val) -> str:
    """Normalise a goal value: trimmed, lower-case; unset or "none" → ""."""
    if val is None:
        return ""
    v = str(val).strip().lower()
    return "" if v == "none" else v


# Keys of the helm layer the goal resolver needs, kept raw (explicit only).
_GOAL_LAYER_KEYS = ("cpuGoal", "cpuPercentile", "cpuRequestMargin",
                    "memGoal", "memPercentile", "memRequestMargin", "marginFraction")


def _goal_layer(raw: dict) -> dict:
    """The helm layer's explicitly-set goal-related keys, typed.

    Lets the annotation resolver apply "explicit beats goal at a layer, more
    specific layer wins" across helm, namespace and workload.
    """
    out: dict = {}
    for key in _GOAL_LAYER_KEYS:
        val = raw.get(key)
        if val is None or (val == "" and not key.endswith("Goal")):
            continue
        if key.endswith("Goal"):
            g = _goal(val)
            if g in GOALS:
                out[key] = g
            continue
        try:
            out[key] = float(val)
        except (TypeError, ValueError):
            continue
    return out


def _float_or(val, default: float) -> float:
    """float(val); an absent key or empty string means `default`."""
    if val is None or val == "":
        return default
    return float(val)


def _apply_goal(goal: str, resource: str, percentile: "float | None",
                margin: "float | None", default_percentile: float) -> "tuple[float, float | None]":
    """Fill the percentile / request margin a goal implies when not set explicitly.

    An explicit value (not None) always wins over the goal; an unknown goal
    is left for `Config.validate` to reject and changes nothing here.
    """
    preset = GOAL_PRESETS[resource].get(goal)
    if preset is None:
        return (default_percentile if percentile is None else percentile), margin
    return (preset[0] if percentile is None else percentile,
            preset[1] if margin is None else margin)


# ── Limit policy ──────────────────────────────────────────────────────────── #
LIMIT_POLICIES = ("compute", "raiseLimitsIfNeeded", "keepLimits")
_LIMIT_POLICY_BY_LOWER = {p.lower(): p for p in LIMIT_POLICIES}


def _limit_policy(val, default: "str | None" = "compute") -> "str | None":
    """Canonical limit-policy name (case-insensitive); unknown strings pass
    through unchanged so `Config.validate` can name them; empty -> `default`."""
    if val is None or str(val).strip() == "":
        return default
    raw = str(val).strip()
    return _LIMIT_POLICY_BY_LOWER.get(raw.lower(), raw)


# ── Prometheus access (headers / auth) ───────────────────────────────────── #
_HEADER_NAME_RE = re.compile(r"^[A-Za-z0-9!#$%&'*+.^_`|~-]+$")
_PROM_AUTH_ENV = (
    "PROMETHEUS_HEADERS",
    "PROMETHEUS_BEARER_TOKEN",
    "PROMETHEUS_BASIC_AUTH_USERNAME",
    "PROMETHEUS_BASIC_AUTH_PASSWORD",
)


def header_value_problem(value: str) -> str:
    """Why `value` is unusable as an HTTP header value ("" when fine).

    Mirrors what `requests` refuses (leading whitespace, CR/LF) plus what it
    would mangle or fail on later (trailing whitespace, other control
    characters, characters outside Latin-1). The message never contains the
    value — callers put the header NAME next to it.
    """
    if value != value.strip():
        return "has leading or trailing whitespace"
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        return "contains a control character (such as a line break)"
    if any(ord(ch) > 255 for ch in value):
        return "contains a character outside Latin-1"
    return ""


def _merge_prometheus_headers(cm_headers, env_json: str) -> "tuple[dict[str, str], list[str]]":
    """Merge ConfigMap headers with the Secret-sourced JSON object from env.

    Env wins per header name, compared case-insensitively (HTTP header names
    are). Returns `(headers, errors)`; a malformed value is reported, never
    raised, so `Config.validate` can print every problem at once.
    """
    errors: list[str] = []
    merged: dict[str, str] = {}
    if cm_headers:
        if isinstance(cm_headers, dict):
            merged.update({str(k): str(v) for k, v in cm_headers.items()})
            if any(str(k).lower() == "authorization" for k in cm_headers):
                errors.append(
                    "config.prometheusHeaders must not set Authorization — credentials come "
                    "only from a Secret (prometheus.bearerTokenKey / basicAuth*Key / headersKey)"
                )
        else:
            errors.append("config.prometheusHeaders must be a map of header name to value")
    if env_json and env_json.strip():
        try:
            import json
            extra = json.loads(env_json)
            if not isinstance(extra, dict):
                raise ValueError("not a JSON object")
            for k, v in extra.items():
                for existing in [m for m in merged if m.lower() == str(k).lower()]:
                    del merged[existing]
                merged[str(k)] = str(v)
        except ValueError as exc:
            errors.append(f"PROMETHEUS_HEADERS is not a JSON object of header name to value ({exc})")
    return merged, errors


def scrape_interval_problem(value: str) -> str:
    """What is wrong with a configured `scrapeInterval` ("" when it is fine or unset).

    Same grammar and the same band as the detected value (`prometheus.py`): a
    Prometheus duration, 5s to 2m. Anything outside it is almost certainly a typo
    (`10` without a unit, `10m` for `10s`), and a wrong subquery step silently
    misaligns every CPU limit estimate, so it is refused instead of clamped.
    """
    value = (value or "").strip()
    if not value:
        return ""
    from .prometheus import _DURATION_RE, _SCRAPE_INTERVAL_MAX_S, _SCRAPE_INTERVAL_MIN_S, _parse_duration_seconds
    if not _DURATION_RE.match(value):
        return (f"config.scrapeInterval = {value!r} is not a duration "
                "(a number and a unit, e.g. \"10s\" or \"1m30s\")")
    secs = _parse_duration_seconds(value)
    if not _SCRAPE_INTERVAL_MIN_S <= secs <= _SCRAPE_INTERVAL_MAX_S:
        return (f"config.scrapeInterval = {value!r} is outside the supported "
                f"{_SCRAPE_INTERVAL_MIN_S}s to {_SCRAPE_INTERVAL_MAX_S}s range")
    return ""


def _prometheus_access_kwargs(cm_headers, sanity_query, scrape_interval=None) -> dict:
    """`Config` kwargs for the Prometheus access block (ConfigMap + env)."""
    headers, errors = _merge_prometheus_headers(cm_headers, os.environ.get("PROMETHEUS_HEADERS", ""))
    return dict(
        prometheus_headers=headers,
        prometheus_bearer_token=os.environ.get("PROMETHEUS_BEARER_TOKEN", "").strip(),
        # Stripped like the bearer token: Secrets made with --from-file carry a
        # trailing newline that would otherwise corrupt the credential.
        prometheus_basic_username=os.environ.get("PROMETHEUS_BASIC_AUTH_USERNAME", "").strip(),
        prometheus_basic_password=os.environ.get("PROMETHEUS_BASIC_AUTH_PASSWORD", "").strip(),
        # None (key absent) keeps the default; an explicit "" disables the guard.
        prometheus_sanity_query=(DEFAULT_SANITY_QUERY if sanity_query is None else str(sanity_query).strip()),
        prometheus_scrape_interval=("" if scrape_interval is None else str(scrape_interval).strip()),
        prometheus_auth_errors=errors,
    )


@dataclass
class ResourceConfig:
    """Parameters for resource recommendations (Prometheus source) and global bounds.

    Prometheus is the only resource source the tool supports; the legacy VPA
    path was removed when the webhook architecture landed. The
    `RESOURCE_SOURCE` env var and `resourceSource` ConfigMap key were the
    branch selectors for that path and are now ignored — left as a
    hand-edited ConfigMap they parse to a deprecation warning at startup
    via the unknown-key path, but a freshly-rendered chart no longer emits
    them.
    """
    cpu_percentile: float = 0.90
    mem_percentile: float = 0.90
    cpu_request_window: str = "3d"
    mem_request_window: str = "8d"
    cpu_limit_window: str = "7d"
    mem_limit_window: str = "7d"
    margin_fraction: float = 0.10
    cpu_request_margin: "float | None" = None
    mem_request_margin: "float | None" = None
    cpu_limit_margin: "float | None" = None
    mem_limit_margin: "float | None" = None
    round_values: bool = False
    cpu_limit_multiplier: float = 4.0
    memory_limit_multiplier: float = 3.0
    # global bounds — 0 means disabled
    min_cpu_request_m: int = 0
    min_memory_request_mi: int = 0
    max_cpu_request_m: int = 0
    max_memory_request_mi: int = 0
    max_cpu_limit_m: int = 0
    max_memory_limit_mi: int = 0
    # OOM-aware. When enabled, sync
    # detects OOMKilled events on opted-in workloads at run time and
    # bumps memory limit/request to `pod.limit × oom_bump_factor`.
    # See `src/writeback_webhook._apply_oom_bump`.
    oom_detection_enabled: bool = True
    oom_bump_factor: float = 1.5
    # Floor stickiness. When False, fresh OOMs still bump
    # this sync's CR but the result is NOT recorded as a sticky floor on
    # the CR — subsequent syncs return to Prom-driven sizing. Toggleable
    # per-workload via annotation `kube-resource-updater.oomFloorEnabled`.
    oom_floor_enabled: bool = True
    # Minimum CPU for cold-start OOM path. When Prometheus has
    # no history for a container and a fresh OOM event forces a synthesized
    # resource block, this value replaces the bare 1m default, preventing
    # immediate CPU throttle and readiness failure on restart.
    # Configurable via env COLD_START_CPU_FLOOR_M or ConfigMap coldStartCpuFloorM.
    cold_start_cpu_floor_m: int = 10
    # ── Memory safety (all off by default; see docs/reference.md "Memory safety") ──
    # Long peak window. "" = off. With e.g. "30d" the emitted memory LIMIT is never
    # below max_over_time(working_set[window]) x (1 + mem_peak_margin), so a peak that
    # left the 7d limit window (a monthly job) cannot be shrunk away. The request is
    # not touched. Uses whatever history exists when the window is longer than the
    # retention; never fails the sync.
    mem_peak_window: str = ""
    mem_peak_margin: float = 0.10
    # Near-miss: a working set that reached this percent of the memory limit the pods
    # ran with, inside the memory request window, counts as a soft OOM and takes the
    # OOM bump path (same factor, same sticky floor, history entry tagged `near-miss`).
    # 0 = off. Fractions are percent (95 = 95%).
    mem_near_miss_percent: float = 0.0
    # What the near-miss ratio is measured on: `rss` (default; page cache is reclaimable and
    # never OOMs, a cache-heavy working set would otherwise ratchet the floor) or `working_set`.
    mem_near_miss_signal: str = "rss"
    # Floor decay (opt-in). After this many days without an OOM / near-miss the sticky
    # `oom-floor` may step down by `oom_floor_decay_step_percent` per sync, never below
    # the long peak bound or the computed recommendation. A new event doubles the
    # delay (`oom-decay-backoff`), capped at 8x. 0 = never decay.
    oom_floor_decay_days: float = 0.0
    oom_floor_decay_step_percent: float = 10.0
    # Once the decay delay has passed, a floor steps down at most once per this many hours
    # (measured from the `oom-floor-decayed-at` stamp), however often the sync runs. 0 = every sync.
    oom_floor_decay_step_interval_hours: float = 24.0
    # ── Throttle-aware CPU (off by default) ──
    # p95 of throttled_periods / periods over the CPU limit window above this percent
    # raises the CPU limit by `cpu_throttle_bump_factor` from the limit the pods run
    # with, as a sticky `throttle-floor`. 0 = off.
    cpu_throttle_threshold_percent: float = 0.0
    cpu_throttle_bump_factor: float = 1.25
    # Bumps in a row, without the throttling clearing, before the sync stops raising the CPU limit
    # and flags the container `throttle-investigation-required` (a limit that does not cure the
    # throttling is not the problem).
    cpu_throttle_max_bumps: int = 3
    # Days without a throttle bump before the throttle floor may decay (same step
    # percent as the OOM floor). 0 = never decay.
    cpu_throttle_floor_decay_days: float = 0.0
    # Time budget (seconds) of the whole safety-query phase of a sync: the long peak, near-miss and
    # throttle queries. When it runs out the remaining containers get no signal (one warning), and
    # the sync carries on. 0 = no budget. Global only.
    safety_query_budget_seconds: int = 600
    # Sample-quality gates (see src/health.py). When a workload's pods were
    # crash-looping during the sample window, or the percentile is backed by
    # too few points, the recommendation is NOT recomputed and the values
    # already committed to the CR are preserved.
    health_gate_enabled: bool = True
    # Restarts tolerated inside the widest request window before the
    # recommendation is held. One eviction, node drain or isolated OOM in a
    # multi-day window is noise; three is a pattern. 0 disables the gate.
    max_restarts_in_window: int = 3
    # Fraction of the window's evaluation points that must carry data before
    # a percentile is trusted. At the default 8d memory window this means
    # ~2 days of history — enough to reject the "deployed 20 minutes ago"
    # case without holding back workloads that have genuinely been running
    # for a couple of days. 0 disables the gate.
    min_sample_coverage: float = 0.25
    # When False, `limits.cpu` is never written into a ResourceOverride (and
    # one an existing CR carries is dropped on the next sync). The webhook
    # replaces each patched container's `limits` sub-tree with the CR's, so
    # pods end up with no CPU limit at all — CPU is then bounded by requests
    # (CFS shares) instead of a hard quota that throttles bursts.
    emit_cpu_limits: bool = True
    # Largest move one sync may make on any request/limit, in percent of the
    # current baseline (live CR value; else the pod-template value; else no
    # clamp). 0 disables. OOM-driven memory increases are exempt upward.
    max_change_percent: float = 0.0
    # Minimum hours between two non-OOM changes of one workload's CR,
    # measured from the CR's `last-changed` annotation. 0 disables.
    cooldown_hours: float = 0.0
    # Recommendation goal per resource ("" | savings | balanced |
    # reliability). Resolved into the percentile / request margin at load
    # time (see GOAL_PRESETS); kept here for logging and validation.
    cpu_goal: str = ""
    mem_goal: str = ""
    # Apply thresholds — a deadband. A workload's CR changes only when some
    # container's CPU change is >= BOTH min_cpu_change_m AND
    # min_cpu_change_percent, or its memory change is >= BOTH memory
    # thresholds. All 0 = disabled; a resource whose two thresholds are 0 is
    # not gated.
    min_cpu_change_m: int = 0
    min_cpu_change_percent: float = 0.0
    min_memory_change_mi: int = 0
    min_memory_change_percent: float = 0.0
    # Explicitly-set goal-related keys of the helm layer (see `_goal_layer`).
    goal_layer: dict = field(default_factory=dict, repr=False, compare=False)

    @property
    def apply_thresholds_enabled(self) -> bool:
        return bool(self.min_cpu_change_m or self.min_cpu_change_percent
                    or self.min_memory_change_mi or self.min_memory_change_percent)

    # ── Limit policy ─────────────────────────────────────────────────────
    # How a container's LIMIT is decided, per resource (see
    # docs/reference.md "Limit policy"):
    #   compute              limits come from the Prometheus peak / multipliers
    #   raiseLimitsIfNeeded  start from the pod-template limit; only while the
    #                        new request exceeds it, raise it to
    #                        request x limit_raise_ratio
    #   keepLimits           never emit a limit; the pod keeps its template
    #                        limit and the request is clamped to it
    # `limit_policy` is the default for both resources; the per-resource
    # fields (None = inherit) override it.
    limit_policy: str = "compute"
    cpu_limit_policy: "str | None" = None
    memory_limit_policy: "str | None" = None
    limit_raise_ratio: float = 1.0

    @property
    def effective_cpu_limit_policy(self) -> str:
        return self.cpu_limit_policy or self.limit_policy

    @property
    def effective_memory_limit_policy(self) -> str:
        return self.memory_limit_policy or self.limit_policy

    # ── HPA-aware rightsizing (see src/hpa.py) ───────────────────────────
    # How to treat an autoscaler (HPA) that scales the workload on a
    # `Utilization` target (a percentage of the pod's request): `adjust`
    # moves the target so the scale point request x target stays
    # put; `preserve` clamps the request instead; `preserveUnlessUnder-
    # Provisioned` is `preserve` except it lets requests grow when the HPA is
    # saturated at maxReplicas; `ignore` rightsizes as if no HPA existed.
    hpa_mode: str = "ignore"
    # Bounds (percent) for a target the tool is willing to write.
    hpa_target_min: int = 50
    hpa_target_max: int = 90
    # Never touch the requests of the resources an HPA scales on.
    hpa_skip_scaled_resources: bool = False
    # When the needed target is out of bounds, the scale point may drop only
    # while it stays at least this fraction above observed usage.
    hpa_scale_point_headroom: float = 0.2
    # The usage that headroom is checked against: the workload's load as the HPA sees it at
    # minReplicas (the percentile of the summed usage across pods / minReplicas), never less
    # than the per-pod usage. Off = the per-pod usage alone (the 0.5.0 behaviour).
    hpa_headroom_load_signal: bool = True
    # Scale-out floor (cpu, adjust mode): when the autoscaler ran more replicas than its
    # minReplicas inside this window, the cpu request is not lowered below the request its
    # scale point was anchored on. A Prometheus duration; "" = off.
    hpa_scale_out_floor_window: str = "7d"
    # A recomputed target within this many points of the one in effect is not
    # written (the scale point is anchored, so skipping never accumulates).
    hpa_target_deadband: int = 2
    # A request move the HPA step makes that is within this percent of the live request
    # (and within 5m CPU / 8Mi memory, whichever is larger) is not made: the step sizes
    # around the pods' running requests, which follow what it wrote, so without it the
    # request would crawl by a few millicores every sync. 0 = always follow.
    hpa_request_deadband_percent: float = 2.0
    # How long the scale-point anchor outlives the autoscaler it came from
    # (absent, no cpu/memory metric, or hpaMode ignore). 0 = no grace.
    hpa_anchor_retention_hours: float = 168.0

    @property
    def effective_cpu_request_margin(self) -> float:
        return self.cpu_request_margin if self.cpu_request_margin is not None else self.margin_fraction

    @property
    def effective_mem_request_margin(self) -> float:
        return self.mem_request_margin if self.mem_request_margin is not None else self.margin_fraction

    @property
    def effective_cpu_limit_margin(self) -> float:
        return self.cpu_limit_margin if self.cpu_limit_margin is not None else self.margin_fraction

    @property
    def effective_mem_limit_margin(self) -> float:
        return self.mem_limit_margin if self.mem_limit_margin is not None else self.margin_fraction

    def bounds(self) -> dict:
        return dict(
            min_cpu_request_m=self.min_cpu_request_m,
            min_memory_request_mi=self.min_memory_request_mi,
            max_cpu_request_m=self.max_cpu_request_m,
            max_memory_request_mi=self.max_memory_request_mi,
            max_cpu_limit_m=self.max_cpu_limit_m,
            max_memory_limit_mi=self.max_memory_limit_mi,
            round_values=self.round_values,
        )

    @classmethod
    def from_dict(cls, d: dict) -> "ResourceConfig":
        cpu_goal = _goal(d.get("cpuGoal"))
        mem_goal = _goal(d.get("memGoal"))
        cpu_raw = d.get("cpuPercentile")
        mem_raw = d.get("memPercentile")
        cpu_percentile, cpu_request_margin = _apply_goal(
            cpu_goal, "cpu", None if cpu_raw in (None, "") else float(cpu_raw),
            _opt_float(d.get("cpuRequestMargin")), 0.90)
        mem_percentile, mem_request_margin = _apply_goal(
            mem_goal, "mem", None if mem_raw in (None, "") else float(mem_raw),
            _opt_float(d.get("memRequestMargin")), 0.90)
        return cls(
            cpu_percentile=cpu_percentile,
            mem_percentile=mem_percentile,
            cpu_request_window=str(d.get("cpuRequestWindow", "3d")),
            mem_request_window=str(d.get("memRequestWindow", "8d")),
            cpu_limit_window=str(d.get("cpuLimitWindow", "7d")),
            mem_limit_window=str(d.get("memLimitWindow", "7d")),
            margin_fraction=_float_or(d.get("marginFraction"), 0.10),
            cpu_request_margin=cpu_request_margin,
            mem_request_margin=mem_request_margin,
            cpu_limit_margin=_opt_float(d.get("cpuLimitMargin")),
            mem_limit_margin=_opt_float(d.get("memLimitMargin")),
            round_values=_bool(d.get("roundValues", False)),
            cpu_limit_multiplier=float(d.get("cpuLimitMultiplier", "4")),
            memory_limit_multiplier=float(d.get("memoryLimitMultiplier", "3")),
            min_cpu_request_m=_int_bound(d.get("minCpuRequestM", 0), field="minCpuRequestM"),
            min_memory_request_mi=_int_bound(d.get("minMemoryRequestMi", 0), field="minMemoryRequestMi"),
            max_cpu_request_m=_int_bound(d.get("maxCpuRequestM", 0), field="maxCpuRequestM"),
            max_memory_request_mi=_int_bound(d.get("maxMemoryRequestMi", 0), field="maxMemoryRequestMi"),
            max_cpu_limit_m=_int_bound(d.get("maxCpuLimitM", 0), field="maxCpuLimitM"),
            max_memory_limit_mi=_int_bound(d.get("maxMemoryLimitMi", 0), field="maxMemoryLimitMi"),
            # OOM-aware. Read from env so the chart toggle
            # propagates without re-rendering ConfigMap; default true so a
            # bare install protects against OOM traps out of the box.
            # `bumpFactor < 1.0` would shrink memory on each OOM; clamp
            # at startup with warning to prevent operator footgun.
            oom_detection_enabled=_bool(
                os.environ.get("OOM_DETECTION_ENABLED", "true"), default=True),
            oom_bump_factor=max(
                float(os.environ.get("OOM_BUMP_FACTOR", "1.5")),
                1.0,
            ),
            oom_floor_enabled=_bool(
                os.environ.get("OOM_FLOOR_ENABLED", "true"), default=True),
            mem_peak_window=str(d.get("memPeakWindow") or "").strip(),
            mem_peak_margin=_float_or(d.get("memPeakMargin"), 0.10),
            mem_near_miss_percent=float(d.get("memNearMissPercent", 0) or 0),
            mem_near_miss_signal=str(d.get("memNearMissSignal") or "rss").strip(),
            oom_floor_decay_days=float(d.get("oomFloorDecayDays", 0) or 0),
            oom_floor_decay_step_percent=_float_or(d.get("oomFloorDecayStepPercent"), 10.0),
            oom_floor_decay_step_interval_hours=_float_or(d.get("oomFloorDecayStepIntervalHours"), 24.0),
            cpu_throttle_threshold_percent=float(d.get("cpuThrottleThresholdPercent", 0) or 0),
            cpu_throttle_bump_factor=_float_or(d.get("cpuThrottleBumpFactor"), 1.25),
            cpu_throttle_max_bumps=int(float(d.get("cpuThrottleMaxBumps") or 3)),
            cpu_throttle_floor_decay_days=float(d.get("cpuThrottleFloorDecayDays", 0) or 0),
            safety_query_budget_seconds=int(float(_float_or(d.get("safetyQueryBudgetSeconds"), 600))),
            cold_start_cpu_floor_m=_int_bound(d.get("coldStartCpuFloorM", 10), default=10, field="coldStartCpuFloorM"),
            health_gate_enabled=_bool(d.get("healthGateEnabled", True), default=True),
            max_restarts_in_window=_int_bound(
                d.get("maxRestartsInWindow", 3), default=3, field="maxRestartsInWindow"),
            min_sample_coverage=float(d.get("minSampleCoverage", "0.25")),
            emit_cpu_limits=_bool(d.get("emitCpuLimits", True), default=True),
            max_change_percent=float(d.get("maxChangePercent", 0) or 0),
            cooldown_hours=float(d.get("cooldownHours", 0) or 0),
            cpu_goal=cpu_goal,
            mem_goal=mem_goal,
            min_cpu_change_m=_int_bound(d.get("minCpuChangeM", 0) or 0, field="minCpuChangeM"),
            min_cpu_change_percent=float(d.get("minCpuChangePercent", 0) or 0),
            min_memory_change_mi=_int_bound(
                d.get("minMemoryChangeMi", 0) or 0, field="minMemoryChangeMi"),
            min_memory_change_percent=float(d.get("minMemoryChangePercent", 0) or 0),
            goal_layer=_goal_layer(d),
            limit_policy=_limit_policy(d.get("limitPolicy")),
            cpu_limit_policy=_limit_policy(d.get("cpuLimitPolicy"), default=None),
            memory_limit_policy=_limit_policy(d.get("memoryLimitPolicy"), default=None),
            limit_raise_ratio=float(d.get("limitRaiseRatio", 1.0) or 1.0),
            # HPA-aware (grouped; see src/hpa.py)
            hpa_mode=_hpa_mode(d.get("hpaMode", "ignore")),
            hpa_target_min=_int_bound(d.get("hpaTargetMin", 50), default=50, field="hpaTargetMin"),
            hpa_target_max=_int_bound(d.get("hpaTargetMax", 90), default=90, field="hpaTargetMax"),
            hpa_skip_scaled_resources=_bool(d.get("hpaSkipScaledResources", False)),
            hpa_scale_point_headroom=float(d.get("hpaScalePointHeadroom", 0.2)),
            hpa_headroom_load_signal=_bool(d.get("hpaHeadroomLoadSignal", True), default=True),
            hpa_scale_out_floor_window=_scale_out_window(d.get("hpaScaleOutFloorWindow", "7d")),
            hpa_target_deadband=_int_bound(d.get("hpaTargetDeadband", 2), default=2, field="hpaTargetDeadband"),
            hpa_request_deadband_percent=float(d.get("hpaRequestDeadbandPercent", 2.0)),
            hpa_anchor_retention_hours=float(d.get("hpaAnchorRetentionHours", 168)),
        )

    @classmethod
    def from_env(cls) -> "ResourceConfig":
        env = os.environ
        cpu_goal = _goal(env.get("CPU_GOAL"))
        mem_goal = _goal(env.get("MEM_GOAL"))
        cpu_percentile, cpu_request_margin = _apply_goal(
            cpu_goal, "cpu",
            float(env["CPU_PERCENTILE"]) if env.get("CPU_PERCENTILE") else None,
            float(env["CPU_REQUEST_MARGIN"]) if env.get("CPU_REQUEST_MARGIN") else None, 0.90)
        mem_percentile, mem_request_margin = _apply_goal(
            mem_goal, "mem",
            float(env["MEM_PERCENTILE"]) if env.get("MEM_PERCENTILE") else None,
            float(env["MEM_REQUEST_MARGIN"]) if env.get("MEM_REQUEST_MARGIN") else None, 0.90)
        return cls(
            cpu_percentile=cpu_percentile,
            mem_percentile=mem_percentile,
            cpu_request_window=os.environ.get("CPU_REQUEST_WINDOW", "3d"),
            mem_request_window=os.environ.get("MEM_REQUEST_WINDOW", "8d"),
            cpu_limit_window=os.environ.get("CPU_LIMIT_WINDOW", "7d"),
            mem_limit_window=os.environ.get("MEM_LIMIT_WINDOW", "7d"),
            margin_fraction=float(os.environ.get("MARGIN_FRACTION", "0.10")),
            cpu_request_margin=cpu_request_margin,
            mem_request_margin=mem_request_margin,
            cpu_limit_margin=float(os.environ["CPU_LIMIT_MARGIN"]) if os.environ.get("CPU_LIMIT_MARGIN") else None,
            mem_limit_margin=float(os.environ["MEM_LIMIT_MARGIN"]) if os.environ.get("MEM_LIMIT_MARGIN") else None,
            round_values=os.environ.get("ROUND_VALUES", "false").lower() in ("1", "true", "yes"),
            cpu_limit_multiplier=float(os.environ.get("CPU_LIMIT_MULTIPLIER", "4")),
            memory_limit_multiplier=float(os.environ.get("MEMORY_LIMIT_MULTIPLIER", "3")),
            min_cpu_request_m=int(os.environ.get("MIN_CPU_REQUEST_M", "0")),
            min_memory_request_mi=int(os.environ.get("MIN_MEMORY_REQUEST_MI", "0")),
            max_cpu_request_m=int(os.environ.get("MAX_CPU_REQUEST_M", "0")),
            max_memory_request_mi=int(os.environ.get("MAX_MEMORY_REQUEST_MI", "0")),
            max_cpu_limit_m=int(os.environ.get("MAX_CPU_LIMIT_M", "0")),
            max_memory_limit_mi=int(os.environ.get("MAX_MEMORY_LIMIT_MI", "0")),
            oom_detection_enabled=os.environ.get("OOM_DETECTION_ENABLED", "true").lower() in ("1", "true", "yes"),
            oom_bump_factor=max(
                float(os.environ.get("OOM_BUMP_FACTOR", "1.5")),
                1.0,
            ),
            oom_floor_enabled=os.environ.get("OOM_FLOOR_ENABLED", "true").lower() in ("1", "true", "yes"),
            mem_peak_window=os.environ.get("MEM_PEAK_WINDOW", "").strip(),
            mem_peak_margin=_float_or(os.environ.get("MEM_PEAK_MARGIN") or None, 0.10),
            mem_near_miss_percent=float(os.environ.get("MEM_NEAR_MISS_PERCENT", "0") or 0),
            mem_near_miss_signal=(os.environ.get("MEM_NEAR_MISS_SIGNAL") or "rss").strip(),
            oom_floor_decay_days=float(os.environ.get("OOM_FLOOR_DECAY_DAYS", "0") or 0),
            oom_floor_decay_step_percent=_float_or(os.environ.get("OOM_FLOOR_DECAY_STEP_PERCENT") or None, 10.0),
            oom_floor_decay_step_interval_hours=_float_or(
                os.environ.get("OOM_FLOOR_DECAY_STEP_INTERVAL_HOURS") or None, 24.0),
            cpu_throttle_threshold_percent=float(os.environ.get("CPU_THROTTLE_THRESHOLD_PERCENT", "0") or 0),
            cpu_throttle_bump_factor=_float_or(os.environ.get("CPU_THROTTLE_BUMP_FACTOR") or None, 1.25),
            cpu_throttle_max_bumps=int(float(os.environ.get("CPU_THROTTLE_MAX_BUMPS") or 3)),
            cpu_throttle_floor_decay_days=float(os.environ.get("CPU_THROTTLE_FLOOR_DECAY_DAYS", "0") or 0),
            safety_query_budget_seconds=int(float(os.environ.get("SAFETY_QUERY_BUDGET_SECONDS") or 600)),
            cold_start_cpu_floor_m=int(os.environ.get("COLD_START_CPU_FLOOR_M", "10")),
            health_gate_enabled=os.environ.get("HEALTH_GATE_ENABLED", "true").lower() in ("1", "true", "yes"),
            max_restarts_in_window=int(os.environ.get("MAX_RESTARTS_IN_WINDOW", "3")),
            min_sample_coverage=float(os.environ.get("MIN_SAMPLE_COVERAGE", "0.25")),
            emit_cpu_limits=os.environ.get("EMIT_CPU_LIMITS", "true").lower() in ("1", "true", "yes"),
            max_change_percent=float(os.environ.get("MAX_CHANGE_PERCENT", "0") or 0),
            cooldown_hours=float(os.environ.get("COOLDOWN_HOURS", "0") or 0),
            cpu_goal=cpu_goal,
            mem_goal=mem_goal,
            min_cpu_change_m=int(env.get("MIN_CPU_CHANGE_M", "0") or 0),
            min_cpu_change_percent=float(env.get("MIN_CPU_CHANGE_PERCENT", "0") or 0),
            min_memory_change_mi=int(env.get("MIN_MEMORY_CHANGE_MI", "0") or 0),
            min_memory_change_percent=float(env.get("MIN_MEMORY_CHANGE_PERCENT", "0") or 0),
            goal_layer=_goal_layer({
                "cpuGoal": env.get("CPU_GOAL"), "memGoal": env.get("MEM_GOAL"),
                "cpuPercentile": env.get("CPU_PERCENTILE") or None,
                "memPercentile": env.get("MEM_PERCENTILE") or None,
                "cpuRequestMargin": env.get("CPU_REQUEST_MARGIN") or None,
                "memRequestMargin": env.get("MEM_REQUEST_MARGIN") or None,
                "marginFraction": env.get("MARGIN_FRACTION") or None,
            }),
            limit_policy=_limit_policy(os.environ.get("LIMIT_POLICY")),
            cpu_limit_policy=_limit_policy(os.environ.get("CPU_LIMIT_POLICY"), default=None),
            memory_limit_policy=_limit_policy(os.environ.get("MEMORY_LIMIT_POLICY"), default=None),
            limit_raise_ratio=float(os.environ.get("LIMIT_RAISE_RATIO", "1.0") or 1.0),
            # HPA-aware (grouped; see src/hpa.py)
            hpa_mode=_hpa_mode(os.environ.get("HPA_MODE", "ignore")),
            hpa_target_min=int(os.environ.get("HPA_TARGET_MIN", "50")),
            hpa_target_max=int(os.environ.get("HPA_TARGET_MAX", "90")),
            hpa_skip_scaled_resources=os.environ.get("HPA_SKIP_SCALED_RESOURCES", "false").lower() in ("1", "true", "yes"),
            hpa_scale_point_headroom=float(os.environ.get("HPA_SCALE_POINT_HEADROOM", "0.2")),
            hpa_headroom_load_signal=os.environ.get("HPA_HEADROOM_LOAD_SIGNAL", "true").lower() in ("1", "true", "yes"),
            hpa_scale_out_floor_window=_scale_out_window(os.environ.get("HPA_SCALE_OUT_FLOOR_WINDOW", "7d")),
            hpa_target_deadband=int(os.environ.get("HPA_TARGET_DEADBAND", "2")),
            hpa_request_deadband_percent=float(os.environ.get("HPA_REQUEST_DEADBAND_PERCENT", "2")),
            hpa_anchor_retention_hours=float(os.environ.get("HPA_ANCHOR_RETENTION_HOURS", "168")),
        )


@dataclass
class MrConfig:
    """Metadata applied to every GitLab Merge Request the tool opens.

    Fields default to "do nothing" — empty string for the CSVs and the
    historical hardcoded `remove_source_branch=True` for that bool. Any
    field left at its default is omitted from the API payload, so a bare
    chart install opens MRs that look identical to the pre-1.7.0 ones.

    Username CSVs (`assignees`, `reviewers`) are resolved to numeric user
    IDs via `GET /api/v4/users?username=…` once per sync — GitLab's MR
    API only accepts IDs. Unknown usernames log a warning and are dropped
    so a typo'd reviewer never blocks the MR from opening.
    """
    assignees: list[str] = field(default_factory=list)
    reviewers: list[str] = field(default_factory=list)
    labels: list[str] = field(default_factory=list)
    squash: bool = False
    remove_source_branch: bool = True
    # Source branch the tool force-pushes and opens the MR/PR from. Give each
    # cluster its own when several share one gitops repo.
    work_branch: str = "resource-updater/sync"


@dataclass
class CrWritebackConfig:
    """Where the tool writes ResourceOverride CR files.

    Required: repo_url and path. branch defaults to 'main'. The chart's
    Helm `required` template function blocks `helm install/upgrade` when
    repo_url or path is empty; this dataclass re-validates at runtime
    (Config.validate()) as defence in depth against ConfigMap edits
    after install.
    """
    repo_url: str = ""
    branch: str = "main"
    path: str = ""


@dataclass
class Config:
    gitlab_url: str
    gitlab_token: str
    gitlab_username: str
    git_author_name: str
    git_author_email: str
    dry_run: bool
    create_mr: bool
    min_cpu_limit_m: int
    min_memory_limit_mi: int
    prometheus_url: str
    resource: ResourceConfig
    cr_writeback: CrWritebackConfig
    mr: MrConfig = field(default_factory=MrConfig)
    grow_only: bool = False
    shrink_only: bool = False
    log_level: str = "INFO"
    log_format: str = "text"
    log_color: str = "auto"
    # Cluster-wide default container-skip list. Empty by default — the
    # project ships no curated sidecar list (vendor names drift; we'd
    # rather operators write the names they actually run).  Per-namespace
    # and per-workload `kube-resource-updater.skipContainers` annotations
    # override this through the same hierarchy as everything else.
    skip_containers: list[str] = field(default_factory=list)
    # Provider-agnostic git credentials.
    # These are the canonical fields — the legacy gitlab_* counterparts above
    # remain populated for backward-compat with anything that reads them.
    # provider construction in main.cmd_sync uses these generic fields.
    git_token: str = ""
    git_provider: str = ""      # ""|"auto"|"gitlab"|"github"
    git_api_url: str = ""       # override; empty → provider default
    git_username: str = "oauth2"
    # GitHub App auth (alternative to git_token for the github provider).
    # appId + installationId identify the App installation; the PEM private key
    # signs the App JWT that is exchanged for a short-lived installation token.
    # All three from env (GITHUB_APP_ID / GITHUB_APP_INSTALLATION_ID /
    # GITHUB_APP_PRIVATE_KEY); the key is sourced from a Secret, never the CM.
    git_app_id: str = ""
    git_installation_id: str = ""
    git_app_private_key: str = ""
    # Where rendered ResourceOverrides go. "gitops" (default) commits them to
    # crWriteback.repoUrl for a GitOps engine to apply; "direct" server-side
    # applies them to the cluster API and records the audit trail on the CR
    # (annotations + Kubernetes Events) instead of in git history.
    writeback_mode: str = "gitops"
    # Direct mode only: take over CRs whose `spec` another field manager owns
    # (e.g. still applied by Argo CD). Off by default — such CRs are skipped
    # with an error; turn on for one deliberate migration sync.
    direct_adopt_foreign_crs: bool = False
    # Namespace selection on top of the `enabled` Namespace annotation. A
    # namespace is managed when annotated "true" OR listed in
    # include_namespaces (or default_enabled), and is not listed in
    # exclude_namespaces and not annotated "false". Entries are exact names or
    # `*` / `?` globs. See src/namespaces.py.
    include_namespaces: list[str] = field(default_factory=list)
    exclude_namespaces: list[str] = field(default_factory=list)
    default_enabled: bool = False
    # Namespace the release runs in (chart-injected). Never managed, even when
    # annotated — the webhook excludes it from admission.
    release_namespace: str = ""
    # Name of the Helm release (chart-injected). With `release_namespace` it
    # identifies the release in the owner label every CR carries
    # (`kube-resource-updater.io/owner`, see src/owner.py), so two releases in one
    # cluster never prune each other's ResourceOverrides. Empty outside the chart.
    release_name: str = ""
    # `config.owner`: the owner label value to use instead of
    # `<releaseName>.<releaseNamespace>`, so a renamed / reinstalled / moved release keeps
    # the identity its CRs already carry. Empty = derive it from the release.
    release_owner: str = ""
    # `config.adoptOwners`: owner values of former identities. CRs carrying one of them
    # are adopted (relabelled to the current owner, pruned when orphaned), only inside
    # the selected namespaces.
    adopt_owners: list[str] = field(default_factory=list)
    # ── Prometheus access ────────────────────────────────────────────────
    # Static request headers for every Prometheus call (e.g. a multi-tenant
    # `X-Tenant-Id`), merged from `config.prometheusHeaders` (ConfigMap,
    # plain values) and the PROMETHEUS_HEADERS env (JSON object, from a
    # Secret). Credentials only ever arrive via env: PROMETHEUS_BEARER_TOKEN
    # or PROMETHEUS_BASIC_AUTH_USERNAME / _PASSWORD. The sanity query must
    # return at least one series at sync start — a multi-tenant backend
    # answers 200 with an empty result for a wrong tenant. "" disables it.
    prometheus_headers: dict = field(default_factory=dict)
    prometheus_bearer_token: str = ""
    prometheus_basic_username: str = ""
    prometheus_basic_password: str = ""
    prometheus_sanity_query: str = DEFAULT_SANITY_QUERY
    # Fixed cAdvisor scrape interval (`config.scrapeInterval`, e.g. "10s"). Empty
    # = detect it from /api/v1/targets, then /api/v1/status/config. Set it on
    # backends that expose neither (multi-tenant long-term stores): no detection
    # call is made and nothing is warned about.
    prometheus_scrape_interval: str = ""
    prometheus_auth_errors: list = field(default_factory=list)
    # HPA-aware: the chart's `webhook.hpa.enabled`. Only changes the wording
    # of logs / MR text (a target change is "applied at admission" vs "must
    # be applied by hand"); the sync never patches an autoscaler itself.
    hpa_webhook_enabled: bool = False
    # Auto-rollout as the chart configured the webhook: `auto_rollout_enabled`
    # is the machinery (`webhook.enabled` and `webhook.autoRollout.enabled`),
    # `auto_rollout_default_enabled` the hierarchy default of the per-workload
    # opt-in (`webhook.autoRollout.defaultEnabled`). The sync only reports them
    # (MR footer, `explain`); the webhook itself reads its own env.
    auto_rollout_enabled: bool = False
    auto_rollout_default_enabled: bool = False
    # In-place resize as the chart configured the webhook (`webhook.inPlaceResize.enabled`
    # / `.defaultEnabled`). Reported by `explain` only, like auto-rollout.
    in_place_resize_enabled: bool = False
    in_place_resize_default_enabled: bool = False
    # HPA-aware: ids of optional scaler adapters (src/hpa_adapters.py) to
    # look for besides plain HPAs. Empty = HPAs only.
    hpa_adapters: list[str] = field(default_factory=list)

    @property
    def is_direct(self) -> bool:
        return self.writeback_mode == "direct"

    @property
    def owner(self) -> str:
        """Release owner for the `kube-resource-updater.io/owner` label ("" = unknown)."""
        from src.owner import owner_value
        return self.release_owner or owner_value(self.release_name, self.release_namespace)

    def _owner_errors(self) -> list[str]:
        """`config.owner` / `config.adoptOwners` must be valid label values."""
        from src.owner import is_label_value
        errors: list[str] = []
        if self.release_owner and not is_label_value(self.release_owner):
            errors.append(f"config.owner = {self.release_owner!r} is not a valid label value "
                          "(at most 63 characters of [A-Za-z0-9_.-], starting and ending alphanumeric)")
        for value in self.adopt_owners:
            if not is_label_value(value):
                errors.append(f"config.adoptOwners entry {value!r} is not a valid label value "
                              "(at most 63 characters of [A-Za-z0-9_.-], starting and ending alphanumeric)")
        return errors

    def _namespace_selection_errors(self) -> list[str]:
        """Problems in the namespace selection lists (shared by the sync's full
        `validate()` and the webhook's `validate_namespace_selection()`)."""
        import re

        errors: list[str] = []
        # Entries are namespace names (DNS-1123 labels) with `*` / `?` as the
        # only wildcards. `[` / `]` are rejected explicitly: the matcher is
        # fnmatch, which would honour a character class and select more (or
        # less) than the operator meant.
        ns_entry_re = re.compile(r"^[a-z0-9*?]([a-z0-9*?-]*[a-z0-9*?])?$")
        for label, entries in (("config.includeNamespaces", self.include_namespaces),
                               ("config.excludeNamespaces", self.exclude_namespaces)):
            for entry in entries:
                if "[" in entry or "]" in entry:
                    errors.append(
                        f"{label} entry {entry!r} uses '[' / ']' — character classes are not "
                        f"supported; '*' (any characters) and '?' (one character) are the only "
                        f"wildcards."
                    )
                elif len(entry) > 63 or not ns_entry_re.match(entry):
                    errors.append(
                        f"{label} entry {entry!r} is not a valid namespace name or glob — "
                        f"use lowercase letters, digits and '-' (max 63 characters), with "
                        f"'*' / '?' as the only wildcards."
                    )
        _never = {"kube-system"} | ({self.release_namespace} if self.release_namespace else set())
        for entry in self.include_namespaces:
            if entry in _never:
                _log.warning(
                    "[config] config.includeNamespaces lists %r, which is never managed "
                    "(system / release namespace) — the entry has no effect.", entry)
        return errors

    def validate_namespace_selection(self) -> None:
        """Exit 2 on a bad includeNamespaces / excludeNamespaces entry.

        The webhook calls this instead of `validate()`: a webhook-only install
        (`cronjob.enabled: false`) has no git or Prometheus settings, which the
        full validation requires.
        """
        import sys

        errors = self._namespace_selection_errors()
        if errors:
            for msg in errors:
                _log.error("[config] %s", msg)
            sys.exit(2)

    def prometheus_access_errors(self) -> list[str]:
        """Problems with the Prometheus headers / credentials / scrape interval (empty = fine).

        Messages name the offending header or credential, never its value.
        """
        errors: list[str] = list(self.prometheus_auth_errors)
        problem = scrape_interval_problem(self.prometheus_scrape_interval)
        if problem:
            errors.append(problem)
        for name, value in self.prometheus_headers.items():
            if not _HEADER_NAME_RE.match(name):
                errors.append(f"config.prometheusHeaders: {name!r} is not a valid HTTP header name")
            problem = header_value_problem(str(value))
            if problem:
                errors.append(f"config.prometheusHeaders[{name}] {problem}")
        for label, value in (("Prometheus bearer token", self.prometheus_bearer_token),
                             ("Prometheus basic-auth username", self.prometheus_basic_username),
                             ("Prometheus basic-auth password", self.prometheus_basic_password)):
            problem = header_value_problem(value)
            if not problem and label.endswith("token") and any(ch.isspace() for ch in value):
                problem = "contains whitespace"
            if problem:
                errors.append(f"{label} {problem}")
        if ":" in self.prometheus_basic_username:
            errors.append("Prometheus basic-auth username contains ':' (not allowed by RFC 7617)")
        has_bearer = bool(self.prometheus_bearer_token)
        has_basic = bool(self.prometheus_basic_username or self.prometheus_basic_password)
        if has_bearer and has_basic:
            errors.append(
                "Prometheus bearer token and basic auth are both set — pick one "
                "(prometheus.bearerTokenKey OR prometheus.basicAuth*Key)"
            )
        if self.prometheus_basic_password and not self.prometheus_basic_username:
            errors.append("Prometheus basic auth password is set without a username")
        if (has_bearer or has_basic) and any(
                k.lower() == "authorization" for k in self.prometheus_headers):
            errors.append(
                "config.prometheusHeaders sets Authorization while a bearer token / basic auth "
                "is also configured — ambiguous; drop one of them"
            )
        return errors

    def validate_prometheus_access(self) -> None:
        """Exit 2 on a bad Prometheus header/credential (used by `check-prometheus`,
        which has no business failing on unrelated git settings)."""
        import sys
        errors = self.prometheus_access_errors()
        for msg in errors:
            _log.error("[config] %s", msg)
        if errors:
            sys.exit(2)

    def validate(self) -> None:
        """Fail fast at runtime when configuration is missing or inconsistent.

        Three categories of check:
          1. Required keys (crWriteback.repoUrl, crWriteback.path) — same
             as before; chart Helm `required` enforces this at install time
             too but a hand-edited ConfigMap can drift past that gate.
          2. Inconsistent bounds (min > max for any dimension) — produces
             values outside the stated invariants; refuse to start.
          3. Out-of-range numerics (percentile not in (0,1), multiplier
             out of [1,100), bumpFactor out of [1,10]) — typo guard;
             `cpuPercentile: "95"` instead of `"0.95"` produces a
             PromQL `quantile_over_time(95, ...)` that returns garbage.
          4. Malformed Prom duration strings — fail at config-load time
             instead of mid-sync with a Prom 400.
          5. `createMr: true` at helm level with `GITLAB_TOKEN` empty —
             every MR open would crash with 401.

        Each failure category logs its specific message + the chart-value
        path to fix, then exits with code 2.
        """
        import sys

        errors: list[str] = []
        gitops = not self.is_direct

        if self.writeback_mode not in ("gitops", "direct"):
            errors.append(
                f"config.writebackMode = {self.writeback_mode!r} is not a valid mode. "
                f"Allowed values: 'gitops' (commit CRs to git), 'direct' (apply CRs "
                f"to the cluster API)."
            )

        # ── (1) Required keys ─────────────────────────────────────────────
        # Git settings only matter in gitops mode; direct mode never clones.
        if gitops and not self.cr_writeback.repo_url:
            errors.append("config.crWriteback.repoUrl is empty (required)")
        if gitops and not self.cr_writeback.path:
            errors.append("config.crWriteback.path is empty (required)")
        # Leading-slash path is a real footgun:
        # `os.path.join(repo_dir, path)` discards `repo_dir` when `path`
        # is absolute. The tool would try to write to `/<path>/...` on
        # the container filesystem (likely permission-denied at best,
        # writes-into-rootfs at worst) instead of into the cloned repo.
        if self.cr_writeback.path and self.cr_writeback.path.startswith("/"):
            errors.append(
                f"config.crWriteback.path = {self.cr_writeback.path!r} starts with '/' — "
                f"paths are interpreted as repo-relative; a leading slash would "
                f"make Python's os.path.join discard the repo directory and write "
                f"to the container filesystem root. Remove the leading slash."
            )
        # `prometheusUrl` is required — auto-discovery
        # was dropped. `cmd_sync` would fail later with no recommendations
        # anyway; failing here gives the operator a single, actionable
        # error message. The chart's validate.yaml catches this at helm
        # install time too; this is defence-in-depth against hand-edited
        # ConfigMap drift.
        if not self.prometheus_url:
            errors.append(
                "config.prometheusUrl is empty — required "
                "(auto-discovery was removed). Set it to a reachable Prometheus URL."
            )

        # ── (1b) Prometheus headers / auth ────────────────────────────────
        errors.extend(self.prometheus_access_errors())

        # ── (2) Inconsistent bounds ───────────────────────────────────────
        rc = self.resource
        # min > 0 AND max > 0 AND min > max → bug. 0 means disabled.
        for name, min_attr, max_attr in [
            ("CpuRequest",      "min_cpu_request_m",      "max_cpu_request_m"),
            ("MemoryRequest",   "min_memory_request_mi",  "max_memory_request_mi"),
            ("CpuLimit",        "min_cpu_limit_m",        "max_cpu_limit_m"),
            ("MemoryLimit",     "min_memory_limit_mi",    "max_memory_limit_mi"),
        ]:
            # min_cpu_limit_m / min_memory_limit_mi live on Config (cluster
            # global), not ResourceConfig. Pull from the right object.
            min_val = getattr(rc, min_attr, None)
            if min_val is None:
                min_val = getattr(self, min_attr, 0)
            max_val = getattr(rc, max_attr, 0)
            if min_val and max_val and min_val > max_val:
                errors.append(
                    f"config.min{name} ({min_val}) > config.max{name} ({max_val}) — "
                    f"any computed value would be clamped outside the stated bounds"
                )

        errors.extend(self._namespace_selection_errors())
        errors.extend(self._owner_errors())

        # ── (3) Out-of-range numerics ─────────────────────────────────────
        for attr, label, low, high in [
            ("cpu_percentile",          "config.cpuPercentile",        0.0, 1.0),
            ("mem_percentile",          "config.memPercentile",        0.0, 1.0),
            ("margin_fraction",         "config.marginFraction",       0.0, 5.0),
            ("cpu_limit_multiplier",    "config.cpuLimitMultiplier",   1.0, 100.0),
            ("memory_limit_multiplier", "config.memoryLimitMultiplier",1.0, 100.0),
            ("oom_bump_factor",         "config.oomBumpFactor",        1.0, 10.0),
            ("min_sample_coverage",     "config.minSampleCoverage",    0.0, 1.0),
        ]:
            val = getattr(rc, attr)
            if val is None:
                continue
            if not (low <= val <= high):
                errors.append(
                    f"{label} = {val} is out of expected range [{low}, {high}] — "
                    f"common cause: typo (e.g. 95 instead of 0.95 for a percentile)"
                )

        if rc.max_change_percent < 0:
            errors.append(
                f"config.maxChangePercent = {rc.max_change_percent} is negative — "
                f"use 0 to disable the per-sync change cap"
            )

        for attr, label in [
            ("limit_policy",         "config.limitPolicy"),
            ("cpu_limit_policy",     "config.cpuLimitPolicy"),
            ("memory_limit_policy",  "config.memoryLimitPolicy"),
        ]:
            val = getattr(rc, attr)
            if val is not None and val not in LIMIT_POLICIES:
                errors.append(
                    f"{label} = {val!r} is not a valid limit policy. "
                    f"Allowed values: {', '.join(LIMIT_POLICIES)}."
                )
        if not (1.0 <= rc.limit_raise_ratio <= 10.0):
            errors.append(
                f"config.limitRaiseRatio = {rc.limit_raise_ratio} is out of range [1.0, 10.0] — "
                f"a ratio below 1 would leave the raised limit under the request"
            )

        if rc.cooldown_hours < 0:
            errors.append(
                f"config.cooldownHours = {rc.cooldown_hours} is negative — "
                f"use 0 to disable the cooldown"
            )

        # Memory safety / throttle-aware CPU knobs. Each is off at its default (0 / "").
        for attr, label, low, high in [
            ("mem_peak_margin",               "config.memPeakMargin",               0.0, 5.0),
            ("mem_near_miss_percent",         "config.memNearMissPercent",          0.0, 100.0),
            ("oom_floor_decay_days",          "config.oomFloorDecayDays",           0.0, 3650.0),
            ("oom_floor_decay_step_percent",  "config.oomFloorDecayStepPercent",    0.0, 100.0),
            ("cpu_throttle_threshold_percent", "config.cpuThrottleThresholdPercent", 0.0, 100.0),
            ("cpu_throttle_bump_factor",      "config.cpuThrottleBumpFactor",       1.0, 10.0),
            ("cpu_throttle_floor_decay_days", "config.cpuThrottleFloorDecayDays",   0.0, 3650.0),
            ("oom_floor_decay_step_interval_hours", "config.oomFloorDecayStepIntervalHours", 0.0, 8760.0),
            ("cpu_throttle_max_bumps",        "config.cpuThrottleMaxBumps",         1, 20),
            ("safety_query_budget_seconds",   "config.safetyQueryBudgetSeconds",    0, 86400),
        ]:
            val = getattr(rc, attr)
            if not (low <= val <= high):
                errors.append(
                    f"{label} = {val} is out of expected range [{low}, {high}]")
        if (rc.oom_floor_decay_days or rc.cpu_throttle_floor_decay_days) \
                and rc.oom_floor_decay_step_percent <= 0:
            errors.append(
                "config.oomFloorDecayStepPercent must be above 0 while a floor decay is enabled "
                "(a step of 0 would never lower the floor); set oomFloorDecayDays / "
                "cpuThrottleFloorDecayDays to 0 to disable the decay")
        if rc.mem_near_miss_signal not in ("rss", "working_set"):
            errors.append(
                f"config.memNearMissSignal = {rc.mem_near_miss_signal!r} is not valid. "
                "Allowed values: rss, working_set.")
        if rc.mem_near_miss_percent > 0 and not rc.max_memory_limit_mi:
            _log.warning(
                "[config] config.memNearMissPercent is set and maxMemoryLimitMi is 0 (unbounded): "
                "every near-miss raises the memory limit by oomBumpFactor with nothing above it. "
                "Set maxMemoryLimitMi to the most a container may be given.")
        if rc.cpu_throttle_threshold_percent > 0 and not rc.max_cpu_limit_m:
            _log.warning(
                "[config] config.cpuThrottleThresholdPercent is set and maxCpuLimitM is 0 (unbounded): "
                "a CPU limit raised for throttling has nothing above it but cpuThrottleMaxBumps. "
                "Set maxCpuLimitM to the most a container may be given.")
        if 0 < rc.mem_near_miss_percent <= 100.0 / (1.0 + rc.effective_mem_limit_margin) + 0.05:
            _log.warning(
                "[config] config.memNearMissPercent = %g is not above 100/(1+memLimitMargin) = %.1f%%: "
                "a limit this tool sized itself sits at that share of the window peak, so every "
                "workload would count as a near-miss and take the OOM bump once. Use a value above it "
                "(for example 95 with the default 10%% margin).",
                rc.mem_near_miss_percent, 100.0 / (1.0 + rc.effective_mem_limit_margin))

        # nan / inf pass every `<` / `>` check above and below; a nan
        # threshold or cap would hold or unbound workloads forever.
        for f in fields(rc):
            val = getattr(rc, f.name)
            if isinstance(val, float) and not math.isfinite(val):
                errors.append(f"config resource field {f.name} = {val} is not a finite number")

        for attr, label in [
            ("min_cpu_change_percent",    "config.minCpuChangePercent"),
            ("min_memory_change_percent", "config.minMemoryChangePercent"),
        ]:
            if getattr(rc, attr) > 100:
                errors.append(
                    f"{label} = {getattr(rc, attr):g} is above 100 — the change percent "
                    f"(|new - live| / max(new, live)) never exceeds 100, so no change "
                    f"would ever be written"
                )

        cpu_gated = bool(rc.min_cpu_change_m or rc.min_cpu_change_percent)
        mem_gated = bool(rc.min_memory_change_mi or rc.min_memory_change_percent)
        if cpu_gated != mem_gated:
            ungated = "CPU" if mem_gated else "memory"
            _log.warning(
                "[config] apply thresholds are set for %s only — %s is ungated, so any "
                "%s change (however small) still writes the whole workload. Set the "
                "%s thresholds too to gate both.",
                "memory" if mem_gated else "CPU", ungated, ungated, ungated,
            )

        for attr, label in [
            ("min_cpu_change_m",          "config.minCpuChangeM"),
            ("min_cpu_change_percent",    "config.minCpuChangePercent"),
            ("min_memory_change_mi",      "config.minMemoryChangeMi"),
            ("min_memory_change_percent", "config.minMemoryChangePercent"),
        ]:
            if getattr(rc, attr) < 0:
                errors.append(
                    f"{label} = {getattr(rc, attr)} is negative — use 0 to disable "
                    f"this apply threshold"
                )

        for attr, label in [("cpu_goal", "config.cpuGoal"), ("mem_goal", "config.memGoal")]:
            goal = getattr(rc, attr)
            if goal and goal not in GOALS:
                errors.append(
                    f"{label} = {goal!r} is not a valid goal. Allowed values: "
                    f"{', '.join(GOALS)} (or empty for no preset)."
                )
        from src.hpa import config_errors as _hpa_config_errors
        errors.extend(_hpa_config_errors(rc, self.hpa_adapters))

        # Per-type margins (optional fields; None = inherit marginFraction).
        for attr, label in [
            ("cpu_request_margin",  "config.cpuRequestMargin"),
            ("mem_request_margin",  "config.memRequestMargin"),
            ("cpu_limit_margin",    "config.cpuLimitMargin"),
            ("mem_limit_margin",    "config.memLimitMargin"),
        ]:
            val = getattr(rc, attr)
            if val is not None and not (0.0 <= val <= 5.0):
                errors.append(
                    f"{label} = {val} is out of expected range [0.0, 5.0]"
                )

        # ── (4) Prom duration string format ───────────────────────────────
        # Prometheus duration grammar: integer + unit (s/m/h/d/w/y), optionally
        # combined (1h30m). Reject anything else at config-load so the operator
        # doesn't see a cryptic PromQL 400 mid-sync.
        prom_duration_re = re.compile(r"^(\d+(s|m|h|d|w|y))+$")
        # a window like `0s` is syntactically valid
        # but semantically empty — every Prom query returns no data, sync
        # warns "no data for <ns>/<container>" everywhere and writes
        # floor-only CRs. Reject the zero-window case.
        nonzero_digit_re = re.compile(r"[1-9]")
        for attr, label in [
            ("cpu_request_window", "config.cpuRequestWindow"),
            ("mem_request_window", "config.memRequestWindow"),
            ("cpu_limit_window",   "config.cpuLimitWindow"),
            ("mem_limit_window",   "config.memLimitWindow"),
            ("mem_peak_window",    "config.memPeakWindow"),
            ("hpa_scale_out_floor_window", "config.hpaScaleOutFloorWindow"),
        ]:
            val = getattr(rc, attr)
            if val and not prom_duration_re.match(val):
                errors.append(
                    f"{label} = {val!r} is not a valid Prometheus duration "
                    f"(expected format: 1s / 30m / 2h / 7d / 1w / 1y, or combinations like 1h30m)"
                )
            elif val and prom_duration_re.match(val) and not nonzero_digit_re.search(val):
                errors.append(
                    f"{label} = {val!r} is a zero-length window — every Prom query "
                    f"returns no data, sync would write floor-only CRs everywhere. "
                    f"Set a real window (e.g. '3d' for request, '7d' for limit)."
                )

        # ── (5) createMr=true at helm + empty token ──────────────────────
        # Per-workload createMr=false annotation can flip individual workloads
        # to direct-push without needing the token, but if the helm default is
        # true and there's no token, the very next sync that hits an MR-bound
        # workload will crash. Caught at startup for clarity.
        # Check the generic git_token field; legacy gitlab_token
        # is mirrored into git_token during from_file / from_env so both
        # paths are covered by a single check here.
        _effective_token = self.git_token or self.gitlab_token
        _has_app_auth = bool(
            self.git_app_id and self.git_installation_id and self.git_app_private_key
        )
        if gitops and self.create_mr and not _effective_token and not _has_app_auth:
            errors.append(
                "config.createMr is true but no git credentials are configured — every "
                "MR the tool tries to open will crash with 401. Set git.token "
                "(or legacy gitlab.token / gitlab.existingSecret), OR configure GitHub "
                "App auth (git.appId + git.installationId + git.appPrivateKeySecret), "
                "OR set config.createMr=false to use direct push (no token needed for a "
                "git remote the pod has write access to)."
            )

        # ── (8) git_provider validation ───────────────────────────────────
        # Allowed: "" (auto), "auto", "gitlab", "github".
        # Anything else is a config error — the factory will refuse it too,
        # but catching it here gives a cleaner startup error with chart-value
        # path context.
        _valid_providers = ("", "auto", "gitlab", "github")
        if self.git_provider not in _valid_providers:
            errors.append(
                f"config.gitProvider = {self.git_provider!r} is not a valid provider. "
                f"Allowed values: 'gitlab', 'github', 'auto' (or empty for auto-detect). "
                f"Check the chart value git.provider."
            )

        # ── (9) Provider / host mismatch WARNING ──────────────────────────
        # If the effective provider resolves to "github" but the repoUrl host
        # is not github.com-family AND no gitApiUrl is set, the factory will
        # build a GitHubProvider pointing at api.github.com — which will 404
        # on every API call.  This is a WARNING not an error because the
        # operator may intentionally be using a github.com-hosted repo whose
        # URL we parse correctly; the mismatch only matters for GHE.
        if self.git_provider in ("github",):
            from urllib.parse import urlparse as _urlparse_p3
            _repo_host = _urlparse_p3(self.cr_writeback.repo_url).hostname or ""
            _is_github_host = (
                _repo_host == "github.com"
                or _repo_host.endswith(".github.com")
            )
            if not _is_github_host and not self.git_api_url:
                _log.warning(
                    "[config] gitProvider resolves to 'github' but repoUrl host %r "
                    "does not look like a GitHub host and gitApiUrl is unset — "
                    "for GitHub Enterprise Server set gitApiUrl "
                    "(e.g. https://github.corp.example.com/api/v3) so the factory "
                    "targets the right API endpoint instead of api.github.com.",
                    _repo_host,
                )

        # ── (10) GitHub App auth consistency ──────────────────────────────
        # App auth is an alternative to a PAT for the github provider. Any one
        # of appId / installationId / private key being set means "App auth
        # intended" — require the full, unambiguous set and refuse to mix it
        # with a token (two auth modes would be ambiguous about which wins).
        _app_id = self.git_app_id.strip()
        _inst_id = self.git_installation_id.strip()
        _app_key = self.git_app_private_key.strip()
        if _app_id or _inst_id or _app_key:
            if not (_app_id and _inst_id):
                errors.append(
                    "GitHub App auth requires BOTH git.appId and git.installationId "
                    f"(got appId={_app_id!r}, installationId={_inst_id!r}). Set both, "
                    "or unset all git.app* fields to use token auth."
                )
            if (_app_id or _inst_id) and not _app_key:
                errors.append(
                    "GitHub App auth is configured (git.appId / git.installationId) but "
                    "no private key is set — provide git.appPrivateKeySecret (preferred) "
                    "or git.appPrivateKey."
                )
            if self.git_token or self.gitlab_token:
                errors.append(
                    "Both a git token (git.token / gitlab.token) AND GitHub App auth "
                    "(git.appId) are configured — pick ONE auth mode."
                )
            if self.git_provider == "gitlab":
                errors.append(
                    "GitHub App auth is configured but config.gitProvider is 'gitlab' — "
                    "App auth is only supported for the GitHub provider."
                )

        # ── (6) git refs + identity ────────────────────────────────────
        # `crWriteback.branch` flows into argv positions on `git clone
        # --branch`, `git fetch origin <branch>`, `git push origin <branch>`,
        # and the f-string `origin/{branch}` for `git checkout -B`. argv-list
        # subprocess.run is shell-injection-safe, but git itself parses
        # `--option`-looking values as options regardless of argv position —
        # a branch named `--upload-pack=/tmp/evil` would let an attacker who
        # controls the ConfigMap run arbitrary commands via the upload-pack
        # hook. Reject anything outside a strict git-ref subset.
        branch_re = re.compile(r"^[a-zA-Z0-9._/-]+$")
        b = self.cr_writeback.branch
        if b and (
            not branch_re.match(b)
            or b.startswith("-")
            or b.startswith("/")
            or ".." in b
        ):
            errors.append(
                f"config.crWriteback.branch = {b!r} is not a safe git ref. "
                f"Allowed: alphanumeric, '.', '_', '-', '/'; must NOT start "
                f"with '-' or '/'; must NOT contain '..'. Git's CLI parses "
                f"option-looking refs as options (e.g. '--upload-pack=...'), "
                f"which would let a hand-edited ConfigMap inject git options."
            )

        wb = self.mr.work_branch
        if gitops and (
            not wb or not branch_re.match(wb) or wb.startswith("-")
            or wb.startswith("/") or ".." in wb
        ):
            errors.append(
                f"config.mr.workBranch = {wb!r} is not a safe git ref (same rules as "
                f"config.crWriteback.branch)."
            )
        elif gitops and (not wb.startswith("resource-updater/") or wb == "resource-updater/"):
            errors.append(
                f"config.mr.workBranch = {wb!r} must start with 'resource-updater/' (e.g. "
                f"'resource-updater/<cluster>') — the tool force-pushes this branch, so it "
                f"must never be a branch a person works on."
            )
        elif gitops and wb == (b or "main"):
            errors.append(
                f"config.mr.workBranch = {wb!r} equals config.crWriteback.branch — the "
                f"tool force-pushes its work branch, which would overwrite the target branch."
            )

        # gitlab_username: empty is the documented default (oauth2 fallback
        # in _auth_url). Non-empty must match GitLab's
        # username grammar — starts alphanumeric, then alphanumeric / '.'
        # / '_' / '-'. Today _auth_url percent-encodes via quote(), so URL
        # injection is not exploitable; the validator is defence-in-depth
        # and protects log/MR metadata from misleading display.
        username_re = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]*$")
        u = self.gitlab_username
        if u and not username_re.match(u):
            errors.append(
                f"config.gitlabUsername = {u!r} is not a valid GitLab username. "
                f"Allowed: starts with alphanumeric, then alphanumeric / '.' / "
                f"'_' / '-'. Leave empty to use the 'oauth2' default."
            )

        # git_author_name: git accepts empty name and silently falls back
        # to the system identity ("user@host"), confusing commit attribution
        # and misattributing MR descriptions.
        name = (self.git_author_name or "").strip()
        if not gitops:
            pass  # no commits in direct mode — author identity is unused
        elif not name:
            errors.append(
                "config.gitAuthorName is empty or whitespace-only — git would "
                "fall back to system identity ('user@host') and commits would "
                "be misattributed. Set a non-empty author name in chart values."
            )
        elif "\n" in self.git_author_name or "\r" in self.git_author_name:
            errors.append(
                f"config.gitAuthorName = {self.git_author_name!r} contains a "
                f"newline — would break the commit trailer format. Use a "
                f"single-line author name."
            )

        # git_author_email: empty/malformed gets accepted by git (which is
        # lenient about RFC 5322) but rejected by GitLab push hooks as a
        # non-existent committer. Catch the obvious cases — empty, missing
        # '@', empty local-part or domain. Not trying to validate full
        # RFC 5322; the goal is "git happy AND GitLab happy".
        email = (self.git_author_email or "").strip()
        if not gitops:
            pass
        elif not email:
            errors.append(
                "config.gitAuthorEmail is empty — git accepts it but GitLab "
                "push hooks may reject the commit as having no committer. "
                "Set a non-empty author email in chart values."
            )
        elif "@" not in email:
            errors.append(
                f"config.gitAuthorEmail = {email!r} has no '@' — not a valid "
                f"email address. Use the form 'name@domain'."
            )
        else:
            local, _, domain = email.partition("@")
            if not local or not domain:
                errors.append(
                    f"config.gitAuthorEmail = {email!r} has an empty local-part "
                    f"or domain — not a valid email address. Use 'name@domain'."
                )

        if errors:
            for msg in errors:
                _log.error("[config] %s", msg)
            sys.exit(2)

    @classmethod
    def from_file(cls, path: str = CONFIG_FILE) -> "Config":
        """Load config from a mounted ConfigMap YAML file."""
        try:
            import yaml
            text = Path(path).read_text()
        except OSError as exc:
            raise RuntimeError(
                f"Config file not found at '{path}'. "
                "Mount the kube-resource-updater ConfigMap at that path, "
                "or set CONFIG_FILE env var to point to your config file."
            ) from exc

        raw = yaml.safe_load(text) or {}
        cfg = raw.get("config", {})

        cw_raw = cfg.get("crWriteback") or {}
        mr_raw = cfg.get("mr") or {}

        # ── Generic git credential resolution ───────────────────────────
        # GIT_TOKEN is the canonical env var; GITLAB_TOKEN is a deprecated alias.
        # If only GITLAB_TOKEN is set, emit a one-line WARNING and use it.
        _git_token_file = os.environ.get("GIT_TOKEN", "")
        _gitlab_token_file = os.environ.get("GITLAB_TOKEN", "")
        if not _git_token_file and _gitlab_token_file:
            _log.warning(
                "[config] GITLAB_TOKEN is deprecated; use GIT_TOKEN instead. "
                "Support for GITLAB_TOKEN will be removed in a future release."
            )
            _git_token_file = _gitlab_token_file

        # gitUsername: generic key takes priority, falls back to legacy gitlabUsername.
        _git_username_file = (
            str(cfg.get("gitUsername", ""))
            or str(cfg.get("gitlabUsername", ""))
            or "oauth2"
        )

        return cls(
            gitlab_url=os.environ.get("GITLAB_URL", ""),
            gitlab_token=_gitlab_token_file,
            gitlab_username=str(cfg.get("gitlabUsername", "")),
            git_author_name=str(cfg.get("gitAuthorName", "kube-resource-updater")),
            git_author_email=str(cfg.get("gitAuthorEmail", "noreply@kube-resource-updater.example")),
            dry_run=_bool(cfg.get("dryRun", False)),
            create_mr=_bool(cfg.get("createMr", True)),
            min_cpu_limit_m=_int_bound(cfg.get("minCpuLimitM", 0), field="minCpuLimitM"),
            min_memory_limit_mi=_int_bound(cfg.get("minMemoryLimitMi", 0), field="minMemoryLimitMi"),
            prometheus_url=str(cfg.get("prometheusUrl", "")).rstrip("/"),
            resource=ResourceConfig.from_dict(cfg),
            cr_writeback=CrWritebackConfig(
                repo_url=str(cw_raw.get("repoUrl", "")).strip(),
                branch=str(cw_raw.get("branch", "main")).strip() or "main",
                path=str(cw_raw.get("path", "")).strip().strip("/"),
            ),
            mr=MrConfig(
                assignees=_parse_csv(mr_raw.get("assignees", "")),
                reviewers=_parse_csv(mr_raw.get("reviewers", "")),
                labels=_parse_csv(mr_raw.get("labels", "")),
                squash=_bool(mr_raw.get("squash", False)),
                remove_source_branch=_bool(mr_raw.get("removeSourceBranch", True), default=True),
                work_branch=str(mr_raw.get("workBranch", "") or "").strip() or "resource-updater/sync",
            ),
            grow_only=_bool(cfg.get("growOnly", False)),
            shrink_only=_bool(cfg.get("shrinkOnly", False)),
            log_level=str(cfg.get("logLevel", "INFO")).upper(),
            log_format=str(cfg.get("logFormat", "text")).lower(),
            log_color=str(cfg.get("logColor", "auto")).lower(),
            skip_containers=_parse_csv(cfg.get("skipContainers", "")),
            # Generic git credential fields
            git_token=_git_token_file,
            git_provider=str(cfg.get("gitProvider", "")).lower().strip(),
            git_api_url=str(cfg.get("gitApiUrl", "")).rstrip("/"),
            git_username=_git_username_file,
            # GitHub App auth — all from env (private key is Secret-sourced).
            git_app_id=os.environ.get("GITHUB_APP_ID", "").strip(),
            git_installation_id=os.environ.get("GITHUB_APP_INSTALLATION_ID", "").strip(),
            git_app_private_key=os.environ.get("GITHUB_APP_PRIVATE_KEY", ""),
            writeback_mode=str(cfg.get("writebackMode", "gitops") or "gitops").strip().lower(),
            direct_adopt_foreign_crs=_bool((cfg.get("direct") or {}).get("adoptForeignCRs", False)),
            include_namespaces=_parse_csv(cfg.get("includeNamespaces")),
            exclude_namespaces=_parse_csv(cfg.get("excludeNamespaces")),
            default_enabled=_bool(cfg.get("defaultEnabled", False)),
            release_namespace=str(cfg.get("releaseNamespace", "") or "").strip(),
            release_name=str(cfg.get("releaseName", "") or "").strip(),
            release_owner=str(cfg.get("owner", "") or "").strip(),
            adopt_owners=_parse_csv(cfg.get("adoptOwners")),
            **_prometheus_access_kwargs(cfg.get("prometheusHeaders"), cfg.get("prometheusSanityQuery"),
                                        cfg.get("scrapeInterval")),
            hpa_webhook_enabled=_bool(cfg.get("hpaWebhookEnabled", False)),
            auto_rollout_enabled=_bool(cfg.get("autoRolloutEnabled", False)),
            auto_rollout_default_enabled=_bool(cfg.get("autoRolloutDefaultEnabled", False)),
            in_place_resize_enabled=_bool(cfg.get("inPlaceResizeEnabled", False)),
            in_place_resize_default_enabled=_bool(cfg.get("inPlaceResizeDefaultEnabled", False)),
            hpa_adapters=[a.lower() for a in _parse_csv(cfg.get("hpaAdapters", ""))],
        )

    @classmethod
    def from_env(cls) -> "Config":
        """Deprecated: use Config.load() instead. Reads config from environment variables."""
        _log.warning(
            "Config.from_env() is deprecated. Mount the ConfigMap and use Config.load() instead. "
            "Env var config will be removed in the next major release."
        )
        # ── Generic git credential resolution ───────────────────────────
        # GIT_TOKEN is the canonical env var; GITLAB_TOKEN is a deprecated alias.
        # If only GITLAB_TOKEN is set, emit a one-line WARNING and use it.
        _git_token_env = os.environ.get("GIT_TOKEN", "")
        _gitlab_token_env = os.environ.get("GITLAB_TOKEN", "")
        if not _git_token_env and _gitlab_token_env:
            _log.warning(
                "[config] GITLAB_TOKEN is deprecated; use GIT_TOKEN instead. "
                "Support for GITLAB_TOKEN will be removed in a future release."
            )
            _git_token_env = _gitlab_token_env

        # GIT_USERNAME / GITLAB_USERNAME (deprecated alias)
        _git_username_env = (
            os.environ.get("GIT_USERNAME", "")
            or os.environ.get("GITLAB_USERNAME", "")
            or "oauth2"
        )

        return cls(
            gitlab_url=os.environ.get("GITLAB_URL", ""),
            gitlab_token=_gitlab_token_env,
            gitlab_username=os.environ.get("GITLAB_USERNAME", ""),
            git_author_name=os.environ.get("GIT_AUTHOR_NAME", "kube-resource-updater"),
            git_author_email=os.environ.get("GIT_AUTHOR_EMAIL", "noreply@kube-resource-updater.example"),
            dry_run=os.environ.get("DRY_RUN", "false").lower() in ("1", "true", "yes"),
            create_mr=os.environ.get("CREATE_MR", "true").lower() in ("1", "true", "yes"),
            min_cpu_limit_m=int(os.environ.get("MIN_CPU_LIMIT_M", "0")),
            min_memory_limit_mi=int(os.environ.get("MIN_MEMORY_LIMIT_MI", "0")),
            prometheus_url=os.environ.get("PROMETHEUS_URL", "").rstrip("/"),
            resource=ResourceConfig.from_env(),
            cr_writeback=CrWritebackConfig(
                repo_url=os.environ.get("CR_WRITEBACK_REPO_URL", "").strip(),
                branch=(os.environ.get("CR_WRITEBACK_BRANCH", "main").strip() or "main"),
                path=os.environ.get("CR_WRITEBACK_PATH", "").strip().strip("/"),
            ),
            mr=MrConfig(
                assignees=_parse_csv(os.environ.get("MR_ASSIGNEES", "")),
                reviewers=_parse_csv(os.environ.get("MR_REVIEWERS", "")),
                labels=_parse_csv(os.environ.get("MR_LABELS", "")),
                squash=os.environ.get("MR_SQUASH", "false").lower() in ("1", "true", "yes"),
                remove_source_branch=os.environ.get("MR_REMOVE_SOURCE_BRANCH", "true").lower() in ("1", "true", "yes"),
                work_branch=os.environ.get("MR_WORK_BRANCH", "").strip() or "resource-updater/sync",
            ),
            grow_only=os.environ.get("GROW_ONLY", "false").lower() in ("1", "true", "yes"),
            shrink_only=os.environ.get("SHRINK_ONLY", "false").lower() in ("1", "true", "yes"),
            log_level=os.environ.get("LOG_LEVEL", "INFO").upper(),
            log_format=os.environ.get("LOG_FORMAT", "text").lower(),
            log_color=os.environ.get("LOG_COLOR", "auto").lower(),
            skip_containers=_parse_csv(os.environ.get("SKIP_CONTAINERS", "")),
            # Generic git credential fields
            git_token=_git_token_env,
            git_provider=os.environ.get("GIT_PROVIDER", "").lower().strip(),
            git_api_url=os.environ.get("GIT_API_URL", "").rstrip("/"),
            git_username=_git_username_env,
            # GitHub App auth — all from env (private key is Secret-sourced).
            git_app_id=os.environ.get("GITHUB_APP_ID", "").strip(),
            git_installation_id=os.environ.get("GITHUB_APP_INSTALLATION_ID", "").strip(),
            git_app_private_key=os.environ.get("GITHUB_APP_PRIVATE_KEY", ""),
            writeback_mode=(os.environ.get("WRITEBACK_MODE", "gitops") or "gitops").strip().lower(),
            direct_adopt_foreign_crs=os.environ.get("DIRECT_ADOPT_FOREIGN_CRS", "false").lower() in ("1", "true", "yes"),
            include_namespaces=_parse_csv(os.environ.get("INCLUDE_NAMESPACES", "")),
            exclude_namespaces=_parse_csv(os.environ.get("EXCLUDE_NAMESPACES", "")),
            default_enabled=os.environ.get("DEFAULT_ENABLED", "false").lower() in ("1", "true", "yes"),
            release_namespace=os.environ.get("POD_NAMESPACE", "").strip(),
            release_name=os.environ.get("RELEASE_NAME", "").strip(),
            release_owner=os.environ.get("RELEASE_OWNER", "").strip(),
            adopt_owners=_parse_csv(os.environ.get("ADOPT_OWNERS", "")),
            **_prometheus_access_kwargs(None, os.environ.get("PROMETHEUS_SANITY_QUERY"),
                                        os.environ.get("PROMETHEUS_SCRAPE_INTERVAL")),
            hpa_webhook_enabled=os.environ.get("HPA_WEBHOOK_ENABLED", "false").lower() in ("1", "true", "yes"),
            auto_rollout_enabled=os.environ.get("AUTO_ROLLOUT_ENABLED", "false").lower() in ("1", "true", "yes"),
            auto_rollout_default_enabled=(
                os.environ.get("AUTO_ROLLOUT_DEFAULT_ENABLED", "false").lower() in ("1", "true", "yes")),
            in_place_resize_enabled=(
                os.environ.get("IN_PLACE_RESIZE_ENABLED", "false").lower() in ("1", "true", "yes")),
            in_place_resize_default_enabled=(
                os.environ.get("IN_PLACE_RESIZE_DEFAULT_ENABLED", "false").lower() in ("1", "true", "yes")),
            hpa_adapters=[a.lower() for a in _parse_csv(os.environ.get("HPA_ADAPTERS", ""))],
        )

    @classmethod
    def load(cls) -> "Config":
        """Load config from file if available, fall back to env vars with a deprecation warning."""
        config_file = os.environ.get("CONFIG_FILE", CONFIG_FILE)
        if Path(config_file).exists():
            return cls.from_file(config_file)
        _log.warning(
            "No config file found at '%s'. Falling back to environment variables (deprecated). "
            "Mount the kube-resource-updater ConfigMap to remove this warning.",
            config_file,
        )
        return cls.from_env()
