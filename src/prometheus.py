"""Prometheus helpers for resource limit and request estimation.

Single-URL model: every query takes the cluster's Prometheus URL directly
(passed in by the caller from `Config.prometheus_url`). The previous
multi-URL `dict[cluster, url]` plumbing was deleted along with multi-cluster
fan-out — the tool now runs one chart release per cluster, so a single URL
is the only thing that ever existed in practice.
"""

import re
import time
from dataclasses import dataclass

import requests

from . import log as _log_module
from .config import DEFAULT_SANITY_QUERY
from . import runstats as _runstats

_log = _log_module.get(__name__)

# --------------------------------------------------------------------------- #
# Request headers + auth                                                      #
# --------------------------------------------------------------------------- #
# Static headers (e.g. a multi-tenant `X-Tenant-Id`) and optional bearer /
# basic auth applied to EVERY Prometheus call: queries, scrape-interval
# detection, connectivity and the data-access sanity query. Process-wide
# because the tool talks to exactly one Prometheus; set once at startup via
# `configure_request_auth` (see main.py). Values are never logged.
_request_headers: dict[str, str] = {}
_request_auth: "tuple[str, str] | None" = None
# A fixed scrape interval from `config.scrapeInterval` ("" = detect). Process-wide for
# the same reason: one Prometheus. Set once at startup via `configure_scrape_interval`.
_scrape_interval_override: str = ""


def configure_request_auth(
    headers: "dict[str, str] | None" = None,
    bearer_token: str = "",
    basic_username: str = "",
    basic_password: str = "",
) -> None:
    """Set the headers/auth every Prometheus request carries. No args clears them.

    A bearer token becomes `Authorization: Bearer <token>`; basic auth is
    handed to `requests` as an auth tuple. Bearer and basic are mutually
    exclusive (`Config.validate` rejects both set; bearer wins here).
    """
    global _request_headers, _request_auth
    hdrs = {str(k): str(v) for k, v in (headers or {}).items()}
    _request_auth = None
    if bearer_token:
        hdrs["Authorization"] = f"Bearer {bearer_token}"
    elif basic_username:
        _request_auth = (basic_username, basic_password)
    _request_headers = hdrs


def configure_scrape_interval(value: str = "") -> None:
    """Fix the cAdvisor scrape interval (`config.scrapeInterval`); "" goes back to detecting it.

    The value is validated by `Config.validate` (`config.scrape_interval_problem`);
    it is taken as given here.
    """
    global _scrape_interval_override
    _scrape_interval_override = (value or "").strip()


_URL_USERINFO_RE = re.compile(r"(://)[^/@\s]+@")


def _invalid_header_names() -> list[str]:
    """Names (never values) of configured headers `requests` would refuse."""
    from .config import header_value_problem
    bad = [name for name, value in _request_headers.items()
           if name != "Authorization" and header_value_problem(value)]
    auth = _request_headers.get("Authorization", "")
    if auth.startswith("Bearer ") and (header_value_problem(auth[7:]) or any(c.isspace() for c in auth[7:])):
        bad.append("Authorization")
    elif _request_auth is not None and any(
            header_value_problem(part) for part in _request_auth):
        bad.append("Authorization (basic auth)")
    return bad


_SENSITIVE_HEADER_RE = re.compile(r"auth|token|key|secret|cookie|password|credential", re.I)


def _secret_values(*, all_headers: bool) -> list[str]:
    """The configured credential values, longest first.

    `all_headers=False` (the global log / span / output scrubber) keeps to what is
    a credential by name or by length: a short non-secret header value (a tenant
    id such as `acme`) would otherwise blank every occurrence of that word in
    every log line. An exception text (`all_headers=True`) is scrubbed of every
    configured header value, as before.
    """
    secrets: list[str] = []
    for name, value in _request_headers.items():
        if len(value) < 4:
            continue
        if all_headers or _SENSITIVE_HEADER_RE.search(name) or len(value) >= 12:
            secrets.append(value)
    if _request_auth:
        secrets.extend(part for part in _request_auth if len(part) >= 4)
    bearer = _request_headers.get("Authorization", "")
    if bearer.startswith("Bearer "):
        secrets.append(bearer[7:])
    return sorted({x for x in secrets if x}, key=len, reverse=True)


def _scrub(text: str, *, all_headers: bool = False) -> str:
    for secret in _secret_values(all_headers=all_headers):
        text = text.replace(secret, "[redacted]")
    return _URL_USERINFO_RE.sub(r"\1[redacted]@", text)


def _safe_exc(exc: BaseException) -> str:
    """Text of `exc` that is safe to log: never includes a header or credential value.

    `requests.InvalidHeader` quotes the offending value, so it is replaced by a
    fixed message naming only the header. Any other exception text has the
    configured secrets and URL userinfo scrubbed.
    """
    if isinstance(exc, requests.exceptions.InvalidHeader):
        names = _invalid_header_names()
        return ("a configured request header is invalid"
                + (f" (header: {', '.join(names)})" if names else "")
                + " — fix config.prometheusHeaders / the Prometheus credentials Secret")
    return _scrub(str(exc), all_headers=True)


# Every log record, span attribute and `explain` line is scrubbed of the Prometheus
# credentials and of URL userinfo, wherever it was formatted.
_log_module.add_scrubber(_scrub)


class PrometheusRedirect(Exception):
    """The Prometheus URL answered with a 3xx; never followed (see `_get`)."""


def _get(url: str, **kw):
    """`requests.get` with the configured headers/auth and NO redirect following.

    Following a redirect would replay the custom headers (a tenant id, an API
    key) to whatever host the server names — possibly another origin. A 3xx is
    turned into an explicit error naming only the target host.
    """
    resp = requests.get(url, allow_redirects=False, **_http_kwargs(), **kw)
    status = getattr(resp, "status_code", None)
    if isinstance(status, int) and 300 <= status < 400:
        from urllib.parse import urlparse
        loc = ""
        try:
            loc = (resp.headers or {}).get("Location", "") or ""
        except Exception:  # noqa: BLE001
            pass
        host = urlparse(loc).hostname or "another location"
        raise PrometheusRedirect(
            f"Prometheus URL redirects to {host}; point prometheusUrl at the final URL "
            f"(redirects are not followed so request headers are never replayed elsewhere)"
        )
    return resp


def _http_kwargs() -> dict:
    """Extra `requests.get` kwargs; empty when nothing is configured."""
    kw: dict = {}
    if _request_headers:
        kw["headers"] = dict(_request_headers)
    if _request_auth is not None:
        kw["auth"] = _request_auth
    return kw



# PromQL label-value string escape (RFC: https://prometheus.io/docs/prometheus/latest/querying/basics/#string-literals).
# Used for the `=` matcher path: `label="literal"`. Backslash and double-quote
# need escaping; newline becomes `\n`. Without this, a workload `target_name`
# containing `.` would be interpreted by the RE2 regex engine as "any char"
# inside `pod=~"<name>-.*"`, cross-matching unintended pods.
def _escape_label_value(s: str) -> str:
    """Escape a string for use inside a PromQL `label="<here>"` matcher.

    Handles the three PromQL string-literal special chars: backslash,
    double-quote, newline. K8s namespace/container/workload names don't
    normally contain these (alphanumeric + `-` + `.` per RFC 1123), but
    defense-in-depth here keeps a future regression from leaking a raw
    operator-controlled value into the query string.
    """
    return s.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


# PromQL regex (RE2) special chars that must be escaped when interpolating a
# literal into `label=~"^prefix-.*"`. Applied BEFORE the label-value escape
# so the final wire string round-trips correctly through PromQL's
# string-unescape → regex compile.
_RE_SPECIAL = r".+*?()[]{}^$|\\"


def _escape_label_regex(s: str) -> str:
    """Escape a string for use as a regex literal inside a PromQL
    `label=~"<here>"` matcher.

    Two layers of escape: first turn regex metacharacters into their
    escaped form (`.` → `\\.`), then escape the result for the
    label-value string layer (`\\` → `\\\\`). PromQL parses the
    label value as a string FIRST (string-unescape), then compiles the
    result as a regex. So `app\\.api` on the wire:
      → string-unescape → `app\\.api` (one real backslash)
      → regex compile   → literal `.` (escaped)
      → matches "app.api" exactly, NOT "appXapi".

    Without this, the chart-1.13.0-shipped `pod=~"{target_name}-.*"` pattern
    cross-matched pods of similarly-named workloads (`app.api` matched
    `appXapi-pod-abc` because RE2 treats `.` as "any char").
    """
    # Escape regex specials first using re.escape, then label-string-escape.
    return _escape_label_value(re.escape(s))


def _instant_query(prometheus_url: str, query: str, kind: str, namespace: str,
                   container: str) -> list:
    """Run one instant query and return its `data.result` list.

    Raises on any transport / HTTP / body error; callers decide what a failure
    means. Every call is one `kru.prometheus.query` span and one timing sample
    in the run's metrics (`kind` names the query: cpu_request, cpu_limit,
    mem_request, mem_limit, restarts, cpu_samples, mem_samples).
    """
    obs = _runstats.observe_query(kind, namespace, container, query)
    try:
        # `_get`: the configured headers / credentials, and no redirect following.
        resp = _get(f"{prometheus_url}/api/v1/query", params={"query": query}, timeout=30)
        resp.raise_for_status()
        results = resp.json().get("data", {}).get("result", [])
    except BaseException as exc:
        obs.finish(error=exc)
        raise
    obs.finish(series=len(results))
    return results


_cache: dict[tuple, int | None] = {}
_mem_cache: dict[tuple, int | None] = {}
_req_cpu_cache: dict[tuple, int | None] = {}
_req_mem_cache: dict[tuple, int | None] = {}
# Caches for the sample-quality gates (see src/health.py). Same in-process
# lifetime as the value caches above.
_restart_cache: dict[tuple, int | None] = {}
_restart_status: dict[tuple, str] = {}

# Namespaces for which at least one per-container query raised this sync
# (network error, HTTP error, unparseable body) — as opposed to returning no
# series. A missing value then says nothing about the workload, so callers
# that would act on absence (direct-mode orphan deletion) must hold back.
_query_error_namespaces: set[str] = set()


def _record_query_error(namespace: str) -> None:
    _query_error_namespaces.add(namespace)


def query_error_namespaces() -> set[str]:
    """Namespaces with at least one failed query since the last reset."""
    return set(_query_error_namespaces)


def reset_query_errors() -> None:
    _query_error_namespaces.clear()
_sample_count_cache: dict[tuple, int | None] = {}
# Cache for detect_scrape_interval — keyed by prometheus_url.
_scrape_interval_cache: dict[str, str] = {}

# Valid Prometheus duration literal (unit required; no bare integers).
# Accepts simple units (ms, s, m, h, d) and compound forms like "1m30s" or
# "1h30m" — kube-prometheus-stack can emit compound scrapeInterval values.
_DURATION_RE = re.compile(r"^(\d+(?:ms|[dhms]))+$")
# Regex for individual components parsed by _parse_duration_seconds.
_DURATION_COMPONENT_RE = re.compile(r"(\d+)(ms|[dhms])")
# Acceptable scrape interval range. Values outside this band are almost
# certainly a parse error or a misconfigured Prometheus — fall back to 15s.
_SCRAPE_INTERVAL_MIN_S = 5
_SCRAPE_INTERVAL_MAX_S = 120


def _parse_duration_seconds(s: str) -> int:
    """Convert a Prometheus duration string to whole seconds.

    Supports simple units (ms, s, m, h, d) and compound forms
    ("1m30s", "1h30m", etc.) — the full set accepted by _DURATION_RE.

    Sub-second values (e.g. "500ms") floor to 0.  Callers that use the
    result as a subquery step must check against _SCRAPE_INTERVAL_MIN_S
    and fall back when the value is below the minimum — 0s would produce
    an invalid PromQL subquery step.

    Raises ValueError for any string not matched by _DURATION_RE.
    """
    if not s:
        raise ValueError("empty duration string")
    _UNIT_SECS = {"ms": 0, "s": 1, "m": 60, "h": 3600, "d": 86400}
    total: float = 0.0
    matched_end = 0
    for m in _DURATION_COMPONENT_RE.finditer(s):
        if m.start() != matched_end:
            raise ValueError(f"invalid duration string: {s!r}")
        val, unit = int(m.group(1)), m.group(2)
        if unit not in _UNIT_SECS:
            raise ValueError(f"unknown duration unit: {unit!r} in {s!r}")
        if unit == "ms":
            total += val / 1000.0  # ms contributes fractional seconds
        else:
            total += val * _UNIT_SECS[unit]
        matched_end = m.end()
    if matched_end != len(s):
        raise ValueError(f"invalid duration string: {s!r}")
    return int(total)  # floor; sub-second (e.g. "500ms") floors to 0


def _irate_window_for_step(step: str) -> str:
    """Compute the irate lookback window that guarantees >= 2 samples per step.

    irate requires at least 2 samples in its lookback window to return a
    meaningful (non-NaN) value.  With a hardcoded 5m window that's fine for
    steps up to 150s (2 × 150 = 300 = 5m).  For larger steps the window must
    grow: lookback = max(300s, 2 × step_seconds).

    Returns a valid PromQL duration string ("5m", "360s", etc.).
    Falls back to "5m" for any unparseable or zero-length step.
    """
    try:
        step_secs = _parse_duration_seconds(step)
    except (ValueError, Exception):
        return "5m"
    if step_secs <= 0:
        return "5m"
    lookback_secs = max(300, 2 * step_secs)
    if lookback_secs == 300:
        return "5m"
    return f"{lookback_secs}s"


def detect_scrape_interval(prometheus_url: str) -> str:
    """Detect the scrape interval used for cAdvisor targets.

    Strategy (B-with-A-fallback):
      1. /api/v1/targets?state=active — filter targets whose
         `labels.metrics_path` ends with `/cadvisor` (these produce
         `container_cpu_usage_seconds_total`); use the smallest
         `scrapeInterval` found.
      2. Fallback: `global.scrape_interval` from /api/v1/status/config YAML
         (less accurate — the cadvisor job may override the global).
      3. Final fallback: "15s" (kube-prometheus-stack default).

    Result is clamped to _SCRAPE_INTERVAL_MIN_S–_SCRAPE_INTERVAL_MAX_S and
    cached per prometheus_url for the process lifetime.

    Why /api/v1/targets and not prometheus_target_interval_length_seconds:
    that summary carries the configured `interval` label but not the
    `metrics_path`, so we can't tell which interval belongs to cadvisor.
    The targets API gives per-target scrapeInterval + metrics_path together.

    `config.scrapeInterval` (see `configure_scrape_interval`) short-circuits all of
    this: that value is returned with no Prometheus call, no cache entry and no
    warning. It is for backends that serve neither endpoint.
    """
    if _scrape_interval_override:
        return _scrape_interval_override
    if not prometheus_url:
        return "15s"
    if prometheus_url in _scrape_interval_cache:
        return _scrape_interval_cache[prometheus_url]

    result = _detect_scrape_interval_uncached(prometheus_url)
    _scrape_interval_cache[prometheus_url] = result
    return result


def _detect_scrape_interval_uncached(prometheus_url: str) -> str:
    _FALLBACK = "15s"

    # --- Primary: /api/v1/targets, filter metrics_path ending /cadvisor ---
    try:
        resp = _get(
            f"{prometheus_url}/api/v1/targets",
            params={"state": "active"},
            timeout=15,
        )
        if resp.ok:
            active = resp.json().get("data", {}).get("activeTargets", [])
            cadvisor_intervals: list[str] = []
            for t in active:
                mp = t.get("labels", {}).get("metrics_path", "")
                si = t.get("scrapeInterval", "")
                if mp.endswith("/metrics/cadvisor") and _DURATION_RE.fullmatch(si):
                    cadvisor_intervals.append(si)
            if cadvisor_intervals:
                unique = set(cadvisor_intervals)
                if len(unique) > 1:
                    _log.warning(
                        "[prometheus] cAdvisor targets have mixed scrape intervals %s; "
                        "using smallest for subquery step alignment",
                        sorted(unique),
                    )
                chosen = min(cadvisor_intervals, key=_parse_duration_seconds)
                secs = _parse_duration_seconds(chosen)
                if _SCRAPE_INTERVAL_MIN_S <= secs <= _SCRAPE_INTERVAL_MAX_S:
                    _log.info(
                        "[prometheus] detected scrape interval %s for subquery step "
                        "(source: targets-api cadvisor)",
                        chosen,
                    )
                    return chosen
    except Exception as exc:
        _log.debug("[prometheus] targets API failed during scrape interval detection: %s", _safe_exc(exc))

    # --- Fallback: global.scrape_interval from /api/v1/status/config YAML ---
    try:
        resp = _get(f"{prometheus_url}/api/v1/status/config", timeout=10)
        if resp.ok:
            yaml_str = resp.json().get("data", {}).get("yaml", "")
            m = re.search(
                r"^global:\s*\n(?:[ \t]+\S[^\n]*\n)*?[ \t]+scrape_interval:\s*(\S+)",
                yaml_str,
                re.MULTILINE,
            )
            if m:
                val = m.group(1)
                if _DURATION_RE.fullmatch(val):
                    secs = _parse_duration_seconds(val)
                    if _SCRAPE_INTERVAL_MIN_S <= secs <= _SCRAPE_INTERVAL_MAX_S:
                        _log.info(
                            "[prometheus] detected scrape interval %s for subquery step "
                            "(source: status-config global; cadvisor job may differ)",
                            val,
                        )
                        return val
    except Exception as exc:
        _log.debug("[prometheus] status/config failed during scrape interval detection: %s", _safe_exc(exc))

    _log.warning(
        "[prometheus] scrape interval detection failed (no cadvisor targets via "
        "/api/v1/targets, no global.scrape_interval via /api/v1/status/config); "
        "using 15s fallback for subquery step — on non-standard backends "
        "(VictoriaMetrics, Thanos, non-cadvisor) the step may be misaligned with "
        "the actual scrape cadence, causing NaN gaps or spike undercounts in CPU "
        "limit estimates",
    )
    return _FALLBACK


def query_cpu_max_m(
    prometheus_url: str,
    namespace: str,
    container: str,
    target_name: str | None = None,
    window: str = "7d",
    subquery_step: str | None = None,
) -> int | None:
    """Return max instantaneous CPU usage in millicores over the given window.

    Uses irate[5m] to capture short startup spikes that rate[1m] smooths away.
    Results are cached in-process to avoid redundant queries.

    `subquery_step` overrides the subquery resolution (e.g. "10s"). When None,
    the step is auto-detected via detect_scrape_interval (once per process per
    URL, then cached). Aligning the step to the cAdvisor scrape interval avoids
    evaluating the subquery at points where no fresh sample exists.
    """
    if not prometheus_url:
        return None

    step = subquery_step if subquery_step is not None else detect_scrape_interval(prometheus_url)

    key = (prometheus_url, namespace, container, target_name, window, step)
    if key in _cache:
        return _cache[key]

    ns_e = _escape_label_value(namespace)
    c_e = _escape_label_value(container)
    pod_filter = f',pod=~"{_escape_label_regex(target_name)}-.*"' if target_name else ""
    # irate lookback must be >= 2 × step so a single missed scrape does not
    # produce NaN (which max_over_time silently skips, causing systematic
    # spike undercount). For normal steps (≤150s) this stays at the
    # traditional 5m; for larger steps it widens proportionally.
    irate_window = _irate_window_for_step(step)
    query = (
        f"max_over_time("
        f"irate(container_cpu_usage_seconds_total"
        f'{{namespace="{ns_e}",container="{c_e}"{pod_filter}}}[{irate_window}])'
        f"[{window}:{step}])"
    )
    try:
        results = _instant_query(prometheus_url, query, "cpu_limit", namespace, container)
        if not results:
            _log.warning("[prometheus] no CPU limit data for %s/%s (url: %s)", namespace, container, prometheus_url)
            _cache[key] = None
            return None
        max_cores = max(float(r["value"][1]) for r in results)
        result = round(max_cores * 1000)
        _cache[key] = result
        return result
    except Exception as exc:
        _log.warning("Prometheus CPU limit query failed (%s/%s): %s", namespace, container, _safe_exc(exc))
        _record_query_error(namespace)
        _cache[key] = None
        return None


def query_memory_max_bytes(
    prometheus_url: str,
    namespace: str,
    container: str,
    target_name: str | None = None,
    window: str = "7d",
) -> int | None:
    """Return max memory working set in bytes over the given window.

    Uses container_memory_working_set_bytes (what kubelet uses for OOM decisions).
    Results are cached in-process to avoid redundant queries.
    """
    if not prometheus_url:
        return None

    key = (prometheus_url, namespace, container, target_name, window)
    if key in _mem_cache:
        return _mem_cache[key]

    ns_e = _escape_label_value(namespace)
    c_e = _escape_label_value(container)
    pod_filter = f',pod=~"{_escape_label_regex(target_name)}-.*"' if target_name else ""
    query = (
        f"max_over_time("
        f"container_memory_working_set_bytes"
        f'{{namespace="{ns_e}",container="{c_e}"{pod_filter}}}[{window}])'
    )
    try:
        results = _instant_query(prometheus_url, query, "mem_limit", namespace, container)
        if not results:
            _log.warning("[prometheus] no working set data for %s/%s (url: %s)", namespace, container, prometheus_url)
            _mem_cache[key] = None
            return None
        max_bytes = max(float(r["value"][1]) for r in results)
        result = round(max_bytes)
        _mem_cache[key] = result
        return result
    except Exception as exc:
        _log.warning("Prometheus memory limit query failed (%s/%s): %s", namespace, container, _safe_exc(exc))
        _record_query_error(namespace)
        _mem_cache[key] = None
        return None


def query_cpu_request_m(
    prometheus_url: str,
    namespace: str,
    container: str,
    target_name: str | None = None,
    percentile: float = 0.90,
    window: str = "3d",
) -> int | None:
    """Return CPU request estimate in millicores using quantile_over_time(rate[1m]).

    Mirrors VPA's percentile-based recommendation over a configurable window.
    """
    if not prometheus_url:
        return None

    key = (prometheus_url, namespace, container, target_name, percentile, window)
    if key in _req_cpu_cache:
        return _req_cpu_cache[key]

    ns_e = _escape_label_value(namespace)
    c_e = _escape_label_value(container)
    pod_filter = f',pod=~"{_escape_label_regex(target_name)}-.*"' if target_name else ""
    # quantile_over_time of the per-step max across pods:
    # 1. at each 1m step: max CPU across all pods → single time series per
    #    (namespace, container). `by(namespace, container)` is intentional:
    #    `without(pod)` would leave node/uid/etc. as surviving label dimensions,
    #    so Prometheus returns one series per surviving combination instead of one
    #    per workload — Python max() over that list silently returns the highest
    #    p90 in the namespace (cross-workload contamination). `by(namespace,
    #    container)` collapses all dimensions except namespace+container, so
    #    Prometheus always returns exactly 1 series and max() is a no-op.
    # 2. over window: take percentile of that series
    # This uses the full historical window and is immune to rollout outlier pods.
    query = (
        f"quantile_over_time({percentile},"
        f"max by(namespace, container)("
        f"rate(container_cpu_usage_seconds_total"
        f'{{namespace="{ns_e}",container="{c_e}"{pod_filter}}}[1m])'
        f")[{window}:1m])"
    )
    try:
        results = _instant_query(prometheus_url, query, "cpu_request", namespace, container)
        if not results:
            _log.warning("[prometheus] no CPU request data for %s/%s (url: %s)", namespace, container, prometheus_url)
            _req_cpu_cache[key] = None
            return None
        max_cores = max(float(r["value"][1]) for r in results)
        result = round(max_cores * 1000)
        _req_cpu_cache[key] = result
        return result
    except Exception as exc:
        _log.warning("Prometheus CPU request query failed (%s/%s): %s", namespace, container, _safe_exc(exc))
        _record_query_error(namespace)
        _req_cpu_cache[key] = None
        return None


def query_mem_request_bytes(
    prometheus_url: str,
    namespace: str,
    container: str,
    target_name: str | None = None,
    percentile: float = 0.90,
    window: str = "8d",
) -> int | None:
    """Return memory request estimate in bytes using quantile_over_time over a sliding window."""
    if not prometheus_url:
        return None

    key = (prometheus_url, namespace, container, target_name, percentile, window)
    if key in _req_mem_cache:
        return _req_mem_cache[key]

    ns_e = _escape_label_value(namespace)
    c_e = _escape_label_value(container)
    pod_filter = f',pod=~"{_escape_label_regex(target_name)}-.*"' if target_name else ""
    # `by(namespace, container)` collapses pods AND all other label dimensions
    # (node, uid, etc.) so Prometheus returns exactly 1 series per workload.
    # `without(pod)` would leave extra dimensions → multi-series result →
    # Python max() returns the cross-namespace highest p90 (contamination bug).
    query = (
        f"quantile_over_time({percentile},"
        f"max by(namespace, container)("
        f"container_memory_working_set_bytes"
        f'{{namespace="{ns_e}",container="{c_e}"{pod_filter}}}'
        f")[{window}:5m])"
    )
    try:
        results = _instant_query(prometheus_url, query, "mem_request", namespace, container)
        if not results:
            _log.warning("[prometheus] no memory request data for %s/%s (url: %s)", namespace, container, prometheus_url)
            _req_mem_cache[key] = None
            return None
        max_bytes = max(float(r["value"][1]) for r in results)
        result = round(max_bytes)
        _req_mem_cache[key] = result
        return result
    except Exception as exc:
        _log.warning("Prometheus memory request query failed (%s/%s): %s", namespace, container, _safe_exc(exc))
        _record_query_error(namespace)
        _req_mem_cache[key] = None
        return None


_load_cache: dict[tuple, int | None] = {}


# Pod-name shape per workload kind, after `<name>-`. The load query SUMS across pods, so a bare
# `<name>-.*` prefix would add the pods of another workload sharing the prefix (`api` vs
# `api-worker`, a CronJob `api-backup`) whenever the container names match. PromQL regexes are
# fully anchored.
_POD_SUFFIX_BY_KIND = {
    "Deployment": "[a-z0-9]+-[a-z0-9]{5}",       # <rs pod-template-hash>-<5>
    "Rollout": "[a-z0-9]+-[a-z0-9]{5}",          # Argo Rollouts: same shape as a Deployment
    "StatefulSet": "[0-9]+",                     # <ordinal>
    "DaemonSet": "[a-z0-9]{5}",                  # <5>
    "CronJob": "[0-9]+-[a-z0-9]{5}",             # <job schedule stamp>-<5>
    "Job": "[a-z0-9]{5}",                        # <5>
}


def workload_pod_regex(target_name: str, kind: str | None) -> str:
    """RE2 regex (before the label-string escape) matching the pod names of one workload:
    `<name>-` plus the suffix its controller generates, or any suffix for an unknown kind."""
    return re.escape(target_name) + "-" + _POD_SUFFIX_BY_KIND.get(kind or "", ".*")


def workload_load_query(namespace: str, container: str, target_name: str | None, resource: str,
                        percentile: float, window: str, kind: str | None = None) -> str:
    """PromQL of the workload-level load of one container: the percentile over the window of
    the per-step SUM across the workload's pods (what an HPA averages over, times replicas).

    The per-pod series are first collapsed with `max by(namespace, pod, container)`: cAdvisor
    exports the old and the new container of a restarted pod side by side for a few minutes
    (differing only in `id`), and summing them would count that pod twice (for memory, its
    working set twice). `max` keeps one value per pod; the outer `sum by(namespace)` then adds
    the pods up, so the result is one series per workload whatever other labels exist."""
    sel = (f'namespace="{_escape_label_value(namespace)}",container="{_escape_label_value(container)}"'
           + (f',pod=~"{_escape_label_value(workload_pod_regex(target_name, kind))}"' if target_name else ""))
    if resource == "cpu":
        inner = f"rate(container_cpu_usage_seconds_total{{{sel}}}[1m])"
        step = "1m"
    else:
        inner = f"container_memory_working_set_bytes{{{sel}}}"
        step = "5m"
    return (f"quantile_over_time({percentile},"
            f"sum by(namespace)(max by(namespace, pod, container)({inner}))"
            f"[{window}:{step}])")


def query_workload_load(
    prometheus_url: str,
    namespace: str,
    container: str,
    target_name: str | None,
    resource: str,
    percentile: float = 0.90,
    window: str = "3d",
    kind: str | None = None,
) -> int | None:
    """Workload-level load of one container (millicores for cpu, bytes for memory): the
    percentile of the summed usage across the workload's pods (see `workload_load_query`).
    The HPA headroom check divides it by minReplicas. None when it cannot be read."""
    if not prometheus_url:
        return None
    key = (prometheus_url, namespace, container, target_name, resource, percentile, window, kind)
    if key in _load_cache:
        return _load_cache[key]
    query = workload_load_query(namespace, container, target_name, resource, percentile, window, kind)
    kind = "cpu_load" if resource == "cpu" else "mem_load"
    try:
        results = _instant_query(prometheus_url, query, kind, namespace, container)
        if not results:
            _load_cache[key] = None
            return None
        v = max(float(r["value"][1]) for r in results)
        out = round(v * 1000) if resource == "cpu" else round(v)
    except Exception as exc:
        _log.warning("Prometheus workload load query failed (%s/%s %s): %s",
                     namespace, container, resource, _safe_exc(exc))
        _record_query_error(namespace)
        out = None
    _load_cache[key] = out
    return out


_peak_cache: dict[tuple, int | None] = {}


def workload_peak_query(namespace: str, container: str, target_name: str | None, window: str,
                        kind: str | None = None) -> str:
    """PromQL of the cpu peak of one container as an HPA sees it: the maximum over the window
    of the per-step AVERAGE across the pods the workload had at that step.

    Same selector and per-pod dedup as `workload_load_query` (`max by(namespace, pod,
    container)` keeps one value per pod while cAdvisor exports the old and the new container
    of a restarted pod side by side); the outer `avg by(namespace)` then averages the pods, so
    the result is one series per workload whatever other labels exist."""
    sel = (f'namespace="{_escape_label_value(namespace)}",container="{_escape_label_value(container)}"'
           + (f',pod=~"{_escape_label_value(workload_pod_regex(target_name, kind))}"' if target_name else ""))
    inner = f"rate(container_cpu_usage_seconds_total{{{sel}}}[1m])"
    return (f"max_over_time("
            f"avg by(namespace)(max by(namespace, pod, container)({inner}))"
            f"[{window}:1m])")


def query_workload_peak(
    prometheus_url: str,
    namespace: str,
    container: str,
    target_name: str | None,
    window: str = "7d",
    kind: str | None = None,
) -> int | None:
    """Cpu peak of one container in millicores: the highest average across the workload's
    pods over the window (see `workload_peak_query`), the value an HPA compares with its
    scale point. None when it cannot be read: a failed query, or no series."""
    if not prometheus_url or not window:
        return None
    key = (prometheus_url, namespace, container, target_name, window, kind)
    if key in _peak_cache:
        return _peak_cache[key]
    query = workload_peak_query(namespace, container, target_name, window, kind)
    try:
        results = _instant_query(prometheus_url, query, "cpu_peak", namespace, container)
        if not results:
            _peak_cache[key] = None
            return None
        out = round(max(float(r["value"][1]) for r in results) * 1000)
    except Exception as exc:
        _log.warning("Prometheus workload peak query failed (%s/%s): %s",
                     namespace, container, _safe_exc(exc))
        _record_query_error(namespace)
        out = None
    _peak_cache[key] = out
    return out


def query_restart_count(
    prometheus_url: str,
    namespace: str,
    container: str,
    target_name: str | None = None,
    window: str = "3d",
) -> int | None:
    """Return the highest container restart count over the window, or None.

    `increase()` over `kube_pod_container_status_restarts_total` is
    window-scoped on purpose. The live pod API also carries
    `container_status.restartCount`, but that number is cumulative over the
    container's lifetime — a workload that crash-looped a month ago and has
    been stable since would read as unhealthy forever. It also disappears
    with the pod, so a crash-looping replica that was already replaced
    leaves no trace, even though its samples are still in the window that
    feeds the percentile.

    `max()` (not `sum()`) across replicas: one bad replica is enough to
    poison the per-step `max by(namespace, container)` the request
    percentiles are built on, and summing would scale the number with the
    replica count.

    None means the series is absent — most commonly no kube-state-metrics
    in the cluster. Callers must treat that as "unknown", not as zero.
    """
    if not prometheus_url:
        return None

    key = (prometheus_url, namespace, container, target_name, window)
    if key in _restart_cache:
        return _restart_cache[key]

    ns_e = _escape_label_value(namespace)
    c_e = _escape_label_value(container)
    pod_filter = f',pod=~"{_escape_label_regex(target_name)}-.*"' if target_name else ""
    query = (
        f"max(increase(kube_pod_container_status_restarts_total"
        f'{{namespace="{ns_e}",container="{c_e}"{pod_filter}}}[{window}]))'
    )
    # One retry on a query error: a missing restart signal holds the
    # container (the crash-loop gate fails closed), so a single transient
    # Prometheus blip must not freeze every container of the sync.
    last_exc: Exception | None = None
    for _attempt in range(2):
        try:
            results = _instant_query(prometheus_url, query, "restarts", namespace, container)
        except Exception as exc:
            last_exc = exc
            continue
        if not results:
            _restart_status[key] = "no-series"
            _restart_cache[key] = None
            return None
        result = round(max(float(r["value"][1]) for r in results))
        _restart_status[key] = "ok"
        _restart_cache[key] = result
        return result
    _log.warning("Prometheus restart-count query failed after one retry (%s/%s): %s",
                 namespace, container, _safe_exc(last_exc) if last_exc else last_exc)
    _record_query_error(namespace)
    _restart_status[key] = "query-error"
    _restart_cache[key] = None
    return None


def restart_signal_status(
    prometheus_url: str,
    namespace: str,
    container: str,
    target_name: str | None = None,
    window: str = "3d",
) -> str:
    """Outcome of the last `query_restart_count` for these arguments:
    "ok", "no-series" (Prometheus answered, no series) or "query-error"
    (the query failed twice); "" when it was never run."""
    return _restart_status.get((prometheus_url, namespace, container, target_name, window), "")


def query_cpu_sample_count(
    prometheus_url: str,
    namespace: str,
    container: str,
    target_name: str | None = None,
    window: str = "3d",
) -> int | None:
    """Return how many subquery steps carried CPU data over the window.

    Deliberately mirrors `query_cpu_request_m`'s inner expression and its
    `[window:1m]` step — the number is only meaningful as "how many of the
    points that fed the percentile actually existed". Measuring coverage at
    a different resolution than the percentile would answer a different
    question.
    """
    if not prometheus_url:
        return None

    key = ("cpu", prometheus_url, namespace, container, target_name, window)
    if key in _sample_count_cache:
        return _sample_count_cache[key]

    ns_e = _escape_label_value(namespace)
    c_e = _escape_label_value(container)
    pod_filter = f',pod=~"{_escape_label_regex(target_name)}-.*"' if target_name else ""
    query = (
        f"count_over_time("
        f"max by(namespace, container)("
        f"rate(container_cpu_usage_seconds_total"
        f'{{namespace="{ns_e}",container="{c_e}"{pod_filter}}}[1m])'
        f")[{window}:1m])"
    )
    return _run_sample_count_query(prometheus_url, namespace, container, query, key)


def query_mem_sample_count(
    prometheus_url: str,
    namespace: str,
    container: str,
    target_name: str | None = None,
    window: str = "8d",
) -> int | None:
    """Return how many subquery steps carried memory data over the window.

    Mirrors `query_mem_request_bytes`' inner expression and `[window:5m]`
    step for the same reason as `query_cpu_sample_count`.
    """
    if not prometheus_url:
        return None

    key = ("mem", prometheus_url, namespace, container, target_name, window)
    if key in _sample_count_cache:
        return _sample_count_cache[key]

    ns_e = _escape_label_value(namespace)
    c_e = _escape_label_value(container)
    pod_filter = f',pod=~"{_escape_label_regex(target_name)}-.*"' if target_name else ""
    query = (
        f"count_over_time("
        f"max by(namespace, container)("
        f"container_memory_working_set_bytes"
        f'{{namespace="{ns_e}",container="{c_e}"{pod_filter}}}'
        f")[{window}:5m])"
    )
    return _run_sample_count_query(prometheus_url, namespace, container, query, key)


def _run_sample_count_query(
    prometheus_url: str,
    namespace: str,
    container: str,
    query: str,
    cache_key: tuple,
) -> int | None:
    """Shared execution for the two coverage queries.

    None on no-data or error. A container with no series at all also
    produces no request/limit values, so the existing "no Prom data" path
    already skips it — the coverage gate does not need to duplicate that.
    """
    kind = f"{cache_key[0]}_samples"
    try:
        results = _instant_query(prometheus_url, query, kind, namespace, container)
        if not results:
            _sample_count_cache[cache_key] = None
            return None
        result = round(max(float(r["value"][1]) for r in results))
        _sample_count_cache[cache_key] = result
        return result
    except Exception as exc:
        _log.warning("Prometheus sample-count query failed (%s/%s): %s", namespace, container, _safe_exc(exc))
        _record_query_error(namespace)
        _sample_count_cache[cache_key] = None
        return None


# --------------------------------------------------------------------------- #
# Safety signals: long memory peak, near-miss, CPU throttle                    #
# --------------------------------------------------------------------------- #
# Three opt-in signals the pipeline turns into floors (see docs/reference.md,
# "Memory safety" and "Throttle-aware CPU"). Every query is a plain instant query
# over cAdvisor / kube-state-metrics series, cached per process like the rest,
# and a failure is "no signal" (None / status), never an exception: a safety
# floor that cannot be computed must not fail the sync.

_scale_out_cache: dict[tuple, int | None] = {}


def autoscaler_max_replicas_query(namespace: str, hpa_name: str, window: str) -> str:
    """PromQL of the most replicas an HPA ran over the window (kube-state-metrics'
    `kube_horizontalpodautoscaler_status_current_replicas`). The outer `max` folds the
    duplicate series that several kube-state-metrics replicas or scrape jobs export."""
    sel = (f'namespace="{_escape_label_value(namespace)}",'
           f'horizontalpodautoscaler="{_escape_label_value(hpa_name)}"')
    return f"max(max_over_time(kube_horizontalpodautoscaler_status_current_replicas{{{sel}}}[{window}]))"


def query_autoscaler_max_replicas(prometheus_url: str, namespace: str, hpa_name: str,
                                  window: str = "7d") -> int | None:
    """The most replicas the HorizontalPodAutoscaler `hpa_name` ran over `window` (see
    `autoscaler_max_replicas_query`). None when it cannot be read: a failed query, or no
    series (kube-state-metrics not scraped, or the HPA too new to have one)."""
    if not prometheus_url or not hpa_name or not window:
        return None
    key = (prometheus_url, namespace, hpa_name, window)
    if key in _scale_out_cache:
        return _scale_out_cache[key]
    query = autoscaler_max_replicas_query(namespace, hpa_name, window)
    try:
        results = _instant_query(prometheus_url, query, "hpa_max_replicas", namespace, hpa_name)
        out = round(max(float(r["value"][1]) for r in results)) if results else None
    except Exception as exc:
        _log.warning("Prometheus autoscaler replica query failed (%s/%s): %s",
                     namespace, hpa_name, _safe_exc(exc))
        _record_query_error(namespace)
        out = None
    _scale_out_cache[key] = out
    return out


_UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 7 * 86400, "y": 365 * 86400}


def window_seconds(window: str) -> int:
    """Seconds in a Prometheus duration (`30d`, `1w`, `1h30m`). Unlike
    `_parse_duration_seconds` it also reads `w` and `y`, which `config.memPeakWindow`
    accepts. 0 for anything it cannot read."""
    total = 0
    pos = 0
    for m in re.finditer(r"(\d+)([smhdwy])", window or ""):
        if m.start() != pos:
            return 0
        total += int(m.group(1)) * _UNIT_SECONDS[m.group(2)]
        pos = m.end()
    return total if pos == len(window or "") else 0


def _pod_selector(namespace: str, container: str, target_name: str | None, extra: str = "") -> str:
    ns_e = _escape_label_value(namespace)
    c_e = _escape_label_value(container)
    pod = f',pod=~"{_escape_label_regex(target_name)}-.*"' if target_name else ""
    return f'namespace="{ns_e}",container="{c_e}"{pod}{extra}'


# Memory limit of a container as a PromQL series per (namespace, pod, container), in
# the order they are tried: kube-state-metrics first, then the limit cAdvisor itself
# reports for the running container. `> 0` drops "no limit" (0) so a ratio never
# divides by zero.
MEM_LIMIT_METRICS = (
    ("kube_pod_container_resource_limits", ',resource="memory"'),
    ("container_spec_memory_limit_bytes", ""),
)


def _mem_limit_pod(metric: tuple[str, str], sel: str) -> str:
    name, extra = metric
    return f"max by(namespace, pod, container)({name}{{{sel}{extra}}} > 0)"


# What the near-miss ratio is measured on. RSS is the memory that cannot be reclaimed; the
# working set also holds page cache, which the kernel frees before it kills anything, so a
# cache-heavy container reads "close to the limit" without being at risk.
NEAR_MISS_SIGNALS = {"rss": "container_memory_rss", "working_set": "container_memory_working_set_bytes"}


def _mem_ratio(metric: tuple[str, str], sel: str, signal: str = "rss") -> str:
    ws = f"max by(namespace, pod, container)({NEAR_MISS_SIGNALS.get(signal, NEAR_MISS_SIGNALS['rss'])}{{{sel}}})"
    return f"{ws} / on(namespace, pod, container) {_mem_limit_pod(metric, sel)}"


# ── time budget of the safety phase ──────────────────────────────────────────
# The safety queries are optional by nature: a floor that cannot be computed in time is "no
# signal", never a slow or failed sync. `begin_safety_phase` starts the clock at the top of a
# sync; once it runs out every further safety query returns "no signal" without asking
# Prometheus, with one warning for the run.
_clock = time.monotonic
_safety_deadline: float | None = None
_safety_budget_s: int = 0
_safety_warned = False


def begin_safety_phase(budget_seconds: int = 0) -> None:
    """Start (or, with 0, lift) the time budget of the safety queries."""
    global _safety_deadline, _safety_budget_s, _safety_warned
    _safety_budget_s = int(budget_seconds or 0)
    _safety_deadline = _clock() + _safety_budget_s if _safety_budget_s > 0 else None
    _safety_warned = False


def end_safety_phase() -> None:
    global _safety_deadline
    _safety_deadline = None


def safety_budget_exhausted() -> bool:
    global _safety_warned
    if _safety_deadline is None or _clock() < _safety_deadline:
        return False
    if not _safety_warned:
        _safety_warned = True
        _log.warning(
            "[prometheus] the safety-query budget (safetyQueryBudgetSeconds = %ds) ran out: the "
            "remaining containers get no memory-peak / near-miss / throttle signal this run (the "
            "sync carries on; raise the budget or narrow the windows)", _safety_budget_s)
    return True


def prefetch_safety_parallel(calls: list, max_workers: int = 4) -> None:
    """Run the safety queries of a sync in the worker pool (each call is a zero-argument callable
    that fills the per-process cache the pipeline then reads), stopping at the time budget."""
    from concurrent.futures import ThreadPoolExecutor

    def _run(fn):
        if safety_budget_exhausted():
            return
        try:
            fn()
        except Exception as exc:   # noqa: BLE001 — a safety signal never fails the sync
            _log.debug("[prometheus] safety prefetch failed: %s", _safe_exc(exc))
    if not calls:
        return
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        list(pool.map(_run, calls))


def _max_value(results: list) -> float | None:
    vals = []
    for r in results or []:
        try:
            v = float(r["value"][1])
        except (KeyError, IndexError, TypeError, ValueError):
            continue
        if v == v:   # drops NaN
            vals.append(v)
    return max(vals) if vals else None


def _safety_query(prometheus_url: str, query: str, kind: str, namespace: str,
                  container: str) -> tuple[str, float | None]:
    """`("ok", value)`, `("empty", None)` (no series) or `("error", None)`.

    A failure here is deliberately NOT recorded in `_query_error_namespaces`: that set tells the
    direct-mode prune "a missing value says nothing about this namespace, hold back"; a safety
    signal that could not be read must not block normal operation."""
    try:
        results = _instant_query(prometheus_url, query, kind, namespace, container)
    except Exception as exc:   # noqa: BLE001 — a safety signal never fails the sync
        _log.warning("Prometheus %s query failed (%s/%s): %s", kind, namespace, container, _safe_exc(exc))
        return "error", None
    value = _max_value(results)
    return ("ok", value) if value is not None else ("empty", None)


_safety_cache: dict[tuple, object] = {}


def peak_step(prometheus_url: str) -> str:
    """Subquery step of the long peak window: the scrape interval x 20 (5m at a 15s
    scrape), kept between 1m and 15m. The 7d limit query reads every sample; this one
    trades the resolution of a 30-day sweep for a cost that does not grow with it."""
    try:
        secs = _parse_duration_seconds(detect_scrape_interval(prometheus_url))
    except ValueError:
        secs = 15
    return f"{min(900, max(60, secs * 20))}s"


@dataclass
class MemPeak:
    """Largest memory working set over the long window, with how much of the window had data."""
    peak_bytes: int
    samples: int | None
    expected: int
    window: str
    step: str

    @property
    def coverage(self) -> float | None:
        if self.samples is None or not self.expected:
            return None
        return round(min(1.0, self.samples / self.expected), 4)


def query_mem_peak(prometheus_url: str, namespace: str, container: str,
                   target_name: str | None = None, window: str = "30d") -> "MemPeak | None":
    """`max_over_time(working_set[window:step])` for the container, across its pods.

    None when Prometheus holds no data for it (or the query failed). When the window is
    longer than the retention the answer covers what exists; `coverage` says how much
    that is. Cached per process.
    """
    if not prometheus_url or not window:
        return None
    key = ("mem_peak", prometheus_url, namespace, container, target_name, window)
    if key in _safety_cache:
        return _safety_cache[key]
    if safety_budget_exhausted():
        return None
    step = peak_step(prometheus_url)
    inner = (f"max by(namespace, container)(container_memory_working_set_bytes"
             f"{{{_pod_selector(namespace, container, target_name)}}})")
    status, peak = _safety_query(
        prometheus_url, f"max_over_time({inner}[{window}:{step}])", "mem_peak", namespace, container)
    if peak is None:
        if status == "empty":
            _log.warning("[prometheus] no working set data for %s/%s over memPeakWindow %s (url: %s)",
                         namespace, container, window, prometheus_url)
        _safety_cache[key] = None
        return None
    cstatus, count = _safety_query(
        prometheus_url, f"count_over_time({inner}[{window}:{step}])", "mem_peak_samples", namespace, container)
    expected = window_seconds(window) // max(1, window_seconds(step))
    out = MemPeak(peak_bytes=round(peak), samples=round(count) if count is not None else None,
                  expected=expected, window=window, step=step)
    _safety_cache[key] = out
    return out


@dataclass
class NearMiss:
    """How close the container's working set came to the memory limit it ran with."""
    status: str                      # ok | no_signal | error
    ratio: float | None = None       # peak working_set / limit over the window
    last_ts: int | None = None       # unix time of the latest step at or above the threshold
    trap_bytes: int | None = None    # the largest limit in force at a step at or above it
    metric: str = ""                 # which limit series answered


def near_miss_step(prometheus_url: str) -> str:
    """Subquery step of the near-miss ratio: the scrape interval x 4 (60s at a 15s scrape). The
    answer is a maximum compared with a threshold of 90% or more, which a coarser grid hardly
    changes, and the cost of the 8-day subquery drops by the same factor."""
    try:
        secs = _parse_duration_seconds(detect_scrape_interval(prometheus_url))
    except ValueError:
        secs = 15
    return f"{max(5, secs) * 4}s"


def query_mem_near_miss(prometheus_url: str, namespace: str, container: str,
                        target_name: str | None, window: str, threshold: float,
                        signal: str = "rss") -> NearMiss:
    """Peak of memory / limit over `window` (`signal`: `rss` or `working_set`), and, when it
    reached `threshold` (a fraction, 0.95 = 95%), when it last did and which limit was in force then.

    The ratio is evaluated step by step against the limit the pod ran with AT that step
    (`kube_pod_container_resource_limits`, then cAdvisor's own
    `container_spec_memory_limit_bytes`), so a limit raised since does not make an old
    peak look smaller and a lowered one does not make it look bigger. `no_signal` when
    neither series exists for the container (no limit, or no such metric).
    """
    if not prometheus_url:
        return NearMiss("no_signal")
    key = ("near_miss", prometheus_url, namespace, container, target_name, window, threshold, signal)
    if key in _safety_cache:
        return _safety_cache[key]
    if safety_budget_exhausted():
        return NearMiss("no_signal")
    step = near_miss_step(prometheus_url)
    sel = _pod_selector(namespace, container, target_name)
    out = NearMiss("no_signal")
    had_error = False
    for metric in MEM_LIMIT_METRICS:
        ratio = _mem_ratio(metric, sel, signal)
        status, peak = _safety_query(
            prometheus_url, f"max_over_time(max by(namespace, container)({ratio})[{window}:{step}])",
            "mem_near_miss", namespace, container)
        had_error = had_error or status == "error"
        if peak is None:
            continue
        out = NearMiss("ok", ratio=peak, metric=metric[0])
        if peak >= threshold:
            _s, ts = _safety_query(
                prometheus_url,
                f"max_over_time(timestamp(max by(namespace, container)(({ratio}) >= {threshold:g}))"
                f"[{window}:{step}])", "mem_near_miss_time", namespace, container)
            _s, trap = _safety_query(
                prometheus_url,
                f"max_over_time(max by(namespace, container)({_mem_limit_pod(metric, sel)} "
                f"and on(namespace, pod, container) (({ratio}) >= {threshold:g}))[{window}:{step}])",
                "mem_near_miss_limit", namespace, container)
            out.last_ts = round(ts) if ts is not None else None
            out.trap_bytes = round(trap) if trap is not None else None
        break
    if out.status != "ok" and had_error:
        out = NearMiss("error")
    _safety_cache[key] = out
    return out


# CPU limit of a container in cores, per (namespace, pod, container): kube-state-metrics
# first, then cAdvisor's quota / period.
def _cpu_limit_pod(variant: int, sel: str) -> str:
    if variant == 0:
        return (f'max by(namespace, pod, container)(kube_pod_container_resource_limits'
                f'{{{sel},resource="cpu"}} > 0)')
    return (f"max by(namespace, pod, container)(container_spec_cpu_quota{{{sel}}} > 0) "
            f"/ on(namespace, pod, container) "
            f"max by(namespace, pod, container)(container_spec_cpu_period{{{sel}}})")


CPU_LIMIT_VARIANTS = ("kube_pod_container_resource_limits", "container_spec_cpu_quota")

# Throttle ratio inputs: steps where the container ran in fewer than this many CFS
# periods per second (of 10 at the default 100ms period) are idle noise, one throttled
# period out of three would read 33%; and fewer than this many eligible 5m steps
# (one hour) is not a sample worth acting on.
THROTTLE_MIN_PERIODS_PER_S = 0.1
THROTTLE_MIN_SAMPLES = 12
THROTTLE_STEP = "5m"
# A throttled ratio only asks for a bigger limit when the container also USES close to the one
# it has: p95 of its CPU usage over the same steps, as a share of the running limit. Throttling
# with low usage is a quota / burst artifact (short bursts against a 100ms period), and a bigger
# limit does not cure it.
THROTTLE_MIN_USAGE_RATIO = 0.8


@dataclass
class Throttle:
    """CPU throttling of the container over the CPU limit window."""
    status: str                          # ok | no_limit | no_signal | error
    ratio_p95: float | None = None       # p95 over time of throttled / total CFS periods
    samples: int | None = None           # 5m steps that carried a ratio (and passed the eligibility filter)
    running_limit_m: int | None = None   # CPU limit the pods run with (largest across pods), millicores
    metric: str = ""
    usage_ratio: float | None = None     # p95 CPU usage over the same steps / the running limit


def query_cpu_throttle(prometheus_url: str, namespace: str, container: str,
                       target_name: str | None, window: str,
                       floor_m: int = 0, min_ratio: float = 0.0) -> Throttle:
    """p95 of `rate(throttled_periods) / rate(periods)` (5m steps, max across pods) over
    `window`, plus the CPU limit the pods run with.

    With `floor_m` (the sticky throttle floor already in the CR) only steps at which the pod's
    limit was at or above it count: throttling seen under a lower limit has been acted on, and
    would otherwise raise the limit again every sync until the new limit rolled out and the
    window forgot it. `no_limit` when no pod runs with a CPU limit (nothing to raise).

    When the p95 is above `min_ratio` (a fraction) a last query reads the container's own CPU
    usage over the same steps (`usage_ratio`).
    """
    if not prometheus_url:
        return Throttle("no_signal")
    key = ("throttle", prometheus_url, namespace, container, target_name, window, floor_m, min_ratio)
    if key in _safety_cache:
        return _safety_cache[key]
    if safety_budget_exhausted():
        return Throttle("no_signal")
    sel = _pod_selector(namespace, container, target_name)
    variant, limit_cores, had_error = 0, None, False
    for variant in (0, 1):
        status, limit_cores = _safety_query(
            prometheus_url, f"max({_cpu_limit_pod(variant, sel)})", "cpu_limit_running",
            namespace, container)
        had_error = had_error or status == "error"
        if limit_cores is not None:
            break
    if limit_cores is None:
        out = Throttle("error" if had_error else "no_limit")
        _safety_cache[key] = out
        return out
    # Both sides summed per (namespace, pod, container) before the one-to-one division: a
    # container that restarts (an OOM kill, a liveness failure) leaves cAdvisor exporting the old
    # and the new container side by side for a few minutes, differing only in `id`, and an
    # unaggregated `/ on(namespace, pod, container)` then fails the whole query with
    # "found duplicate series for the match group" -- exactly in the window that matters most.
    ratio = (f"(sum by(namespace, pod, container)"
             f"(rate(container_cpu_cfs_throttled_periods_total{{{sel}}}[5m])) "
             f"/ on(namespace, pod, container) "
             f"(sum by(namespace, pod, container)"
             f"(rate(container_cpu_cfs_periods_total{{{sel}}}[5m])) > {THROTTLE_MIN_PERIODS_PER_S:g}))")
    if floor_m > 0:
        ratio = (f"({ratio} and on(namespace, pod, container) "
                 f"({_cpu_limit_pod(variant, sel)} >= {floor_m / 1000:g}))")
    sub = f"max by(namespace, container)({ratio})[{window}:{THROTTLE_STEP}]"
    out = Throttle("no_signal", running_limit_m=round(limit_cores * 1000), metric=CPU_LIMIT_VARIANTS[variant])
    status, p95 = _safety_query(prometheus_url, f"quantile_over_time(0.95, {sub})",
                                "cpu_throttle", namespace, container)
    if status == "error":
        out = Throttle("error", running_limit_m=out.running_limit_m, metric=out.metric)
    elif p95 is not None:
        _s, count = _safety_query(prometheus_url, f"count_over_time({sub})",
                                  "cpu_throttle_samples", namespace, container)
        out = Throttle("ok", ratio_p95=p95, samples=round(count) if count is not None else 0,
                       running_limit_m=out.running_limit_m, metric=out.metric)
        if p95 > min_ratio and limit_cores > 0:
            usage = f"rate(container_cpu_usage_seconds_total{{{sel}}}[5m])"
            if floor_m > 0:
                usage = (f"({usage} and on(namespace, pod, container) "
                         f"({_cpu_limit_pod(variant, sel)} >= {floor_m / 1000:g}))")
            _s, u95 = _safety_query(
                prometheus_url,
                f"quantile_over_time(0.95, max by(namespace, container)({usage})[{window}:{THROTTLE_STEP}])",
                "cpu_throttle_usage", namespace, container)
            out.usage_ratio = None if u95 is None else u95 / limit_cores
    _safety_cache[key] = out
    return out


def reset_safety_cache() -> None:
    _safety_cache.clear()


def prefetch_prometheus_parallel(
    entries: list[tuple[str, str, str | None]],
    prometheus_url: str,
    cpu_percentile: float,
    cpu_window: str,
    mem_percentile: float,
    mem_window: str,
    cpu_limit_window: str = "7d",
    mem_limit_window: str = "7d",
    max_workers: int = 4,
) -> None:
    """Pre-populate in-process query caches for all containers in parallel.

    entries: list of (namespace, container_name, workload_name)
    Fires all 4 queries per container concurrently; subsequent calls in the same
    process hit the in-memory cache immediately.
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed

    unique = list(dict.fromkeys(entries))
    if not unique:
        return

    if not prometheus_url:
        _log.warning(
            "[prometheus] no URL configured — all queries will return None; "
            "resource values will not be updated"
        )
        return

    # Detect the cAdvisor subquery step once before spawning workers so the
    # detection log line appears in the prefetch context (not inside a thread)
    # and all workers share the resolved step.
    step = detect_scrape_interval(prometheus_url)

    _log.debug("[prometheus] prefetching %d container(s) in parallel (step=%s)", len(unique), step)

    def _fetch(namespace: str, container: str, workload: str | None) -> None:
        query_cpu_max_m(prometheus_url, namespace, container, workload, cpu_limit_window, step)
        query_memory_max_bytes(prometheus_url, namespace, container, workload, mem_limit_window)
        query_cpu_request_m(prometheus_url, namespace, container, workload,
                            cpu_percentile, cpu_window)
        query_mem_request_bytes(prometheus_url, namespace, container, workload,
                                mem_percentile, mem_window)

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        for f in as_completed([executor.submit(_fetch, *e) for e in unique]):
            f.result()


def probe_data_access(url: str, query: str = DEFAULT_SANITY_QUERY) -> tuple[bool, str, bool]:
    """Like `check_data_access` but also says whether a failure is worth retrying.

    Returns `(ok, detail, retryable)`. Definitive failures — rejected
    credentials (401/403) and a redirect — are not retryable; a connection
    error, a 5xx, an unparseable body or an empty result may be a transient
    blip (Prometheus restarting, a failing-over proxy) and are.
    """
    if not query:
        return True, "disabled", False
    try:
        resp = _get(f"{url}/api/v1/query", params={"query": query}, timeout=30)
    except PrometheusRedirect as exc:
        return False, f"{query!r} could not be queried: {exc}", False
    except Exception as exc:
        return False, f"{query!r} could not be queried: {_safe_exc(exc)}", True
    if resp.status_code in (401, 403):
        return False, (f"{query!r} was rejected with HTTP {resp.status_code} — check the "
                       f"Prometheus credentials (bearer token / basic auth / headers)"), False
    if not resp.ok:
        return False, f"{query!r} failed with HTTP {resp.status_code}", True
    try:
        result = resp.json().get("data", {}).get("result", [])
    except Exception as exc:
        return False, f"{query!r} returned an unparseable body: {_safe_exc(exc)}", True
    if not result:
        return False, (f"{query!r} returned no series — the backend answered but holds no "
                       f"data for this caller. On a multi-tenant backend this is the wrong or "
                       f"missing tenant header (config.prometheusHeaders); "
                       f"otherwise the URL points at an empty Prometheus. Set "
                       f"config.prometheusSanityQuery to '' only if this backend lacks the series"), True
    return True, f"{len(result)} series", False


def check_data_access(url: str, query: str = DEFAULT_SANITY_QUERY) -> tuple[bool, str]:
    """Prove the configured URL + credentials can actually READ data.

    Multi-tenant backends answer HTTP 200 with an EMPTY result when the tenant
    header is missing or wrong, so a reachable URL proves nothing: every
    per-container query would then "succeed" with no series and the sync would
    run on nothing. The sanity query must return at least one series — by
    default `count(container_memory_working_set_bytes)`, a series the tool
    itself reads. An empty `query` disables the check: `(True, "disabled")`
    without any request.

    Returns `(ok, detail)`.
    """
    ok, detail, _retryable = probe_data_access(url, query)
    return ok, detail


def check_connectivity(url: str, sanity_query: str = DEFAULT_SANITY_QUERY) -> str:
    """Probe the Prometheus URL and return a status string.

    Returns "OK (version: <ver>)" on success, "HTTP <code>" on bad response,
    "UNREACHABLE: <err>" on exception, "NO DATA: <why>" when the server
    answers but the data-access sanity query (`check_data_access`) comes back
    empty or rejected. Empty input returns "no URL configured".
    """
    if not url:
        return "no URL configured"
    try:
        resp = _get(f"{url}/api/v1/status/buildinfo", timeout=10)
        if not resp.ok:
            return f"HTTP {resp.status_code}"
        version = resp.json().get("data", {}).get("version", "?")
    except Exception as exc:
        return f"UNREACHABLE: {_safe_exc(exc)}"
    ok, detail = check_data_access(url, sanity_query)
    if not ok:
        return f"NO DATA: {detail}"
    return f"OK (version: {version})"
