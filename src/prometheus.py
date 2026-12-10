"""Prometheus helpers for resource limit and request estimation.

Single-URL model: every query takes the cluster's Prometheus URL directly
(passed in by the caller from `Config.prometheus_url`). The previous
multi-URL `dict[cluster, url]` plumbing was deleted along with multi-cluster
fan-out — the tool now runs one chart release per cluster, so a single URL
is the only thing that ever existed in practice.
"""

import re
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
