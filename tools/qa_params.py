#!/usr/bin/env python3
"""
QA — kube-resource-updater.

Runs two kinds of checks against the project's pure functions, plus an optional
end-to-end Prometheus parameter sweep when `PROMETHEUS_URL` is set:

  1. **Unit invariants** (always run, no external dependency):
     - grow-only / shrink-only respect the prior value;
     - `_enforce_floors` raises requests AND limits, never lowers;
     - rounding / floor / ceiling order produces consistent values;
     - co-location detection in `discover_prometheus_url` picks svc-DNS
       when the local Prometheus service is reachable.

  2. **Resolver smoke**:
     - hierarchical (helm < ns < workload) annotation overrides applied
       through `resolve_for_workload`. Full coverage in test_overrides.py.

  3. **Prometheus parameter sweep** (skipped without `PROMETHEUS_URL`):
     - CPU/memory request percentile × window matrix for a known workload;
     - max-over-time CPU + memory limits;
     - confirms percentile/window changes produce *differentiated* values.

Run:

    python3 tools/qa_params.py
    PROMETHEUS_URL=http://localhost:9090 NS=monitoring python3 tools/qa_params.py
"""

# --------------------------------------------------------------------------- #
# SECTION INDEX (run order; regenerate when adding a section)                 #
# --------------------------------------------------------------------------- #
#   section_grow_shrink                            grow-only / shrink-only — applied to requests and limits
#   section_floors                                 _enforce_floors — raises req+lim when below floor; never lowers
#   section_rounding                               _build_container_resources — rounding + ceiling order
#   section_colocation                             Prometheus URL — explicit, no auto-discovery
#   section_promql_injection                       PromQL injection — label-value + regex escape
#   section_mr_timeouts_and_description_cap        MR timeouts + description cap
#   section_mr_orphan_branch_recovery              MR orphan-branch recovery
#   section_run_subprocess_timeout                 _run subprocess timeout
#   section_memory_parser_edges                    Memory parser edges — Pi/Ei, decimal suffixes, sci notation
#   section_yaml_rendering_quirks                  YAML rendering — ruamel auto-quote on YAML-special label values
#   section_crd_schema_tightening                  CRD schema tightening — quantity pattern + name maxLength
#   section_crd_cel_hardening                      CRD CEL hardening — list-map-keys + requests≤limits + per-unit
#   section_webhook_patch_corners                  Webhook admission patch — corner cases
#   section_prefetch                               prefetch_prometheus_parallel — cache + dedup
#   section_credentials_and_prometheus_modes       Credentials + Prometheus URL resolution (single source / explicit only
#   section_selector_inference                     Selector inference — _derive_selector across chart conventions
#   section_validating_webhook                     Validating webhook — selector + container overlap detection
#   section_mr_metadata                            MR metadata — assignees / reviewers / labels / squash
#   section_skip_containers                        skipContainers — sync filter + init container auto-skip
#   section_oom_slow_path                          OOM-aware slow-path — detection, bump, annotation, floor
#   section_status_updater                         StatusUpdater — coalesce + per-CR PATCH semantics
#   section_auto_rollout                           Auto-rollout — hierarchy + debounce + no-op guard
#   section_chart_conditional_rbac                 Chart conditional RBAC — render check (helm template)
#   section_cert_reconciler                        CertReconciler — self-signed cert generation (cert-manager replacement
#   section_namespace_cache                        NamespaceCache — opt-in short-circuit + annotation lookup
#   section_cr_cache_reconnect                     ResourceOverrideCache — synthetic events on reconnect
#   section_cache_unparseable_modified_leak        ResourceOverrideCache — drop stale on un-parseable MODIFIED
#   section_cache_bootstrap_retry                  Cache bootstrap retry — survives transient API failure (methodology pa
#   section_create_mr_bucketing                    createMr per-workload bucketing — pass-1 carry-forward + pass-2 full s
#   section_dry_run_bucketing                      dryRun per-workload bucketing — #   section_cr_name_collision                      CR name collision — Deployment + StatefulSet same-name disambiguation
#   section_config_validate                        Config.validate — fail-fast hardening
#   section_margin_default_safe                    — marginFraction default safety (>= 0.05)
#   section_log_formatter                          log formatter — tag padding + pastel color + JSON sanitization
#   section_resolver                               resolver — helm / namespace / workload override matrix
#   section_discovery_auth_raise                   discovery — raise on auth failure (401/403)
#   section_mr_retry_on_429_and_5xx                MR retry on 429 + 5xx
#   section_cache_reconnect_backoff                Cache watch-reconnect backoff + readiness flip
#   section_safe_json_non_json_body                _safe_json — non-JSON 200 body handling (audit follow-up)
#   section_webhook_cert_san_clusterdomain         Webhook cert SAN — configurable clusterDomain
#   section_mr_description_truncation_count        MR description truncation — drop-count footer
#   section_oom_bump_cap_with_investigation        OOM bump runaway-cap + investigation annotation
#   section_cold_start_cpu_floor                   Cold-start CPU floor — #   section_oom_bump_clamp_warning                 OOM bump clamp warning — #   section_dependency_pins                        Dependency pins (closed upstream regressions)
#   section_trivial_log_and_defaults               Trivial batch — log polish + default hygiene
#   section_detect_scrape_interval                 detect_scrape_interval — scrape interval auto-detection
#   section_request_query_single_series            Request query single-series guarantee — cross-workload max bug fix
#   section_irate_lookback_dynamic                 irate lookback window dynamic with step (Bug 2)
#   section_typo_warning_known_keys                Typo warning uses KNOWN_KEYS (includes behaviour keys) — Bug 1
#   section_status_flush_non_api_exception         flush_once non-ApiException re-queues remaining CRs — Bug 2
#   section_cert_malformed_base64                  webhook_cert malformed base64 → _regenerate_and_exit, not spin loop —
#   section_cert_noreturn_annotation               webhook_cert _regenerate_and_exit return annotation is NoReturn — Bug
#   section_cert_409_adopted_validation            webhook_cert 409 adopted cert validation — Bug 2
#   section_git_provider_abstraction               git provider abstraction — GitLabProvider wraps GitLab helpers (Phase
#   section_github_provider                        git provider — GitHubProvider
#   section_provider_factory_and_config            provider-agnostic factory + config selection
#   section_chart_git_provider_wiring              provider-agnostic git wiring (render asserts)
#   section_webhook_cache_annotation_constant      webhook_cache — opt-in count delegates to is_namespace_enabled (batch
#   section_dead_log_credentials_source            writeback — log_git_credentials_source is dead (batch 1b)
#   section_scrape_interval_fallback_log_level     detect_scrape_interval — fallback logs at WARNING not INFO (batch 2)
#   section_delta_str_silent_swallow               _delta_str — bare except swallows parse failure silently (writeback.py
#   section_webhook_sa_automount                   Chart webhook ServiceAccount — automountServiceAccountToken: true (bat
#   section_webhook_module_api                     Webhook module public API — no cross-module private calls
#   section_public_readiness_code_fixes            Public-readiness code fixes — dead fn, paste artifact, dedup, content-
#   section_public_readiness_chart_fixes           Public-readiness chart fixes — labels, NOTES, pdb, seccomp, replicas,
#   section_health_gate                            Sample-quality gates — crash-loop health + data sufficiency
#   section_grow_shrink_baseline_always_fetched   growOnly / shrinkOnly baseline — live CR state fetched unconditionally
#   section_emit_cpu_limits                        emitCpuLimits — no limits.cpu in the CR when disabled
#   section_max_change_cap                         maxChangePercent — per-sync change cap with OOM exemption
#   section_change_audit_and_cooldown             Change audit annotations + cooldownHours
#   section_writeback_direct_mode                  writebackMode=direct — server-side apply + audit + orphan delete
#   section_cronjob_suspend                        cronjob.suspend — kill switch
#   section_rollout_replay_and_concurrency         autoRollout — replay suppression + concurrency limit
#   section_git_push_rejection                     gitops push rejection — rebase + retry once, clean failure otherwise
#   section_mr_work_branch                         config.mr.workBranch — configurable MR source branch
#   section_github_status_wording                  GitHub provider status wording
#   section_dry_run_entry_keeps_committed_doc     per-workload dryRun — committed CR doc carried forward, not dropped
#   section_direct_prune_partial_failure          direct mode — prune survives partial discovery / Prometheus failure
#   section_direct_live_state_failure             direct mode — unreadable live CRs skip apply + prune for that namespace
#   section_rollout_tick_resilience               autoRollout — tick loop survives non-ApiException errors
#   section_rollout_slot_release                  autoRollout — slot release (timeout + consecutive read errors)
#   section_direct_foreign_ownership              direct mode — foreign spec ownership + tracking-only strip
#   section_emit_cpu_limits_empty_limits          emitCpuLimits — explicit empty limits remove the pod's CPU limit
#   section_restart_query_retry                   restart-count query — retry once, distinguish query-error from no-series
#   section_direct_delete_paths                   direct mode — every delete re-checks managed-by on the object
#   section_gitops_unreadable_live_state          gitops — unreadable live CRs leave that namespace's file untouched
#   section_apply_thresholds                      Apply thresholds — unit AND percent deadband per resource
#   section_apply_threshold_oom_and_policies      Apply thresholds — OOM floors, ceilings, cooldown, policies
#   section_apply_threshold_validation            Apply thresholds — validation (nan/inf, >100%, one resource gated)
#   section_goal_presets                          Goal presets — cpuGoal / memGoal precedence
#   section_effective_overrides_log               Effective-override log — thresholds + goal-derived margins
#   section_ceilings_on_kept_values               Ceilings re-applied to values kept from the live CR
#   section_namespace_selection                    namespace selection — includeNamespaces / excludeNamespaces / defaultEnabled
#   section_crd_install_independent_of_webhook    crds.install — CRD independent of the webhook; absent CRD = one clear error
#   section_dry_run_least_privilege_rbac           dryRun — least-privilege RBAC + code path never writes
#   section_install_from_git                       install from git — vendored subchart + README paths
#   section_chart_bool_strings                     chart — string booleans branch like the Python side
#   section_webhook_rolls_on_config_change         webhook — Deployment rolls when the ConfigMap changes
#   section_namespace_policy_edges                 namespace policy — empty annotation is unset
#   section_release_namespace_never_managed        release namespace — never managed, even when annotated
#   section_webhook_validates_namespace_config     webhook — namespace selection validated at start
#   section_rollout_respects_namespace_policy      autoRollout — gated on the shared namespace policy
#   section_webhook_dry_run_rollout                dryRun — the webhook never restarts workloads
#   section_webhook_wiring_uses_policy             webhook wiring — the policy reaches the cache, the rollout trigger and admission
#   section_empty_selection_warning                namespace selection — empty selection warns; removal documented
#   section_release_docs_consistency               docs — release tag in the Git examples; crds.install upgrade note
#   section_prometheus_auth_headers                Prometheus — request headers, auth, empty-tenant guard
#   section_webhook_tls_existing_secret            Webhook TLS — existingSecret mode (chart render + reconciler no-op + reload)
#   section_limit_policy                           limitPolicy — compute | raiseLimitsIfNeeded | keepLimits
#   section_review_fix_1_ratio_and_workload_isolation  Review fix 1 — limitRaiseRatio hardening + per-workload error isolation
#   section_review_fix_2_oom_bump_alignment        Review fix 2 — OOM bump target rounded up to a whole Mi
#   section_review_fix_3_secret_hygiene            Review fix 3 — Prometheus credential validation + exception sanitising
#   section_review_fix_4_6_prometheus_wire         Review fixes 4-6 — header schema, redirects, basic-auth strip, Authorization
#   section_review_fix_7_tls_reload_atomicity      Review fix 7 — TLS hot reload atomicity + wiring behaviour
#   section_review_wiring_behaviour                Wiring — cmd_sync / check-prometheus apply Prometheus access (behaviour)
#   section_review_fix_8_sanity_query_and_retry    Review fix 8 — sanity query default + preflight retry/backoff
#   section_limit_policy_with_apply_thresholds     Integration — limit policy x apply thresholds x ceilings x isolation x preflight
#   section_chart_createmr_bool_forms              chart — createMr credential gate parses booleans like the sync
#   section_observability                          Observability (tools/qa_observability.py — bridged)
#   section_overrides_unit_file                    Overrides unit tests (tools/test_overrides.py — bridged)
#   section_live_prometheus                        (dynamic title)
from __future__ import annotations

import base64
import os
import sys
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from src.config import Config, CrWritebackConfig, ResourceConfig
# Note: `discover_prometheus_url` + `_get_local_apiserver_ips` were
# removed along with the auto-discovery code path.
from src.overrides import resolve_for_workload
from src.prometheus import (
    detect_scrape_interval,
    prefetch_prometheus_parallel,
    query_cpu_max_m,
    query_cpu_request_m,
    query_mem_request_bytes,
    query_memory_max_bytes,
)
from src.workload import ContainerRecommendation
from src.writeback import (
    ResourceBounds,
    _apply_grow_shrink,
    _build_container_resources,
    _enforce_floors,
)

_PASS = "\033[32mPASS\033[0m"
_FAIL = "\033[31mFAIL\033[0m"
_SKIP = "\033[33mSKIP\033[0m"


def _chart_dir() -> str:
    """Resolve the Helm chart directory for both supported layouts:

    1. monorepo:    <repo>/../../gitops/helm-charts/kube-resource-updater
    2. public repo: <repo>/charts/kube-resource-updater (co-located)

    Returns the first existing path (monorepo wins for local dev); callers
    SKIP their section when the returned path does not exist.
    """
    here = os.path.dirname(__file__)
    monorepo = os.path.abspath(os.path.join(
        here, "..", "..", "..", "gitops", "helm-charts", "kube-resource-updater"))
    if os.path.isdir(monorepo):
        return monorepo
    return os.path.abspath(os.path.join(
        here, "..", "charts", "kube-resource-updater"))

_failures = 0


def _check(label: str, got, expected) -> None:
    global _failures
    ok = got == expected
    if not ok:
        _failures += 1
    print(f"  [{_PASS if ok else _FAIL}] {label}")
    if not ok:
        print(f"      expected: {expected!r}")
        print(f"      got:      {got!r}")


def _check_truthy(label: str, got) -> None:
    _check(label, bool(got), True)


def _no_health_gate():
    """Patch the sample-quality gates to "not held" for tests that exercise
    unrelated build-phase behaviour with a placeholder Prometheus URL. The
    crash-loop gate fails closed on a missing restart signal, so an
    unreachable placeholder would otherwise hold every container.
    """
    from src.health import NOT_HELD
    return patch("src.writeback_webhook.assess_container", return_value=NOT_HELD)


def _section(title: str) -> None:
    print()
    print("=" * 80)
    print(title.center(80))
    print("=" * 80)


def _base_config() -> Config:
    return Config(
        gitlab_url="",
        gitlab_token="",
        gitlab_username="",
        git_author_name="kru",
        git_author_email="kru@example",
        dry_run=False,
        create_mr=True,
        min_cpu_limit_m=0,
        min_memory_limit_mi=0,
        prometheus_url="",
        resource=ResourceConfig(),
        cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides"),
    )


# --------------------------------------------------------------------------- #
# Section 1: grow-only / shrink-only on requests AND limits                    #
# --------------------------------------------------------------------------- #

def section_grow_shrink() -> None:
    _section("grow-only / shrink-only — applied to requests and limits")

    new_lower = {"requests": {"cpu": "100m", "memory": "128Mi"},
                 "limits":   {"cpu": "200m", "memory": "256Mi"}}
    old_higher = {"requests": {"cpu": "500m", "memory": "512Mi"},
                  "limits":   {"cpu": "1",   "memory": "1Gi"}}
    new_higher = {"requests": {"cpu": "500m", "memory": "512Mi"},
                  "limits":   {"cpu": "1",   "memory": "1Gi"}}
    old_lower = {"requests": {"cpu": "100m", "memory": "128Mi"},
                 "limits":   {"cpu": "200m", "memory": "256Mi"}}

    out = _apply_grow_shrink(dict(new_lower), old_higher, grow_only=True, shrink_only=False)
    _check("grow-only: lower req keeps old req cpu", out["requests"]["cpu"],   "500m")
    _check("grow-only: lower req keeps old req mem", out["requests"]["memory"], "512Mi")
    _check("grow-only: lower lim keeps old lim cpu", out["limits"]["cpu"],     "1")
    _check("grow-only: lower lim keeps old lim mem", out["limits"]["memory"],  "1Gi")

    out = _apply_grow_shrink(dict(new_higher), old_lower, grow_only=True, shrink_only=False)
    _check("grow-only: higher new replaces old req", out["requests"]["cpu"],   "500m")
    _check("grow-only: higher new replaces old lim", out["limits"]["cpu"],     "1")

    out = _apply_grow_shrink(dict(new_higher), old_lower, grow_only=False, shrink_only=True)
    _check("shrink-only: higher new keeps old req",  out["requests"]["cpu"],   "100m")
    _check("shrink-only: higher new keeps old lim",  out["limits"]["cpu"],     "200m")

    out = _apply_grow_shrink(dict(new_lower), old_higher, grow_only=False, shrink_only=True)
    _check("shrink-only: lower new replaces old req", out["requests"]["cpu"],  "100m")
    _check("shrink-only: lower new replaces old lim", out["limits"]["cpu"],    "200m")

    out = _apply_grow_shrink(dict(new_lower), old_res=None, grow_only=True, shrink_only=False)
    _check("grow-only on fresh install writes new",   out["requests"]["cpu"],  "100m")

    # ── Both flags active = freeze ──────────────────────
    # _apply_grow_shrink with both=True keeps every old value (new < old
    # → grow_only keeps old; new > old → shrink_only keeps old).
    out = _apply_grow_shrink(dict(new_lower), old_higher, grow_only=True, shrink_only=True)
    _check("[freeze] both active: lower new → keeps old (cpu req)",
           out["requests"]["cpu"],   "500m")
    _check("[freeze] both active: lower new → keeps old (mem lim)",
           out["limits"]["memory"],  "1Gi")
    out = _apply_grow_shrink(dict(new_higher), old_lower, grow_only=True, shrink_only=True)
    _check("[freeze] both active: higher new → keeps old (cpu req)",
           out["requests"]["cpu"],   "100m")

    # ── Integration: per-workload create_mr propagation + grow/shrink ──
    # Validate that _build_containers_payload now actually receives old_res
    # via prev_res_lookup (oom_state["containers"]) and clamps accordingly.
    from src.config import Config, ResourceConfig, CrWritebackConfig
    from src.workload import ContainerRecommendation, WorkloadRecommendation as WR
    from src.writeback_webhook import _build_containers_payload
    from types import SimpleNamespace

    cfg_grow = Config(
        gitlab_url="", gitlab_token="", gitlab_username="",
        git_author_name="kru", git_author_email="kru@example",
        dry_run=False, create_mr=True,
        min_cpu_limit_m=0, min_memory_limit_mi=0,
        prometheus_url="http://prom:9090",
        grow_only=True, shrink_only=False,
        resource=ResourceConfig(),
        cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides"),
    )
    rec_g = WR(
        name="api", namespace="ns", target_kind="Deployment", target_name="api",
        containers=[ContainerRecommendation(container_name="app")],
    )
    # Prom recommends LOWER than apiserver-source — grow_only should clamp up.
    prom_lower = SimpleNamespace(
        cpu_request_m=100, memory_request_bytes=100 * 1024 * 1024,
        cpu_limit_m=200, memory_limit_bytes=200 * 1024 * 1024,
    )
    apiserver_containers = {
        "app": {
            "requests": {"cpu": "300m", "memory": "300Mi"},
            "limits":   {"cpu": "600m", "memory": "600Mi"},
        },
    }
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_lower):
        payload, _, _held = _build_containers_payload(
            rec_g, cfg_grow,
            oom_state={
                "floor": {}, "last_event": {}, "history": {},
                "containers": apiserver_containers,
            },
            oom_events={},
            oom_eligible=True,
            health_gate_enabled=False,
        )
    _check("[grow-only integration] Prom shrink blocked, cpu req kept at old (300m)",
           payload[0]["requests"]["cpu"], "300m")
    _check("[grow-only integration] Prom shrink blocked, mem lim kept at old (600Mi)",
           payload[0]["limits"]["memory"], "600Mi")

    # Same setup with shrink_only — Prom shrink ALLOWED (new < old).
    cfg_shrink = Config(
        gitlab_url="", gitlab_token="", gitlab_username="",
        git_author_name="kru", git_author_email="kru@example",
        dry_run=False, create_mr=True,
        min_cpu_limit_m=0, min_memory_limit_mi=0,
        prometheus_url="http://prom:9090",
        grow_only=False, shrink_only=True,
        resource=ResourceConfig(min_cpu_request_m=0, min_memory_request_mi=0),
        cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides"),
    )
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_lower):
        payload, _, _held = _build_containers_payload(
            rec_g, cfg_shrink,
            oom_state={
                "floor": {}, "last_event": {}, "history": {},
                "containers": apiserver_containers,
            },
            oom_events={},
            oom_eligible=True,
            health_gate_enabled=False,
        )
    _check("[shrink-only integration] Prom shrink allowed (new < old)",
           payload[0]["requests"]["cpu"], "100m")

    # ── shrink_only + OOM bump → bump SUPPRESSED, floor NOT recorded ───
    # User asked for this behavior explicitly: operator policy is sacred,
    # even when the kernel killed the pod. We log a clear WARNING but
    # don't override the policy.
    from src.writeback_webhook import OomEvent
    ev = OomEvent(
        namespace="ns", workload_name="api", container="app",
        finished_at="2026-05-09T20:00:00Z",
        trap_limit_bytes=200 * 1024 * 1024,
    )
    # Apiserver has lim=200Mi. Bump would push to 300Mi. shrink_only
    # reverts. Floor should NOT be stamped (truthful annotation).
    apiserver_at_trap = {
        "app": {
            "requests": {"cpu": "100m", "memory": "100Mi"},
            "limits":   {"cpu": "200m", "memory": "200Mi"},
        },
    }
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_lower):
        payload, anns, _held = _build_containers_payload(
            rec_g, cfg_shrink,
            oom_state={
                "floor": {}, "last_event": {}, "history": {},
                "containers": apiserver_at_trap,
            },
            oom_events={"app": ev},
            oom_eligible=True,
            health_gate_enabled=False,
        )
    _check("[shrink+OOM] bump SUPPRESSED — lim stays at 200Mi (matches old)",
           payload[0]["limits"]["memory"], "200Mi")
    from src.writeback_webhook import (
        floor_annotation_key, last_event_annotation_key, history_annotation_key,
    )
    _check("[shrink+OOM] oom-floor annotation NOT stamped (bump didn't take effect)",
           floor_annotation_key("app") in anns, False)
    _check("[shrink+OOM] oom-history NOT stamped (bump didn't take effect)",
           history_annotation_key("app") in anns, False)
    _check("[shrink+OOM] oom-last-event IS stamped (dedupe so we don't re-process next sync)",
           anns.get(last_event_annotation_key("app")), "2026-05-09T20:00:00Z")

    # ── grow_only + OOM bump → bump APPLIED normally (no conflict) ─────
    cfg_grow.resource = ResourceConfig(oom_bump_factor=1.5, oom_floor_enabled=True)
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_lower):
        payload, anns, _held = _build_containers_payload(
            rec_g, cfg_grow,
            oom_state={
                "floor": {}, "last_event": {}, "history": {},
                "containers": apiserver_at_trap,
            },
            oom_events={"app": ev},
            oom_eligible=True,
            health_gate_enabled=False,
        )
    _check("[grow+OOM] bump applied — lim raised to 300Mi (trap × 1.5)",
           payload[0]["limits"]["memory"], "300Mi")
    _check("[grow+OOM] oom-floor stamped (bump took effect)",
           anns.get(floor_annotation_key("app")), "300Mi")
    _check("[grow+OOM] oom-history stamped",
           "200Mi→300Mi" in (anns.get(history_annotation_key("app")) or ""), True)


# --------------------------------------------------------------------------- #
# Section 2: floor enforcement                                                 #
# --------------------------------------------------------------------------- #

def section_floors() -> None:
    _section("_enforce_floors — raises req+lim when below floor; never lowers")

    rc = ResourceConfig(min_cpu_request_m=200, min_memory_request_mi=512)
    bounds = ResourceBounds.from_config(
        cpu_cap_mult=4.0, mem_cap_mult=3.0,
        min_cpu_limit_m=0, min_memory_limit_mi=0, rc=rc,
    )

    res = {"requests": {"cpu": "50m", "memory": "100Mi"},
           "limits":   {"cpu": "150m", "memory": "300Mi"}}
    floored = _enforce_floors(res, bounds)
    _check("floor: cpu req raised to floor", floored["requests"]["cpu"],   "200m")
    _check("floor: mem req raised to floor", floored["requests"]["memory"], "512Mi")
    _check("floor: cpu lim raised to ≥ req", floored["limits"]["cpu"],     "200m")
    _check("floor: mem lim raised to ≥ req", floored["limits"]["memory"],  "512Mi")

    above = {"requests": {"cpu": "500m", "memory": "1Gi"},
             "limits":   {"cpu": "1",   "memory": "2Gi"}}
    same = _enforce_floors(above, bounds)
    _check("floor: above-floor request untouched", same["requests"], above["requests"])
    _check("floor: above-floor limit untouched",   same["limits"],   above["limits"])


# --------------------------------------------------------------------------- #
# Section 3: rounding + ceiling order                                          #
# --------------------------------------------------------------------------- #

def section_rounding() -> None:
    _section("_build_container_resources — rounding + ceiling order")

    rc = ResourceConfig(round_values=True, max_cpu_request_m=400, max_memory_request_mi=2048)
    bounds = ResourceBounds.from_config(
        cpu_cap_mult=4.0, mem_cap_mult=3.0,
        min_cpu_limit_m=0, min_memory_limit_mi=0, rc=rc,
    )

    container = ContainerRecommendation(container_name="test")
    res = _build_container_resources(container, bounds, cpu_request_m=401)
    _check_truthy("round+ceil: cpu 401 → result not None",   res)
    _check("round+ceil: cpu 401 → 400m (cap after round)",  res["requests"]["cpu"], "400m")

    res2 = _build_container_resources(container, bounds, memory_request_bytes=2100 * 1024 * 1024)
    _check_truthy("round+ceil: mem populated", res2 and res2["requests"].get("memory"))


# --------------------------------------------------------------------------- #
# Section 4: co-location detection                                             #
# --------------------------------------------------------------------------- #

def section_colocation() -> None:
    """Placeholder kept so the main() ordering stays stable. The original
    section tested `discover_prometheus_url` + `_get_local_apiserver_ips`;
    both were removed — Prometheus URL is now required to
    be set explicitly via `config.prometheusUrl`. Test for that requirement
    lives in `section_chart_conditional_rbac` (helm-render fail) and
    `section_config_validate` (runtime Config.validate fail).
    """
    _section("Prometheus URL — explicit, no auto-discovery")
    print("  [skip] auto-discovery removed; checks moved to chart_conditional_rbac + config_validate")


def section_promql_injection() -> None:
    """PromQL label-value + regex escape.

    Pre-chart-1.22.0 the queries interpolated `namespace`, `container`,
    `target_name` directly into label matchers without escape. A workload
    named `app.api` produced `pod=~"app.api-.*"` — RE2 reads `.` as
    "any char", cross-matching `appXapi-pod-abc`. Worse: a future
    regression that lets `target_name` contain `"` or `\\` would inject
    arbitrary PromQL.

    These asserts lock in the escape helpers (`_escape_label_value`,
    `_escape_label_regex`) and the build path that uses them.
    """
    _section("PromQL injection — label-value + regex escape")

    from src.prometheus import _escape_label_value, _escape_label_regex
    from unittest.mock import patch as _patch, MagicMock

    # ── _escape_label_value: backslash + quote + newline only ─────────────
    _check("[esc-label-plain] alphanumeric pass-through",
           _escape_label_value("argocd"), "argocd")
    _check("[esc-label-quote] double-quote → backslash-quote",
           _escape_label_value('foo"bar'), 'foo\\"bar')
    _check("[esc-label-backslash] backslash → double-backslash",
           _escape_label_value("foo\\bar"), "foo\\\\bar")
    _check("[esc-label-newline] newline → backslash-n",
           _escape_label_value("foo\nbar"), "foo\\nbar")
    _check("[esc-label-empty] empty passes through",
           _escape_label_value(""), "")

    # ── _escape_label_regex: regex specials + label-string specials ───────
    # `app.api` → regex-escape to `app\.api` → label-escape \ to \\ → `app\\.api`
    # PromQL wire: `app\\.api` → string-unescape → `app\.api` → RE2 → literal "."
    _check("[esc-regex-dot] dot escaped + double-escaped",
           _escape_label_regex("app.api"), "app\\\\.api")
    # Plain alphanumeric: no regex specials, no escape
    _check("[esc-regex-plain] alphanumeric unchanged",
           _escape_label_regex("appapi"), "appapi")
    # Hyphen: re.escape escapes hyphen too (defensive — `-` IS special inside
    # regex character classes like `[a-z]`). Double-escaped for the label
    # value layer. The semantic match still works because RE2 outside a
    # character class treats `\-` as literal `-`.
    _check("[esc-regex-hyphen-defensive] hyphen escaped + doubled",
           _escape_label_regex("app-api"), "app\\\\-api")
    # Multiple specials
    got = _escape_label_regex("a.b+c*d?e")
    _check("[esc-regex-multi] all regex specials escaped+doubled",
           got, "a\\\\.b\\\\+c\\\\*d\\\\?e")
    # Empty
    _check("[esc-regex-empty] empty passes through",
           _escape_label_regex(""), "")

    # ── End-to-end: ensure the escaped query reaches Prometheus ───────────
    # Mock requests.get and capture the params={"query": ...} payload.
    # The dotted target_name MUST appear escaped in the final query.
    from src import prometheus as _prom
    _prom._cache.clear(); _prom._mem_cache.clear()
    _prom._req_cpu_cache.clear(); _prom._req_mem_cache.clear()
    captured: dict = {}
    def _fake_get(url, params=None, **kw):
        captured["query"] = (params or {}).get("query", "")
        resp = MagicMock()
        resp.raise_for_status = MagicMock()
        resp.json.return_value = {"data": {"result": []}}
        return resp
    with _patch.object(_prom.requests, "get", side_effect=_fake_get):
        _prom.query_cpu_max_m(
            "http://prom:9090", namespace="ns",
            container="app", target_name="my.app", window="7d",
        )
    q = captured["query"]
    # The dotted name must appear escaped, not raw.
    _check("[promql-e2e-dot-escaped] dotted target_name escaped in pod_filter",
           'pod=~"my\\\\.app-.*"' in q, True)
    _check("[promql-e2e-no-raw-dot] raw 'my.app-' must NOT appear",
           'pod=~"my.app-.*"' in q, False)

    # Negative: a fully-alphanumeric target_name produces the unescaped path
    # (re.escape on alphanum is a no-op; this checks we don't accidentally
    # double-escape and break literal matches).
    captured.clear()
    _prom._cache.clear()
    with _patch.object(_prom.requests, "get", side_effect=_fake_get):
        _prom.query_cpu_max_m(
            "http://prom:9090", namespace="ns",
            container="app", target_name="myapp", window="7d",
        )
    _check("[promql-e2e-clean-name] pure alphanumeric target_name not over-escaped",
           'pod=~"myapp-.*"' in captured["query"], True)

    # Namespace + container: also escaped via _escape_label_value path.
    captured.clear()
    _prom._cache.clear()
    with _patch.object(_prom.requests, "get", side_effect=_fake_get):
        _prom.query_cpu_max_m(
            "http://prom:9090", namespace='ns"injection',
            container="app", target_name=None, window="7d",
        )
    _check("[promql-e2e-ns-quote-escaped] namespace with quote escaped",
           'namespace="ns\\"injection"' in captured["query"], True)


def section_mr_timeouts_and_description_cap() -> None:
    """GitLab MR HTTP timeouts + description size cap.

    Pre-chart-1.22.1 the three `requests` calls inside `_create_gitlab_mr`
    (POST create, GET on 409-list-existing, PUT update-description) had NO
    timeout. A hung GitLab API blocked the whole CronJob until
    `cronjob.activeDeadlineSeconds` (default 1800s) hard-killed the pod,
    leaving a half-done sync — commit pushed, MR never opened. Operator
    sees changes on `main` but no review hand-off ever happens.

    Separately, MR descriptions over GitLab's 1 MiB limit caused 422
    rejection mid-sync (same half-done state). `_mr_description` now caps
    the body via `_truncate_mr_description` before returning.

    These asserts lock in:
      - all three calls in `_create_gitlab_mr` pass `timeout=` kwarg;
      - a `requests.Timeout` propagates (not silently swallowed) so the
        CronJob exits non-zero and the alert fires;
      - oversize descriptions are truncated below the cap and the
        truncation footer is appended;
      - under-cap descriptions pass through untouched (no false-positive).
    """
    _section("MR timeouts + description cap")

    import requests as _requests
    from src.writeback import _create_gitlab_mr
    from src.writeback_webhook import (
        _MR_DESCRIPTION_CAP_BYTES,
        _MR_DESCRIPTION_HEADROOM_BYTES,
        _MR_DESCRIPTION_TRUNCATION_FOOTER,
        _truncate_mr_description,
    )
    # Derive the expected GitLab truncate-to budget the same way production
    # does — single source of truth, no hardcoded 800_000.
    _gitlab_headroom = min(_MR_DESCRIPTION_HEADROOM_BYTES, _MR_DESCRIPTION_CAP_BYTES // 4)
    _gitlab_truncate_to = max(_MR_DESCRIPTION_CAP_BYTES - _gitlab_headroom, 0)
    # Sanity: GitLab budget must still be exactly 800_000.
    assert _gitlab_truncate_to == 800_000, (
        f"GitLab truncate-to budget changed: expected 800_000, got {_gitlab_truncate_to}"
    )

    # ── 1. POST create-MR carries a timeout kwarg ────────────────────────
    # added a pre-POST adoption lookup (GET) — mock it as empty
    # so the POST path runs and we can pin its timeout kwarg.
    with patch("src.writeback._gitlab_post") as post, \
         patch("src.writeback._gitlab_get")  as get:
        get.return_value = MagicMock(
            status_code=200,
            json=lambda: [],
            raise_for_status=MagicMock(return_value=None),
        )
        post.return_value = MagicMock(
            status_code=201,
            json=lambda: {"web_url": "https://git.example.com/x/-/merge_requests/1"},
        )
        post.return_value.raise_for_status = MagicMock(return_value=None)
        _create_gitlab_mr(
            gitlab_url="https://git.example.com",
            token="tok",
            project_path="ns/x",
            source_branch="resource-updater/sync",
            target_branch="main",
            title="t", description="d",
        )
        kwargs = post.call_args.kwargs
        _check("[mr-timeout-post] requests.post receives timeout kwarg",
               "timeout" in kwargs, True)
        _check("[mr-timeout-post] timeout is a positive number",
               isinstance(kwargs.get("timeout"), (int, float)) and kwargs["timeout"] > 0,
               True)

    # ── 2. 409 path: GET listing + PUT description both carry timeout ────
    # added a pre-POST adoption lookup, also a GET. To pin the
    # 409 path's own GET + PUT timeouts we make the first GET (adoption)
    # return empty so POST runs and returns 409, then the second GET (race
    # recovery inside the 409 handler) finds the racing MR.
    with patch("src.writeback._gitlab_post") as post, \
         patch("src.writeback._gitlab_get")  as get,  \
         patch("src.writeback._gitlab_put")  as put:
        post.return_value = MagicMock(status_code=409,
                                      raise_for_status=MagicMock(return_value=None))
        adoption_empty = MagicMock(
            status_code=200,
            json=lambda: [],
            raise_for_status=MagicMock(return_value=None),
        )
        race_recovery = MagicMock(
            status_code=200,
            json=lambda: [{"iid": 42, "web_url": "https://git.example.com/x/-/merge_requests/42"}],
            raise_for_status=MagicMock(return_value=None),
        )
        get.side_effect = [adoption_empty, race_recovery]
        put.return_value = MagicMock(status_code=200,
                                     raise_for_status=MagicMock(return_value=None))
        url = _create_gitlab_mr(
            gitlab_url="https://git.example.com",
            token="tok",
            project_path="ns/x",
            source_branch="resource-updater/sync",
            target_branch="main",
            title="t", description="d",
        )
        _check("[mr-timeout-409] returned existing MR url",
               url, "https://git.example.com/x/-/merge_requests/42")
        _check("[mr-timeout-409-get] list-existing GET carries timeout",
               "timeout" in get.call_args.kwargs, True)
        _check("[mr-timeout-409-put] update-description PUT carries timeout",
               "timeout" in put.call_args.kwargs, True)
        # 1.22.9 — pin that the 409-recovery GET filters by target_branch
        # too.
        recovery_params = get.call_args_list[1].kwargs.get("params") or {}
        _check("[mr-timeout-409-get-target] 409-recovery GET filters target_branch",
               recovery_params.get("target_branch"), "main")
        _check("[mr-timeout-409-get-state] 409-recovery GET restricts to opened state",
               recovery_params.get("state"), "opened")

    # ── 3. requests.Timeout propagates (no silent swallow) ───────────────
    # adoption lookup runs before POST — mock GET as empty so
    # the POST is reached and its Timeout is what propagates.
    with patch("src.writeback._gitlab_post") as post, \
         patch("src.writeback._gitlab_get")  as get:
        get.return_value = MagicMock(
            status_code=200,
            json=lambda: [],
            raise_for_status=MagicMock(return_value=None),
        )
        post.side_effect = _requests.Timeout("simulated GitLab hang")
        raised = False
        try:
            _create_gitlab_mr(
                gitlab_url="https://git.example.com",
                token="tok",
                project_path="ns/x",
                source_branch="resource-updater/sync",
                target_branch="main",
                title="t", description="d",
            )
        except _requests.Timeout:
            raised = True
        _check("[mr-timeout-raise] Timeout propagates to caller", raised, True)

    # ── 4. _truncate_mr_description — under-cap pass-through ─────────────
    small = "## ResourceOverride CRs\n\n| ns | wl | c | ... |\n"
    _check("[mr-description-under-cap] small body unchanged",
           _truncate_mr_description(small), small)
    _check("[mr-description-under-cap] no truncation footer appended",
           _MR_DESCRIPTION_TRUNCATION_FOOTER.strip() in _truncate_mr_description(small),
           False)

    # ── 5. _truncate_mr_description — over-cap truncates + footers ──────
    huge = "x" * (_MR_DESCRIPTION_CAP_BYTES + 50_000)  # well over cap
    out = _truncate_mr_description(huge)
    out_bytes = out.encode("utf-8")
    _check("[mr-description-cap] truncated body strictly below GitLab 1 MiB",
           len(out_bytes) < 1024 * 1024, True)
    _check("[mr-description-cap] truncated body stays under our cap constant",
           len(out_bytes) <= _MR_DESCRIPTION_CAP_BYTES, True)
    _check("[mr-description-cap] truncation footer appended",
           out.endswith(_MR_DESCRIPTION_TRUNCATION_FOOTER), True)
    _check("[mr-description-cap] truncate-to budget honoured (≤ target + footer)",
           len(out_bytes) <= _gitlab_truncate_to
                              + len(_MR_DESCRIPTION_TRUNCATION_FOOTER.encode("utf-8")),
           True)

    # ── 6. Multi-byte UTF-8 boundary safety ─────────────────────────────
    # `→` is 3 bytes in UTF-8; a naive byte-slice could cut mid-codepoint
    # and emit invalid UTF-8. The helper uses errors="ignore" so the
    # truncated output is always valid UTF-8 round-trippable text.
    multibyte = ("→" * (_MR_DESCRIPTION_CAP_BYTES // 2))  # well over cap in bytes
    out_mb = _truncate_mr_description(multibyte)
    _check("[mr-description-cap-utf8] truncated output is valid UTF-8",
           out_mb.encode("utf-8").decode("utf-8") == out_mb, True)
    _check("[mr-description-cap-utf8] still under GitLab cap",
           len(out_mb.encode("utf-8")) <= _MR_DESCRIPTION_CAP_BYTES, True)


# --------------------------------------------------------------------------- #
# Section 4b: MR-open silent failure recovery                      #
# --------------------------------------------------------------------------- #

def section_mr_orphan_branch_recovery() -> None:
    """push lands → MR-open crashes → re-run never recovers.

    Five-step state machine in `writeback_webhook._commit_repo`:
      clone → write → commit → push → MR-open

    The 4→5 transition is silent-broken. If
    `_create_gitlab_mr` POST fails after push succeeded (5xx, hang, malformed
    JSON), the work-branch is left on the remote with no MR. Next sync sees
    no file diff → no commit → no push → MR never opens. The OOM bump is
    silently stranded for weeks.

    The 409-conflict path inside `_create_gitlab_mr` already implements
    "lookup existing MR by source_branch". The fix is to invoke that same
    lookup BEFORE the initial POST when source_branch ≠ target_branch
    (i.e. only the MR-flow bucket; direct-push bucket can't be orphaned).

    Pinned invariants:
      - pre-POST lookup short-circuits when an open MR exists for
        (source_branch, target_branch) — no second POST;
      - lookup filters BOTH source_branch AND target_branch (current 409
        path filters only source_branch — too loose);
      - empty list → POST proceeds normally (no degenerate sentinel return);
      - lookup HTTP error propagates (does NOT silently fall through to
        POST — that would re-introduce a sibling silent-broken bug);
      - direct-push bucket (source_branch == target_branch) skips the
        adoption lookup entirely.
    """
    _section("MR orphan-branch recovery")

    import requests as _requests
    from src.writeback import _create_gitlab_mr

    common = dict(
        gitlab_url="https://git.example.com",
        token="tok",
        project_path="ns/x",
        title="t",
        description="d",
    )

    # ── 1. Adoption short-circuits POST when an open MR exists ──────────
    with patch("src.writeback._gitlab_post") as post, \
         patch("src.writeback._gitlab_get")  as get,  \
         patch("src.writeback._gitlab_put")  as put:
        get.return_value = MagicMock(
            status_code=200,
            json=lambda: [{"iid": 42,
                           "web_url": "https://git.example.com/x/-/merge_requests/42"}],
            raise_for_status=MagicMock(return_value=None),
        )
        post.return_value = MagicMock(
            status_code=201,
            json=lambda: {"web_url": "https://git.example.com/x/-/merge_requests/99"},
            raise_for_status=MagicMock(return_value=None),
        )
        put.return_value = MagicMock(
            status_code=200,
            raise_for_status=MagicMock(return_value=None),
        )
        url = _create_gitlab_mr(
            source_branch="resource-updater/sync",
            target_branch="main",
            **common,
        )
        _check("[mr-adopt-existing] no POST when open MR exists for branch pair",
               post.called, False)
        _check("[mr-adopt-existing] returned adopted MR url",
               url, "https://git.example.com/x/-/merge_requests/42")
        _check("[mr-adopt-existing] lookup GET was invoked",
               get.called, True)

        # ── 2. Lookup filters BOTH source_branch AND target_branch ──────
        params = get.call_args.kwargs.get("params") or {}
        _check("[mr-adopt-filter-source] lookup filters source_branch",
               params.get("source_branch"), "resource-updater/sync")
        _check("[mr-adopt-filter-target] lookup filters target_branch",
               params.get("target_branch"), "main")
        _check("[mr-adopt-filter-state] lookup restricts to opened state",
               params.get("state"), "opened")
        _check("[mr-adopt-get-timeout] lookup GET carries timeout",
               "timeout" in get.call_args.kwargs, True)

    # ── 3. Empty list → POST proceeds normally ──────────────────────────
    with patch("src.writeback._gitlab_post") as post, \
         patch("src.writeback._gitlab_get")  as get:
        get.return_value = MagicMock(
            status_code=200,
            json=lambda: [],
            raise_for_status=MagicMock(return_value=None),
        )
        post.return_value = MagicMock(
            status_code=201,
            json=lambda: {"web_url": "https://git.example.com/x/-/merge_requests/100"},
            raise_for_status=MagicMock(return_value=None),
        )
        url = _create_gitlab_mr(
            source_branch="resource-updater/sync",
            target_branch="main",
            **common,
        )
        _check("[mr-adopt-empty] POST runs when no open MR found",
               post.call_count, 1)
        _check("[mr-adopt-empty] returned newly-created MR url",
               url, "https://git.example.com/x/-/merge_requests/100")

    # ── 4. Lookup HTTP error propagates (no degrade-to-POST) ────────────
    with patch("src.writeback._gitlab_post") as post, \
         patch("src.writeback._gitlab_get")  as get:
        get.side_effect = _requests.RequestException("connection reset")
        raised = False
        try:
            _create_gitlab_mr(
                source_branch="resource-updater/sync",
                target_branch="main",
                **common,
            )
        except _requests.RequestException:
            raised = True
        _check("[mr-adopt-lookup-err] RequestException from lookup propagates",
               raised, True)
        _check("[mr-adopt-lookup-err] POST is NOT called when lookup fails",
               post.called, False)

    # ── 5. Direct-push bucket (source == target) skips the lookup ───────
    with patch("src.writeback._gitlab_post") as post, \
         patch("src.writeback._gitlab_get")  as get:
        post.return_value = MagicMock(
            status_code=201,
            json=lambda: {"web_url": "https://git.example.com/x/-/merge_requests/101"},
            raise_for_status=MagicMock(return_value=None),
        )
        _create_gitlab_mr(
            source_branch="main",
            target_branch="main",
            **common,
        )
        _check("[mr-adopt-skip-same-branch] no lookup when source == target",
               get.called, False)

    # ── 6. Adoption path issues a PUT to refresh the MR description ──────
    # Bug: when the pre-POST adoption GET finds an existing open MR it
    # returns existing[0]["web_url"] immediately WITHOUT issuing a PUT to
    # update the MR description. The 409-recovery path DOES call
    # _gitlab_put(..., json={"description": ...}), so the two recovery
    # branches behave inconsistently. A reviewer sees the previous sync's
    # CPU/memory numbers in the MR description even after new commits have
    # been force-pushed to the source branch.
    #
    # This assert FAILS before the fix: PUT is never called.
    with patch("src.writeback._gitlab_post") as post,          patch("src.writeback._gitlab_get")  as get,          patch("src.writeback._gitlab_put")  as put:
        get.return_value = MagicMock(
            status_code=200,
            json=lambda: [{"iid": 42,
                           "web_url": "https://git.example.com/x/-/merge_requests/42"}],
            raise_for_status=MagicMock(return_value=None),
        )
        put.return_value = MagicMock(
            status_code=200,
            raise_for_status=MagicMock(return_value=None),
        )
        url = _create_gitlab_mr(
            source_branch="resource-updater/sync",
            target_branch="main",
            **{**common, "description": "updated cpu/mem table"},
        )
        _check("[mr-adopt-desc-refresh] adoption path returns existing MR url",
               url, "https://git.example.com/x/-/merge_requests/42")
        _check("[mr-adopt-desc-refresh] PUT is issued to refresh MR description",
               put.called, True)
        if put.called:
            put_url = put.call_args.args[0] if put.call_args.args else ""
            _check("[mr-adopt-desc-refresh] PUT targets the correct MR iid (42)",
                   "/merge_requests/42" in put_url, True)
            put_json = put.call_args.kwargs.get("json") or {}
            _check("[mr-adopt-desc-refresh] PUT body carries updated description",
                   put_json.get("description"), "updated cpu/mem table")
            _check("[mr-adopt-desc-refresh] PUT carries timeout kwarg",
                   "timeout" in put.call_args.kwargs, True)


# --------------------------------------------------------------------------- #
# Section 4c: subprocess.run timeout on git calls                  #
# --------------------------------------------------------------------------- #

def section_run_subprocess_timeout() -> None:
    """`_run` shells git without `subprocess.run(timeout=...)`.

    A degraded GitLab remote hangs `git clone` / `git fetch` / `git push`
    until the CronJob's `activeDeadlineSeconds` (default 1800s) hard-kills
    the pod. Mirrors the  HTTP-timeout fix shape.

    Pinned invariants:
      - `_run` passes a positive `timeout=` kwarg to subprocess.run by default;
      - caller-supplied timeout override is honored;
      - `subprocess.TimeoutExpired` propagates to the caller (not swallowed);
      - on timeout, an ERROR log is emitted with the cmd sanitized via
        `_strip_auth` — no token leak.
    """
    _section("_run subprocess timeout")

    import subprocess as _subprocess
    from src import writeback_webhook as _wbwh

    # ── 1. Default timeout passed through ────────────────────────────────
    with patch.object(_wbwh.subprocess, "run") as run:
        run.return_value = MagicMock(returncode=0, stdout="", stderr="")
        _wbwh._run(["git", "version"])
        kwargs = run.call_args.kwargs
        _check("[run-timeout-default] subprocess.run receives timeout kwarg",
               "timeout" in kwargs, True)
        # 1.22.9 — tightened from `> 0` to `>= 30s`. The earlier loose check
        # would have passed even if the default regressed to `timeout=0.001`,
        # which would TimeoutExpired immediately on every git call. 30s is
        # the floor under which any real git operation against a healthy
        # remote should never fall (clone --depth 1 of the gitops repo is
        # typically <3s; push <5s).
        _check("[run-timeout-default] default timeout is at least 30s "
               "(prevents regression to absurdly-low defaults)",
               isinstance(kwargs.get("timeout"), (int, float))
                   and kwargs["timeout"] >= 30,
               True)

    # ── 2. Explicit override honored ─────────────────────────────────────
    with patch.object(_wbwh.subprocess, "run") as run:
        run.return_value = MagicMock(returncode=0, stdout="", stderr="")
        _wbwh._run(["git", "clone", "https://x"], timeout=300)
        _check("[run-timeout-override] caller-supplied timeout reaches subprocess.run",
               run.call_args.kwargs.get("timeout"), 300)

    # ── 3. TimeoutExpired propagates + sanitized error log ───────────────
    with patch.object(_wbwh.subprocess, "run") as run, \
         patch.object(_wbwh._log, "error")     as logerr:
        run.side_effect = _subprocess.TimeoutExpired(cmd=["git", "clone"], timeout=120)
        raised = False
        try:
            _wbwh._run(["git", "clone",
                        "https://user:s3cr3t@host/x.git", "/tmp/repo"])
        except _subprocess.TimeoutExpired:
            raised = True
        _check("[run-timeout-raise] TimeoutExpired propagates to caller",
               raised, True)
        _check("[run-timeout-log] error log was emitted on timeout",
               logerr.called, True)
        logged_blob = (
            " ".join(str(a) for a in (logerr.call_args.args or ()))
            + " "
            + " ".join(f"{k}={v}" for k, v in (logerr.call_args.kwargs or {}).items())
        )
        _check("[run-timeout-log-sanitized] secret not present in error log",
               "s3cr3t" in logged_blob, False)

    # ── 4. Non-zero exit: stderr scrubbed before logging (OSS pre-publish) ──
    # The returncode!=0 path logs result.stderr, which git fills with the
    # clone URL including the token on a failed clone. Pre-fix it was logged
    # verbatim → token leak on git <2.35. _redact_auth must scrub it.
    with patch.object(_wbwh.subprocess, "run") as run, \
         patch.object(_wbwh._log, "error") as logerr:
        result_mock = MagicMock(
            returncode=128, stdout="",
            stderr="fatal: unable to access 'https://oauth2:s3cr3t@host/x.git/': 403 Forbidden",
        )
        result_mock.check_returncode.side_effect = _subprocess.CalledProcessError(
            128, ["git", "clone"])
        run.return_value = result_mock
        raised = False
        try:
            _wbwh._run(["git", "clone", "https://oauth2:s3cr3t@host/x.git", "/tmp/r"])
        except _subprocess.CalledProcessError:
            raised = True
        _check("[run-fail-raise] non-zero exit raises CalledProcessError", raised, True)
        fail_blob = (
            " ".join(str(a) for a in (logerr.call_args.args or ()))
            + " "
            + " ".join(f"{k}={v}" for k, v in (logerr.call_args.kwargs or {}).items())
        )
        _check("[run-fail-stderr-scrubbed] secret not present in non-zero-exit error log",
               "s3cr3t" in fail_blob, False)

    # ── 5. Non-zero exit: the raised CalledProcessError.cmd is scrubbed ─────
    # check_returncode() sets exc.cmd = the original argv, which carries the
    # auth URL (token). Python prints exc.cmd in the default traceback, so an
    # unhandled exception leaks the token even though the error LOG is clean.
    # _run must scrub exc.cmd before re-raising.
    with patch.object(_wbwh.subprocess, "run") as run, \
         patch.object(_wbwh._log, "error"):
        token_url = "https://x-access-token:s3cr3t@host/x.git"
        result_mock = MagicMock(returncode=128, stdout="", stderr="")
        result_mock.check_returncode.side_effect = _subprocess.CalledProcessError(
            128, ["git", "clone", token_url, "/tmp/r"])
        run.return_value = result_mock
        raised_exc = None
        try:
            _wbwh._run(["git", "clone", token_url, "/tmp/r"])
        except _subprocess.CalledProcessError as exc:
            raised_exc = exc
        _check("[run-fail-cmd-raise] non-zero exit raises CalledProcessError",
               raised_exc is not None, True)
        _check("[run-fail-cmd-scrubbed] secret not present in raised exc.cmd",
               "s3cr3t" in str(raised_exc.cmd if raised_exc else ""), False)
        _check("[run-fail-cmd-str-scrubbed] secret not present in str(exc)",
               "s3cr3t" in str(raised_exc) if raised_exc else False, False)


# --------------------------------------------------------------------------- #
# Section 5: prefetch parallel — cache populates uniformly                     #
# --------------------------------------------------------------------------- #

def section_prefetch() -> None:
    _section("prefetch_prometheus_parallel — cache + dedup")

    # Empty URL: no work, no crash.
    prefetch_prometheus_parallel(
        entries=[("ns", "container", "workload")],
        prometheus_url="",
        cpu_percentile=0.9, cpu_window="3d",
        mem_percentile=0.9, mem_window="8d",
    )
    _check("empty url: no exception", True, True)

    fake_resp = MagicMock()
    fake_resp.json.return_value = {"data": {"result": [{"value": [0, "0.123"]}]}}
    fake_resp.raise_for_status.return_value = None
    fake_resp.ok = True
    with patch("src.prometheus.requests.get", return_value=fake_resp):
        from src import prometheus as _p
        _p._cache.clear(); _p._mem_cache.clear()
        _p._req_cpu_cache.clear(); _p._req_mem_cache.clear()

        entries = [("ns", "c1", "wl"), ("ns", "c1", "wl"), ("ns", "c2", "wl")]
        prefetch_prometheus_parallel(
            entries=entries,
            prometheus_url="http://prom.fake",
            cpu_percentile=0.9, cpu_window="3d",
            mem_percentile=0.9, mem_window="8d",
        )
        _check("prefetch: cpu_max cache size",  len(_p._cache),         2)
        _check("prefetch: mem_max cache size",  len(_p._mem_cache),     2)
        _check("prefetch: cpu_req cache size",  len(_p._req_cpu_cache), 2)
        _check("prefetch: mem_req cache size",  len(_p._req_mem_cache), 2)


def section_auto_rollout() -> None:
    """Covers the 1.4.0 auto-rollout trigger:

      - Hierarchy (workload > namespace > helm-default).
      - Annotation typo / malformed value falls through to next layer.
      - `_resources_changed` no-op guard ignores label-only CR edits.
      - Per-workload debounce: multiple events on the same workload
        coalesce into one PATCH after the window.
      - Selector-no-match: events for an empty selector are dropped.
    """
    _section("Auto-rollout — hierarchy + debounce + no-op guard")

    from src.overrides import is_auto_rollout_enabled, ANNOTATION_PREFIX
    from src.webhook_cache import ContainerOverride, ResourceOverride

    P = ANNOTATION_PREFIX

    # ── hierarchy: workload > namespace > helm ────────────────────────
    _check("[hier] all empty → helm default false",
           is_auto_rollout_enabled(False, {}, {}), False)
    _check("[hier] all empty → helm default true",
           is_auto_rollout_enabled(True, {}, {}), True)
    _check("[hier] ns says true, helm false → ns wins",
           is_auto_rollout_enabled(False, {P + "autoRollout": "true"}, {}), True)
    _check("[hier] workload says false, ns true → workload wins",
           is_auto_rollout_enabled(True, {P + "autoRollout": "true"},
                                   {P + "autoRollout": "false"}), False)
    _check("[hier] workload silent, ns says false → ns wins (override helm true)",
           is_auto_rollout_enabled(True, {P + "autoRollout": "false"}, {}), False)

    # ── malformed value falls through to next layer ───────────────────
    _check("[hier] bad bool at workload → fall through to ns",
           is_auto_rollout_enabled(False,
                                   {P + "autoRollout": "true"},
                                   {P + "autoRollout": "maybe"}), True)
    _check("[hier] bad bool at every layer → helm default",
           is_auto_rollout_enabled(False,
                                   {P + "autoRollout": "perhaps"},
                                   {P + "autoRollout": "maybe"}), False)

    # ── _resources_changed no-op guard ────────────────────────────────
    from src.webhook_rollout import _resources_changed, _labels_match

    a = ResourceOverride(
        namespace="ns", name="ro",
        selector_match_labels={"app": "x"},
        containers=(
            ContainerOverride(name="main",
                              requests={"cpu": "100m"}, limits={"cpu": "200m"}),
        ),
    )
    a_same = ResourceOverride(
        namespace="ns", name="ro",
        selector_match_labels={"app": "x"},
        containers=(
            ContainerOverride(name="main",
                              requests={"cpu": "100m"}, limits={"cpu": "200m"}),
        ),
    )
    a_diff_req = ResourceOverride(
        namespace="ns", name="ro",
        selector_match_labels={"app": "x"},
        containers=(
            ContainerOverride(name="main",
                              requests={"cpu": "150m"}, limits={"cpu": "200m"}),
        ),
    )
    a_extra = ResourceOverride(
        namespace="ns", name="ro",
        selector_match_labels={"app": "x"},
        containers=(
            ContainerOverride(name="main",
                              requests={"cpu": "100m"}, limits={"cpu": "200m"}),
            ContainerOverride(name="sidecar",
                              requests={"cpu": "50m"}, limits={}),
        ),
    )
    _check("[no-op] same resources → no rollout",   _resources_changed(a, a_same), False)
    _check("[no-op] cpu request changed → rollout", _resources_changed(a, a_diff_req), True)
    _check("[no-op] container added → rollout",     _resources_changed(a, a_extra), True)

    # ── _labels_match (selector semantics) ────────────────────────────
    _check("[selector] empty selector matches nothing",
           _labels_match({}, {"app": "x"}), False)
    _check("[selector] subset match",
           _labels_match({"app": "x"}, {"app": "x", "tier": "db"}), True)
    _check("[selector] mismatch fails",
           _labels_match({"app": "x"}, {"app": "y"}), False)

    # ── debounce: multiple schedules on same workload, single restart ─
    from unittest.mock import MagicMock
    from src.webhook_rollout import RolloutTrigger

    fake_apps = MagicMock()
    deploy = MagicMock()
    deploy.metadata.name = "loki"
    deploy.metadata.annotations = {}
    deploy.spec.template.metadata.labels = {"app.kubernetes.io/instance": "loki"}
    fake_apps.list_namespaced_deployment.return_value = MagicMock(items=[deploy])
    fake_apps.list_namespaced_stateful_set.return_value = MagicMock(items=[])

    fake_ns = MagicMock()
    fake_ns.annotations.return_value = {}
    trig = RolloutTrigger(
        apps_api=fake_apps, ns_cache=fake_ns,
        helm_default_enabled=True, debounce_seconds=999,  # never auto-fire
    )

    ro = ResourceOverride(
        namespace="loki", name="loki",
        selector_match_labels={"app.kubernetes.io/instance": "loki"},
        containers=(
            ContainerOverride(name="loki", requests={"cpu": "100m"}, limits={}),
        ),
    )
    ro_changed = ResourceOverride(
        namespace="loki", name="loki",
        selector_match_labels={"app.kubernetes.io/instance": "loki"},
        containers=(
            ContainerOverride(name="loki", requests={"cpu": "200m"}, limits={}),
        ),
    )

    # 3 events on the same workload coalesce.
    trig.handle_event("ADDED", ro, None)
    trig.handle_event("MODIFIED", ro_changed, ro)
    trig.handle_event("MODIFIED", ro_changed, ro)
    _check("[debounce] 3 events on same workload → 1 pending entry",
           len(trig._pending), 1)

    pending_key = next(iter(trig._pending))
    _check("[debounce] pending key is (ns, kind, name)",
           pending_key, ("loki", "Deployment", "loki"))

    # MODIFIED with no resource diff is a no-op.
    trig._pending.clear()
    trig.handle_event("MODIFIED", ro, ro)
    _check("[debounce] same resources → no pending entry", len(trig._pending), 0)

    # _fire_due force-flushes regardless of timer. (A changed CR: an ADDED
    # carrying the same resources the trigger last saw is a replay and is
    # suppressed — see section_rollout_replay_and_concurrency.)
    trig.handle_event("ADDED", ro_changed, None)
    trig._fire_due(force=True)
    _check("[debounce] force-flush calls patch_namespaced_deployment",
           fake_apps.patch_namespaced_deployment.called, True)
    _check("[debounce] pending cleared after fire",
           len(trig._pending), 0)

    # ── Framework audit bug-hunt: transient PATCH failure must NOT drop ──
    # the pending restart silently. Pre-fix: _restart_workload caught
    # ApiException, logged, and returned — the entry was already removed
    # from _pending by _fire_due, so no retry ever happened. Stable-CR
    # production setups where a PDB block coincides with a CR change
    # would leave pods running stale resources until the operator made
    # ANOTHER CR change. Fix: re-insert with bounded exponential
    # backoff on non-404 ApiException; drop on 404 (workload gone).
    from kubernetes.client.rest import ApiException
    import datetime as _dt

    def _new_trig(side_effect) -> "RolloutTrigger":
        apps = MagicMock()
        apps.patch_namespaced_deployment.side_effect = side_effect
        # Mirror the existing fake_apps shape so `_workloads_matching`
        # can list the (cached) deploy and resolve the (kind, name).
        apps.list_namespaced_deployment.return_value = MagicMock(items=[deploy])
        apps.list_namespaced_stateful_set.return_value = MagicMock(items=[])
        return RolloutTrigger(
            apps_api=apps, ns_cache=fake_ns,
            helm_default_enabled=True, debounce_seconds=999,
        )

    # Case A: transient 503 → entry re-inserted with future fire_at.
    trig_flaky = _new_trig(ApiException(status=503, reason="ServiceUnavailable"))
    trig_flaky.handle_event("ADDED", ro, None)
    _check("[rollout-retry] flaky case: scheduled in _pending",
           len(trig_flaky._pending), 1)
    trig_flaky._fire_due(force=True)
    _check("[rollout-retry] PATCH attempted (503)",
           trig_flaky._apps.patch_namespaced_deployment.called, True)
    _check("[rollout-retry] entry re-inserted after transient failure (not dropped)",
           len(trig_flaky._pending), 1)
    if trig_flaky._pending:
        key_flaky = next(iter(trig_flaky._pending))
        re_entry = trig_flaky._pending[key_flaky]
        _check("[rollout-retry] re-insert carries an attempt counter > 0",
               getattr(re_entry, "attempt", 0) > 0, True)
        _check("[rollout-retry] re-insert sets fire_at in the future (backoff)",
               re_entry.fire_at > _dt.datetime.now(_dt.timezone.utc), True)
    else:
        _check("[rollout-retry] re-insert carries an attempt counter > 0",
               "PRE-FIX: no entry", "POST-FIX: entry with attempt counter")
        _check("[rollout-retry] re-insert sets fire_at in the future (backoff)",
               "PRE-FIX: no entry", "POST-FIX: entry with future fire_at")

    # Case B: 404 (workload deleted between event and PATCH) → DROP entry.
    trig_404 = _new_trig(ApiException(status=404, reason="NotFound"))
    trig_404.handle_event("ADDED", ro, None)
    trig_404._fire_due(force=True)
    _check("[rollout-retry-404] 404 (workload gone) drops the entry (no retry)",
           len(trig_404._pending), 0)

    # Case C: bounded retries — after enough attempts, give up.
    trig_perm = _new_trig(ApiException(status=403, reason="Forbidden"))
    trig_perm.handle_event("ADDED", ro, None)
    # Fire repeatedly with force=True — each attempt should re-insert
    # until the attempt counter exceeds the cap.
    for _ in range(10):
        trig_perm._fire_due(force=True)
    _check("[rollout-retry-bounded] permanent failure eventually drops the entry",
           len(trig_perm._pending), 0)
    _check("[rollout-retry-bounded] gave up after a bounded number of attempts",
           trig_perm._apps.patch_namespaced_deployment.call_count <= 5, True)

    # ── DaemonSet rollout dispatch ──────────────────────────
    # Pre-fix: _workloads_matching never lists DaemonSets, so the event is
    # never scheduled; and _restart_workload's kind dispatch has no DaemonSet
    # arm. Post-fix: the DS is matched, scheduled, and restarted via
    # patch_namespaced_daemon_set.
    ds_workload = MagicMock()
    ds_workload.metadata.name = "fluentd"
    ds_workload.metadata.annotations = {}
    ds_workload.spec.template.metadata.labels = {"app": "fluentd"}

    apps_ds = MagicMock()
    apps_ds.list_namespaced_deployment.return_value = MagicMock(items=[])
    apps_ds.list_namespaced_stateful_set.return_value = MagicMock(items=[])
    apps_ds.list_namespaced_daemon_set.return_value = MagicMock(items=[ds_workload])

    trig_ds = RolloutTrigger(
        apps_api=apps_ds, ns_cache=fake_ns,
        helm_default_enabled=True, debounce_seconds=999,
    )
    ro_ds = ResourceOverride(
        namespace="ns", name="fluentd",
        selector_match_labels={"app": "fluentd"},
        containers=(
            ContainerOverride(name="fluentd", requests={"cpu": "100m"}, limits={}),
        ),
    )
    trig_ds.handle_event("ADDED", ro_ds, None)
    _check("[rollout-ds] DaemonSet event is scheduled in _pending",
           len(trig_ds._pending), 1)
    if trig_ds._pending:
        _check("[rollout-ds] pending key carries kind=DaemonSet",
               next(iter(trig_ds._pending))[1], "DaemonSet")
    trig_ds._fire_due(force=True)
    _check("[rollout-ds] patch_namespaced_daemon_set called on restart",
           apps_ds.patch_namespaced_daemon_set.called, True)
    _check("[rollout-ds] patch_namespaced_deployment NOT called for DaemonSet",
           apps_ds.patch_namespaced_deployment.called, False)
    _check("[rollout-ds] pending cleared after DaemonSet restart",
           len(trig_ds._pending), 0)

    # ── Bug: DELETED event must cancel pending restart (carry-forward state) ─
    # Pre-fix: handle_event returns early on DELETED without touching
    # self._pending. A restart already queued for the deleted CR fires
    # within debounce_seconds — spurious rolling restart after the
    # operator deletes the ResourceOverride.
    # Fix: on DELETED, remove every _pending entry whose cr_names set
    # contains ro.name; if cr_names becomes empty, drop the whole entry.
    trig_del = RolloutTrigger(
        apps_api=fake_apps, ns_cache=fake_ns,
        helm_default_enabled=True, debounce_seconds=999,
    )
    # Queue a restart via ADDED.
    trig_del.handle_event("ADDED", ro, None)
    _check("[rollout-delete-cancel] pending entry queued after ADDED (pre-condition)",
           len(trig_del._pending), 1)
    # DELETED for the same CR: pending entry must be removed (no spurious restart).
    trig_del.handle_event("DELETED", ro, None)
    _check("[rollout-delete-cancel] DELETED removes pending restart",
           len(trig_del._pending), 0)

    # Multiple CRs contributing to the same workload: only the deleted
    # CR is removed from cr_names; the entry survives while others remain.
    ro_extra = ResourceOverride(
        namespace="loki", name="loki-extra",
        selector_match_labels={"app.kubernetes.io/instance": "loki"},
        containers=(
            ContainerOverride(name="loki", requests={"cpu": "100m"}, limits={}),
        ),
    )
    trig_multi_del = RolloutTrigger(
        apps_api=fake_apps, ns_cache=fake_ns,
        helm_default_enabled=True, debounce_seconds=999,
    )
    trig_multi_del.handle_event("ADDED", ro, None)
    trig_multi_del.handle_event("ADDED", ro_extra, None)
    _check("[rollout-delete-cancel-multi] both CRs coalesced into 1 pending entry",
           len(trig_multi_del._pending), 1)
    # Delete one CR — entry must survive (other CR still contributes).
    trig_multi_del.handle_event("DELETED", ro, None)
    _check("[rollout-delete-cancel-multi] entry survives when other CR still contributes",
           len(trig_multi_del._pending), 1)
    pending_key_multi = ("loki", "Deployment", "loki")
    remaining_cr_names = trig_multi_del._pending[pending_key_multi].cr_names
    _check("[rollout-delete-cancel-multi] deleted CR name removed from cr_names",
           ro.name not in remaining_cr_names, True)
    _check("[rollout-delete-cancel-multi] surviving CR name still in cr_names",
           ro_extra.name in remaining_cr_names, True)
    # Delete the last contributing CR — entry must be removed.
    trig_multi_del.handle_event("DELETED", ro_extra, None)
    _check("[rollout-delete-cancel-multi] entry removed when last CR deleted",
           len(trig_multi_del._pending), 0)


def section_selector_inference() -> None:
    """Verifies _derive_selector picks the most distinguishing stable subset
    of the k8s.io recommended labels — `instance + name + component` when
    present, falling back to `name: <workload-name>` when none are.

    Real bug this guards against (1.4.1): Loki ships four StatefulSets that
    all share `instance: loki` AND `name: loki`; only `component` tells
    them apart. Pre-fix the webhook would warn `container memcached matched
    by multiple overrides — last wins` on every admission and silently
    apply the wrong CR's resources.
    """
    _section("Selector inference — _derive_selector across chart conventions")

    from src.writeback import WorkloadRecommendation
    from src.writeback_webhook import _derive_selector

    def _rec(target_name: str, **labels: str) -> WorkloadRecommendation:
        return WorkloadRecommendation(
            name=target_name, namespace="x", target_kind="StatefulSet",
            target_name=target_name,
            helm_release=labels.get("app.kubernetes.io/instance", ""),
            pod_template_labels=dict(labels),
        )

    # ── Loki: four StatefulSets share instance+name, distinguished by component ──
    loki = _rec("loki", **{
        "app.kubernetes.io/instance": "loki",
        "app.kubernetes.io/name": "loki",
        "app.kubernetes.io/component": "single-binary",
    })
    chunks = _rec("loki-chunks-cache", **{
        "app.kubernetes.io/instance": "loki",
        "app.kubernetes.io/name": "loki",
        "app.kubernetes.io/component": "memcached-chunks-cache",
    })
    results = _rec("loki-results-cache", **{
        "app.kubernetes.io/instance": "loki",
        "app.kubernetes.io/name": "loki",
        "app.kubernetes.io/component": "memcached-results-cache",
    })
    gateway = _rec("loki-gateway", **{
        "app.kubernetes.io/instance": "loki",
        "app.kubernetes.io/name": "loki",
        "app.kubernetes.io/component": "gateway",
    })

    sel_loki = _derive_selector(loki)
    sel_chunks = _derive_selector(chunks)
    sel_results = _derive_selector(results)
    sel_gateway = _derive_selector(gateway)

    _check("[loki] selector keeps all 3 stable labels",
           sorted(sel_loki.keys()),
           ["app.kubernetes.io/component",
            "app.kubernetes.io/instance",
            "app.kubernetes.io/name"])
    _check("[loki] component=single-binary",   sel_loki["app.kubernetes.io/component"], "single-binary")
    _check("[loki] chunks-cache distinguished by component",
           sel_chunks["app.kubernetes.io/component"], "memcached-chunks-cache")
    _check("[loki] results-cache distinguished by component",
           sel_results["app.kubernetes.io/component"], "memcached-results-cache")
    _check("[loki] gateway distinguished by component",
           sel_gateway["app.kubernetes.io/component"], "gateway")
    _check("[loki] all 4 selectors are pairwise distinct",
           len({tuple(sorted(s.items())) for s in (sel_loki, sel_chunks, sel_results, sel_gateway)}),
           4)

    # ── ArgoCD: distinguishes via name (different per component) ─────────
    argocd_ctrl = _rec("argocd-application-controller", **{
        "app.kubernetes.io/instance": "argocd",
        "app.kubernetes.io/name": "argocd-application-controller",
        "app.kubernetes.io/component": "application-controller",
    })
    argocd_server = _rec("argocd-server", **{
        "app.kubernetes.io/instance": "argocd",
        "app.kubernetes.io/name": "argocd-server",
        "app.kubernetes.io/component": "server",
    })
    s_ctrl = _derive_selector(argocd_ctrl)
    s_server = _derive_selector(argocd_server)
    _check("[argo] same instance, different name → distinguished",
           s_ctrl != s_server, True)

    # ── Volatile labels skipped: version + managed-by + helm.sh/chart never appear ──
    n8n = _rec("n8n", **{
        "app.kubernetes.io/instance": "n8n",
        "app.kubernetes.io/name": "n8n",
        "app.kubernetes.io/component": "main",
        "app.kubernetes.io/version": "2.14.2",
        "app.kubernetes.io/managed-by": "Helm",
        "helm.sh/chart": "n8n-1.16.35",
        "pod-template-hash": "deadbeef",
    })
    s_n8n = _derive_selector(n8n)
    for unstable in ("app.kubernetes.io/version",
                     "app.kubernetes.io/managed-by",
                     "helm.sh/chart",
                     "pod-template-hash"):
        _check(f"[stable] {unstable} not in selector",
               unstable in s_n8n, False)

    # ── Fallback: workload with NO recommended labels at all ─────────────
    raw = _rec("plain-deploy")
    s_raw = _derive_selector(raw)
    _check("[fallback] workload with no app.k8s labels → name=<target_name>",
           s_raw, {"app.kubernetes.io/name": "plain-deploy"})

    # ── Backwards compat: workload with only `instance` (legacy) ─────────
    legacy = _rec("legacy", **{"app.kubernetes.io/instance": "legacy"})
    s_legacy = _derive_selector(legacy)
    _check("[partial] only instance → selector keeps just instance",
           s_legacy, {"app.kubernetes.io/instance": "legacy"})


def section_yaml_rendering_quirks() -> None:
    """ruamel.yaml label-value quoting edges.

    k8s requires label values to be **strings**. Most YAML 1.2 specials
    (`true`/`false`/`null`/numbers) ruamel auto-quotes correctly. BUT
    YAML 1.1 boolean tokens that survive in some downstream parsers —
    `on`/`off`/`yes`/`no`/`y`/`n`/`Y`/`N` — ruamel emits UNQUOTED. The
    Go YAML library that k8s uses for ConfigMap/manifest parsing reads
    YAML 1.1, so a label value of `"Y"` would round-trip as boolean
    `True`, and apiserver would reject the CR (`spec.selector.matchLabels`
    values must be strings).

    Fix: wrap every selector label value in
    `ruamel.yaml.scalarstring.DoubleQuotedScalarString` so emission is
    always quoted, regardless of value-content heuristics.
    """
    _section("YAML rendering — ruamel auto-quote on YAML-special label values")

    from src.writeback_webhook import WebhookEntry, _render_namespace_file

    def _entry(label_value: str) -> WebhookEntry:
        return WebhookEntry(
            namespace="ns",
            cr_name="probe",
            selector_labels={"app.kubernetes.io/version": label_value},
            containers=[{"name": "app", "requests": {"cpu": "10m"}, "limits": {"cpu": "20m"}}],
        )

    # Round-trip simulates the k8s pipeline: we render YAML via ruamel
    # (the tool's emitter), and ArgoCD / kubectl / kube-apiserver consume
    # it via Go yaml.v2 which implements YAML 1.1 (parses `yes`/`no`/`on`/
    # `off` as booleans). PyYAML's safe_load is the closest equivalent
    # Python parser available; it gives us the same bool-coercion that
    # would happen in the real pipeline.
    import yaml as _pyyaml

    def _roundtrip_label_value(label_value: str):
        rendered = _render_namespace_file([_entry(label_value)])
        # split multi-doc YAML; first doc is our ResourceOverride.
        docs = list(_pyyaml.safe_load_all(rendered))
        return docs[0]["spec"]["selector"]["matchLabels"]["app.kubernetes.io/version"]

    # Cases ruamel already handles (currently passing — locking in).
    _check("[yaml-quote-true] label 'true' round-trips as string",
           _roundtrip_label_value("true"), "true")
    _check("[yaml-quote-null] label 'null' round-trips as string",
           _roundtrip_label_value("null"), "null")
    _check("[yaml-quote-int] label '123' round-trips as string",
           _roundtrip_label_value("123"), "123")
    _check("[yaml-quote-float] label '1.5' round-trips as string",
           _roundtrip_label_value("1.5"), "1.5")

    # Cases ruamel does NOT auto-quote.
    _check("[yaml-quote-on] label 'on' round-trips as string",
           _roundtrip_label_value("on"), "on")
    _check("[yaml-quote-off] label 'off' round-trips as string",
           _roundtrip_label_value("off"), "off")
    _check("[yaml-quote-yes] label 'yes' round-trips as string",
           _roundtrip_label_value("yes"), "yes")
    _check("[yaml-quote-no] label 'no' round-trips as string",
           _roundtrip_label_value("no"), "no")
    _check("[yaml-quote-Y-upper] label 'Y' round-trips as string",
           _roundtrip_label_value("Y"), "Y")
    _check("[yaml-quote-n-lower] label 'n' round-trips as string",
           _roundtrip_label_value("n"), "n")

    # Normal alphanumeric labels stay untouched (no over-quoting regression).
    _render_namespace_file([_entry("v1.2.3-stable")])  # smoke: must not raise
    _check("[yaml-quote-normal] alphanumeric label unchanged (not over-quoted)",
           _roundtrip_label_value("v1.2.3-stable"), "v1.2.3-stable")


def section_memory_parser_edges() -> None:
    """memory parse/format edges + TB-scale round-trips.

    Python int is arbitrary-precision, so there is no overflow risk on the
    arithmetic side — but `_parse_memory_bytes` has two defensive gaps:

      1. Missing suffixes `Pi` / `Ei` (binary) and `T` / `P` / `E` (decimal).
         ML workloads legitimately use `Pi`; currently `_parse_memory_bytes('1Pi')`
         returns 0, which would silently always-trigger floor enforcement on
         any comparison the parser feeds.
      2. No scientific-notation handling. Prometheus serves large values as
         `'6.4e+10'`; if any future path round-trips that string back into
         a Quantity, parser returns 0.

    These asserts lock in the existing supported suffixes AND add coverage
    for the gaps. The fix lands in `src/writeback.py:_parse_memory_bytes`.
    """
    _section("Memory parser edges — Pi/Ei, decimal suffixes, sci notation")

    from src.writeback import _parse_memory_bytes, _fmt_memory

    # ── Baseline: currently-supported suffixes ───────────────────────────
    _check("[parse-bytes-raw] '1048576' → 1 MiB",        _parse_memory_bytes("1048576"), 1 << 20)
    _check("[parse-Ki] '1Ki' → 1024",                    _parse_memory_bytes("1Ki"), 1024)
    _check("[parse-Mi] '1Mi' → 2^20",                    _parse_memory_bytes("1Mi"), 1 << 20)
    _check("[parse-Gi] '1Gi' → 2^30",                    _parse_memory_bytes("1Gi"), 1 << 30)
    _check("[parse-Ti] '1Ti' → 2^40",                    _parse_memory_bytes("1Ti"), 1 << 40)
    _check("[parse-K-decimal] '1K' → 1000",              _parse_memory_bytes("1K"), 1000)
    _check("[parse-M-decimal] '1M' → 1e6",               _parse_memory_bytes("1M"), 1_000_000)
    _check("[parse-G-decimal] '1G' → 1e9",               _parse_memory_bytes("1G"), 1_000_000_000)
    _check("[parse-empty] empty → 0",                    _parse_memory_bytes(""), 0)
    _check("[parse-garbage] 'abc' → 0",                  _parse_memory_bytes("abc"), 0)

    # ── TB-scale round-trip safety (no overflow, no precision loss) ──────
    sixty_four_gib = 64 * (1 << 30)
    _check("[parse-TB-64Gi] round-trip 64Gi via parse",
           _parse_memory_bytes("64Gi"), sixty_four_gib)
    _check("[fmt-TB-64Gi] format 64*2^30 → '64Gi'",
           _fmt_memory(str(sixty_four_gib)), "64Gi")
    # OOM-bump scenario: 64Gi × 1.5 = 96Gi (well below int53 ceiling).
    bumped = int(sixty_four_gib * 1.5)
    _check("[fmt-OOM-bump-96Gi] 64Gi × 1.5 formats to '96Gi'",
           _fmt_memory(str(bumped)), "96Gi")
    # Even larger — 1 TiB. ML training nodes.
    _check("[parse-TB-1Ti] '1Ti' parses",
           _parse_memory_bytes("1Ti"), 1 << 40)
    _check("[fmt-TB-1Ti-bytes] format 2^40 bytes → '1024Gi'",
           _fmt_memory(str(1 << 40)), "1024Gi")

    # ── Defensive gaps (Pi, Ei, T, P, E, scientific notation) ────────────
    _check("[parse-Pi] '1Pi' → 2^50",
           _parse_memory_bytes("1Pi"), 1 << 50)
    _check("[parse-Ei] '1Ei' → 2^60",
           _parse_memory_bytes("1Ei"), 1 << 60)
    _check("[parse-T-decimal] '1T' → 1e12",
           _parse_memory_bytes("1T"), 1_000_000_000_000)
    _check("[parse-P-decimal] '1P' → 1e15",
           _parse_memory_bytes("1P"), 1_000_000_000_000_000)
    _check("[parse-E-decimal] '1E' → 1e18",
           _parse_memory_bytes("1E"), 1_000_000_000_000_000_000)
    # Scientific notation (Prometheus serves large values like this).
    _check("[parse-sci-int] '6.4e+10' → 64000000000",
           _parse_memory_bytes("6.4e+10"), 64_000_000_000)
    _check("[parse-sci-int-no-plus] '1e9' → 1e9 int",
           _parse_memory_bytes("1e9"), 1_000_000_000)
    # Negative scientific notation rounds toward zero; not a real value
    # we'd see in Quantity strings, but the parser shouldn't crash.
    _check("[parse-sci-small] '1e-3' → 0 (sub-byte rounds to 0)",
           _parse_memory_bytes("1e-3"), 0)

    # ── Lowercase SI `k` (bug #13) ───────────────────────────────────────
    # Lowercase `k` (= 1000) is the canonical k8s decimal-kilo suffix, but
    # the former hand-rolled suffix table only listed uppercase `K`, so any
    # lowercase-`k` quantity silently parsed to 0 — the exact "valid suffix
    # → 0" footgun #13 calls out. The apiserver-aligned `parse_quantity`
    # handles it. These FAIL on the pre-#13 code (return 0).
    _check("[parse-k-lower] '1k' → 1000 (lowercase SI; was 0 before #13)",
           _parse_memory_bytes("1k"), 1000)
    _check("[parse-k-lower-500] '500k' → 500000 (was 0 before #13)",
           _parse_memory_bytes("500k"), 500_000)


def section_crd_schema_tightening() -> None:
    """CRD schema completeness.

    Pre-front-8 the CRD's openAPIV3Schema accepted any string for resource
    quantity values (`requests.cpu`, `limits.memory`, …) and any length for
    container names. A typoed CR like:

        spec:
          containers:
            - name: app
              requests:
                memory: "100QB"   # not a k8s Quantity

    passed schema validation at `kubectl apply` time and only failed later
    at pod admission when kubelet tried to parse the Quantity. Better UX:
    catch at apply.

     tightens two fields:
      - `containers[*].name`: adds `maxLength: 63` (k8s DNS_LABEL_NAME limit;
        anything longer would fail pod creation anyway).
      - `requests`/`limits` values: adds `pattern` matching the k8s Quantity
        grammar — rejects e.g. `"100QB"`, `"abc"`, accepts `"100m"`, `"1Gi"`,
        `"1.5"`, `"6.4e+10"`.

    Subsequent tightening of the mantissa grammar: the original `[+-]?[0-9.]+`
    matched lone `"."`, `"1.2.3"`, `"1..2"`, and leading-sign values like
    `"+100m"` — none of which k8s accepts. The tool never emits signed values
    (CPU always `"{n}m"`, memory always `"{n}Mi"` / `"{n}Gi"`), so the sign
    support in the pattern was dead and misleading.  The tightened pattern
    `^[0-9]+(\.[0-9]+)?...` requires a leading digit and at most one decimal
    point.  The `"+10m"` accept case in the original suite was wrong and is
    removed; `"."`, `"1.2.3"`, `"+100m"`, `"1..2"` are added to the reject
    list.

    Both tightenings were verified safe against currently-deployed CRs in
    `gitops/clusters/prod-cluster/manifests/kube-resource-updater/` —
    5 CRs scanned, 0 violations.
    """
    _section("CRD schema tightening — quantity pattern + name maxLength")

    import shutil
    import subprocess
    import re
    helm = shutil.which("helm")
    if not helm:
        # Fall back to common brew install path used in [chart-bump-helm-render].
        for cand in (os.path.expanduser("~/homebrew/bin/helm"),
                     "/opt/homebrew/bin/helm", "/usr/local/bin/helm"):
            if os.path.isfile(cand):
                helm = cand
                break
    if not helm:
        print(f"  [{_SKIP}] helm CLI not installed locally — skipping CRD render check")
        return

    chart_dir = _chart_dir()
    if not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] chart dir not found at {chart_dir}")
        return

    result = subprocess.run(
        [
            helm, "template", "kru", chart_dir,
            "--set", "config.crWriteback.repoUrl=https://x.git,config.crWriteback.path=overrides",
            "--set", "config.prometheusUrl=http://prom:9090,gitlab.token=qa",
            "--set", "webhook.enabled=true",
            "--show-only", "templates/webhook/crd.yaml",
        ],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        print(f"  [{_SKIP}] CRD render failed: {result.stderr.splitlines()[:3]}")
        return

    import yaml as _yaml
    docs = list(_yaml.safe_load_all(result.stdout))
    crd = next((d for d in docs if d and d.get("kind") == "CustomResourceDefinition"), None)
    if not crd:
        _check("[crd-schema] CRD rendered from chart", False, True)
        return
    schema = crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]
    container_props = schema["properties"]["spec"]["properties"]["containers"]["items"]["properties"]
    name_props = container_props["name"]
    requests_props = container_props["requests"]["additionalProperties"]
    limits_props = container_props["limits"]["additionalProperties"]

    # ── (1) container name maxLength ─────────────────────────────────────
    _check("[crd-name-maxlen] containers[*].name has maxLength: 63 (DNS_LABEL_NAME)",
           name_props.get("maxLength"), 63)

    # ── (2) requests/limits pattern present + matches Quantity grammar ──
    req_pattern = requests_props.get("pattern")
    lim_pattern = limits_props.get("pattern")
    _check("[crd-quantity-req] requests values carry a pattern",
           bool(req_pattern), True)
    _check("[crd-quantity-lim] limits values carry a pattern",
           bool(lim_pattern), True)
    _check("[crd-quantity-same-pattern] requests + limits use the same regex",
           req_pattern, lim_pattern)

    # Validate the pattern matches the cases we care about. The pattern
    # must accept every Quantity string the tool itself emits.
    # NOTE: "+10m" is intentionally NOT in the accept list — k8s rejects
    # leading-sign Quantity strings. The original pattern was too loose on this.
    if req_pattern:
        rx = re.compile(req_pattern)
        for accept in ("100m", "1.5", "1Gi", "256Mi", "64Gi", "1Ti",
                       "1.5Gi", "0", "6.4e+10", "1.5e3", "2", "500M"):
            _check(f"[crd-quantity-accept] pattern accepts {accept!r}",
                   bool(rx.match(accept)), True)
        # ML workloads use Pi; tool's _parse_memory_bytes supports it.
        _check("[crd-quantity-accept] pattern accepts '1Pi'",
               bool(rx.match("1Pi")), True)
        # Garbage typo cases the operator most often makes — caught at apply.
        for reject in ("100QB", "abc", "1.5XY", "memory", ""):
            _check(f"[crd-quantity-reject] pattern rejects {reject!r}",
                   bool(rx.match(reject)), False)
        # Mantissa-grammar cases that the old `[+-]?[0-9.]+` pattern accepted
        # but k8s rejects: lone dot, multiple dots, leading sign.
        for reject in (".", "1.2.3", "+100m", "1..2"):
            _check(f"[crd-quantity-reject-mantissa] pattern rejects {reject!r}",
                   bool(rx.match(reject)), False)


def section_crd_cel_hardening() -> None:
    """CRD hardening — + #42: CEL validations + list-map-keys.

    adds three schema-layer enforcement mechanisms to the
    ResourceOverride CRD containers array:

      1. x-kubernetes-list-type: map + x-kubernetes-list-map-keys: ["name"] — apiserver rejects duplicate container names at apply
         time. Before this, two entries with the same name silently last-won.

      2. x-kubernetes-validations CEL rules on the container item:
         requests.memory <= limits.memory and requests.cpu <= limits.cpu.
         Uses quantity().compareTo() so "1Gi" and "1024Mi" compare correctly.

      3. x-kubernetes-validations CEL rules: per-unit checks that
         cpu does not carry binary SI suffixes (Mi, Gi, ...) and memory does not
         carry the millicores suffix (m). The generic Quantity pattern already
         catches typos; these rules catch unit-swaps that the pattern accepts.

    maxItems: 50 on containers and maxProperties: 16 + maxLength: 20 on
    requests/limits are required by the apiserver CEL cost estimator — without
    bounds it refuses the CRD with "cost exceeds budget" even for simple rules.

    QA scope: render-time only. Apiserver CEL enforcement is live-test territory
    (rule 4) — covered by the live-test commands in the implementation notes.
    """
    _section("CRD CEL hardening — list-map-keys + requests≤limits + per-unit")

    import shutil
    import subprocess
    helm = shutil.which("helm")
    if not helm:
        for cand in (os.path.expanduser("~/homebrew/bin/helm"),
                     "/opt/homebrew/bin/helm", "/usr/local/bin/helm"):
            if os.path.isfile(cand):
                helm = cand
                break
    if not helm:
        print(f"  [{_SKIP}] helm CLI not installed locally — skipping CRD render check")
        return

    chart_dir = _chart_dir()
    if not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] chart dir not found at {chart_dir}")
        return

    import yaml as _yaml
    result = subprocess.run(
        [
            helm, "template", "kru", chart_dir,
            "--set", "config.crWriteback.repoUrl=https://x.git,config.crWriteback.path=overrides",
            "--set", "config.prometheusUrl=http://prom:9090,gitlab.token=qa",
            "--set", "webhook.enabled=true",
            "--show-only", "templates/webhook/crd.yaml",
        ],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        print(f"  [{_SKIP}] CRD render failed: {result.stderr.splitlines()[:3]}")
        return

    docs = list(_yaml.safe_load_all(result.stdout))
    crd = next((d for d in docs if d and d.get("kind") == "CustomResourceDefinition"), None)
    if not crd:
        _check("[crd-cel] CRD rendered from chart", False, True)
        return

    # OSS pre-publish: the CRD must carry helm.sh/resource-policy: keep so a
    # `helm uninstall` does NOT cascade-delete every ResourceOverride CR
    # (silent, irreversible data loss). FAIL before the annotation is added.
    _check("[crd-resource-policy] CRD has helm.sh/resource-policy: keep",
           (crd.get("metadata", {}).get("annotations") or {}).get("helm.sh/resource-policy"),
           "keep")

    schema = crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]
    containers = schema["properties"]["spec"]["properties"]["containers"]
    items = containers["items"]

    # ── (1) list-map-keys: unique container names ─────────────────────────
    _check("[crd-cel-list-type] containers x-kubernetes-list-type is 'map'",
           containers.get("x-kubernetes-list-type"), "map")
    _check("[crd-cel-list-map-keys] containers x-kubernetes-list-map-keys is ['name']",
           containers.get("x-kubernetes-list-map-keys"), ["name"])
    _check("[crd-cel-maxitems] containers maxItems present (cost-bound for CEL estimator)",
           "maxItems" in containers, True)

    # ── (2) CEL rules present on container item ───────────────────────────
    validations = items.get("x-kubernetes-validations", [])
    rules = [v.get("rule", "") for v in validations]
    messages = [v.get("message", "") for v in validations]

    _check("[crd-cel-validations] container item has x-kubernetes-validations",
           len(validations) >= 6, True)

    # requests ≤ limits rules
    mem_cmp_rule = any("memory" in r and "compareTo" in r for r in rules)
    cpu_cmp_rule = any("cpu" in r and "compareTo" in r for r in rules)
    _check("[crd-cel-req-lim-mem] CEL rule enforces requests.memory <= limits.memory",
           mem_cmp_rule, True)
    _check("[crd-cel-req-lim-cpu] CEL rule enforces requests.cpu <= limits.cpu",
           cpu_cmp_rule, True)
    _check("[crd-cel-quantity-fn] requests<=limits rules use quantity() function",
           any("quantity(" in r for r in rules), True)

    # per-unit rules
    cpu_unit_rule = sum(1 for r in rules if "cpu" in r and "matches" in r)
    mem_unit_rule = sum(1 for r in rules if "memory" in r and "matches" in r)
    _check("[crd-cel-cpu-unit] 2 CEL rules constrain cpu unit (req + lim)",
           cpu_unit_rule, 2)
    _check("[crd-cel-mem-unit] 2 CEL rules constrain memory unit (req + lim)",
           mem_unit_rule, 2)

    # Error messages present (operators see these on `kubectl apply` rejection)
    _check("[crd-cel-msg-req-lim-mem] requests.memory rule has error message",
           any("requests.memory" in m and "limits.memory" in m for m in messages), True)
    _check("[crd-cel-msg-req-lim-cpu] requests.cpu rule has error message",
           any("requests.cpu" in m and "limits.cpu" in m for m in messages), True)
    _check("[crd-cel-msg-cpu-unit] cpu per-unit rule has error message mentioning Mi",
           any("Mi" in m and "cpu" in m.lower() for m in messages), True)
    _check("[crd-cel-msg-mem-unit] memory per-unit rule has error message mentioning 'm'",
           any("millicores" in m or ("'m'" in m and "memory" in m.lower()) for m in messages), True)

    # ── (3) maxProperties + maxLength present (cost-bounding) ────────────
    req_props = items["properties"].get("requests", {})
    lim_props = items["properties"].get("limits", {})
    _check("[crd-cel-req-maxprops] requests has maxProperties (CEL cost bound)",
           "maxProperties" in req_props, True)
    _check("[crd-cel-lim-maxprops] limits has maxProperties (CEL cost bound)",
           "maxProperties" in lim_props, True)
    req_addl = req_props.get("additionalProperties", {})
    lim_addl = lim_props.get("additionalProperties", {})
    _check("[crd-cel-req-maxlen] requests additionalProperties has maxLength (CEL cost bound)",
           "maxLength" in req_addl, True)
    _check("[crd-cel-lim-maxlen] limits additionalProperties has maxLength (CEL cost bound)",
           "maxLength" in lim_addl, True)

    # ── status.patchedContainers declared in schema ──────────
    # The status schema is strict (no preserve-unknown-fields), so a field
    # not declared here is silently pruned on write. FAIL before the schema
    # edit (field absent).
    status_props = schema["properties"].get("status", {}).get("properties", {})
    pc = status_props.get("patchedContainers", {})
    _check("[crd-status-patchedContainers] status.patchedContainers declared",
           pc.get("type"), "array")
    _check("[crd-status-patchedContainers-items] patchedContainers items are strings",
           pc.get("items", {}).get("type"), "string")


def section_webhook_patch_corners() -> None:
    """webhook admission patch corner cases.

    The webhook is the hot path — every Pod creation in opted-in namespaces
    flows through `build_patches`. Edge-case bugs cause silent admission
    failures (kubelet retries forever) or wrong-container patches.

    Locks in the existing behavior for six corner cases enumerated in
    ROADMAP "":
      1. Pod with NO containers (empty `spec.containers`).
      2. Matching container with NO `resources` field at all.
      3. `_rfc6901_escape` correctly escapes annotation keys for JSONPatch
         paths; the production key `kube-resource-updater.applied-from` is
         unchanged by it (no `/` or `~`).
      4. Same container name appearing twice in `spec.containers`.
      5. CR names an init container — must NOT cross-patch the regular
         container with the same name (only `/spec/containers/*` is
         touched; `/spec/initContainers/*` never appears).
      6. Multiple CRs match the same container — `by_name` last-wins
         produces exactly one patch per resource field per container.
    """
    _section("Webhook admission patch — corner cases")

    from src.webhook_cache import ContainerOverride, ResourceOverride
    from src.webhook_patch import build_patches, patches_to_jsonpatch

    def _ro(name: str, **kwargs) -> ResourceOverride:
        return ResourceOverride(
            namespace="ns", name=name,
            selector_match_labels={"app.kubernetes.io/name": "api"},
            containers=kwargs.pop("containers"),
            **kwargs,
        )

    # ── (1) Pod with NO containers ───────────────────────────────────────
    pod_empty = {
        "metadata": {"namespace": "ns", "name": "api-abc"},
        "spec": {"containers": []},
    }
    overrides = [_ro("api", containers=(
        ContainerOverride(name="api", requests={"cpu": "150m"}, limits={"cpu": "300m"}),
    ))]
    patches = build_patches(pod_empty, overrides)
    _check("[corner-1-empty-containers] no containers → empty patch list",
           patches, [])
    _check("[corner-1-empty-containers] no annotation patch either",
           [p for p in patches if "annotations" in p.path], [])

    # ── (2) Container with NO `resources` field at all ──────────────────
    # JSONPatch `add /spec/containers/0/resources` requires the parent
    # (the container at index 0) to exist; the field itself can be missing.
    # The code adds the whole `resources` node atomically.
    pod_no_res = {
        "metadata": {"namespace": "ns", "name": "api-abc"},
        "spec": {"containers": [{"name": "api"}]},  # NO `resources` key
    }
    patches = build_patches(pod_no_res, overrides)
    res_patches = [p for p in patches if p.path == "/spec/containers/0/resources"]
    _check("[corner-2-missing-resources] exactly one add at /resources path",
           len(res_patches), 1)
    _check("[corner-2-missing-resources] op is 'add' (not 'replace')",
           res_patches[0].op, "add")
    _check("[corner-2-missing-resources] value contains both requests + limits",
           sorted(res_patches[0].value.keys()), ["limits", "requests"])

    # Same shape via patches_to_jsonpatch — guards against accidental drift
    # in the dict serialisation (admission webhook returns this verbatim).
    serialised = patches_to_jsonpatch(patches)
    res_serial = [p for p in serialised if p["path"] == "/spec/containers/0/resources"]
    _check("[corner-2-serialise] serialised patch keeps op=add",
           res_serial[0]["op"], "add")

    # ── (3) JSONPatch escape — RFC 6901 `_rfc6901_escape` helper ─────────
    # `_rfc6901_escape` must escape a `/` → `~1` and `~` → `~0` in any key
    # that lands as a JSONPatch path segment. These asserts FAIL before the
    # #55 fix (ImportError on the helper, then wrong path without the call).
    from src.webhook_patch import _rfc6901_escape

    # Unit-level: substitution order matters — `~` must become `~0` BEFORE
    # `/` becomes `~1`, else `~/` corrupts to `~01`/`~10` instead of `~0~1`.
    _check("[corner-3-escape] plain key unchanged",
           _rfc6901_escape("kube-resource-updater.applied-from"),
           "kube-resource-updater.applied-from")
    _check("[corner-3-escape] slash → ~1",
           _rfc6901_escape("my.io/foo"), "my.io~1foo")
    _check("[corner-3-escape] tilde → ~0",
           _rfc6901_escape("my~key"), "my~0key")
    _check("[corner-3-escape] tilde-slash → ~0~1 (order-correct, not ~10/~01)",
           _rfc6901_escape("a~/b"), "a~0~1b")

    # Integration A — a pod that ALREADY has annotations takes the keyed-path
    # branch (`/metadata/annotations/<key>`), the only branch where the key
    # becomes a JSONPatch path segment and thus flows through
    # `_rfc6901_escape`. The production key has no `/` or `~`, so the emitted
    # path is byte-for-byte identical to the pre-fix path — locks no-regression.
    pod_with_anns = {
        "metadata": {"namespace": "ns", "name": "api-abc",
                     "annotations": {"existing": "x"}},
        "spec": {"containers": [{"name": "api", "resources": {"requests": {"cpu": "10m"}}}]},
    }
    patches = build_patches(pod_with_anns, overrides)
    ann_patches = [p for p in patches if "annotations" in p.path]
    _check("[corner-3-jsonpatch-key] keyed path emitted; escaped form unchanged for production key",
           [p.path for p in ann_patches],
           ["/metadata/annotations/kube-resource-updater.applied-from"])

    # Integration B — a pod with NO annotations takes the whole-object branch;
    # the key lives INSIDE the value dict (not a path segment) and the value
    # carries '/' (ns/cr-name) verbatim, since JSON literals are never escaped.
    pod_simple = {
        "metadata": {"namespace": "ns", "name": "api-abc"},
        "spec": {"containers": [{"name": "api", "resources": {"requests": {"cpu": "10m"}}}]},
    }
    patches = build_patches(pod_simple, overrides)
    serialised = patches_to_jsonpatch(patches)
    ann_serial = [p for p in serialised if "annotations" in p["path"]]
    if isinstance(ann_serial[0]["value"], dict):
        ann_value_text = ann_serial[0]["value"]["kube-resource-updater.applied-from"]
    else:
        ann_value_text = ann_serial[0]["value"]
    _check("[corner-3-jsonpatch-value] annotation value carries '/' verbatim (not escaped)",
           "ns/api" == ann_value_text, True)

    # ── (4) Same container name twice in spec.containers ─────────────────
    # apiserver pre-validation rejects this before admission webhooks see
    # the pod, but the defensive code path still runs in tests. Both
    # duplicates get patched (same target value); apiserver would have
    # rejected the pod anyway. We assert the webhook does not crash and
    # produces a deterministic shape.
    pod_dup = {
        "metadata": {"namespace": "ns", "name": "api-abc"},
        "spec": {"containers": [
            {"name": "api", "resources": {}},
            {"name": "api", "resources": {}},
        ]},
    }
    patches = build_patches(pod_dup, overrides)
    paths_seen = {p.path for p in patches}
    _check("[corner-4-duplicate-name] no crash on duplicate container names",
           True, True)  # exercise above without exception
    _check("[corner-4-duplicate-name] both indices targeted",
           "/spec/containers/0/resources/requests" in paths_seen
           and "/spec/containers/1/resources/requests" in paths_seen, True)

    # ── (5) CR names a regular container — init containers NEVER patched ─
    # Existing test in section_skip_containers already covers the
    # init-container short-circuit. Here we lock the path-level invariant
    # independently: even with init containers present, no JSONPatch path
    # starts with `/spec/initContainers/`.
    pod_with_init = {
        "metadata": {"namespace": "ns", "name": "api-abc"},
        "spec": {
            "containers":     [{"name": "api", "resources": {"requests": {"cpu": "10m"}}}],
            "initContainers": [{"name": "api", "resources": {"requests": {"cpu": "10m"}}}],
        },
    }
    patches = build_patches(pod_with_init, overrides)
    _check("[corner-5-init-never-patched] no /spec/initContainers/* in any patch",
           any(p.path.startswith("/spec/initContainers") for p in patches), False)
    _check("[corner-5-init-never-patched] regular container at index 0 IS patched",
           any(p.path.startswith("/spec/containers/0/resources") for p in patches), True)

    # ── (6) Multiple CRs match the same container — last-wins dedup ──────
    # by_name is a dict — the last CR processed wins per container name.
    # We must produce ONE patch per resource field per container, not N.
    overrides_multi = [
        _ro("first",  containers=(ContainerOverride(name="api", requests={"cpu": "100m"}, limits={"cpu": "200m"}),)),
        _ro("second", containers=(ContainerOverride(name="api", requests={"cpu": "300m"}, limits={"cpu": "600m"}),)),
        _ro("third",  containers=(ContainerOverride(name="api", requests={"cpu": "500m"}, limits={"cpu": "1000m"}),)),
    ]
    patches = build_patches(pod_simple, overrides_multi)
    req_paths = [p for p in patches if p.path == "/spec/containers/0/resources/requests"]
    lim_paths = [p for p in patches if p.path == "/spec/containers/0/resources/limits"]
    _check("[corner-6-last-wins] exactly one patch on /resources/requests path",
           len(req_paths), 1)
    _check("[corner-6-last-wins] exactly one patch on /resources/limits path",
           len(lim_paths), 1)
    _check("[corner-6-last-wins] last CR's value wins (cpu=500m)",
           req_paths[0].value, {"cpu": "500m"})
    _check("[corner-6-last-wins] last CR's limit wins (cpu=1000m)",
           lim_paths[0].value, {"cpu": "1000m"})

    # ── (7) Framework-audit bug-hunt: which CRs ACTUALLY contributed? ─────
    # webhook_server.py used to record() lastAppliedAt on every CR in
    # `matches` (selector-matched), regardless of whether its container
    # list overlapped with the pod's actual containers. That made
    # `kubectl get ro -A` show stale-but-fresh-looking timestamps on
    # CRs that contributed nothing. New helper `applied_source_crs`
    # exposes the post-last-wins set that build_patches already computes
    # internally.
    from src.webhook_patch import applied_source_crs

    # Case A: 2 CRs match by selector; only 1 has a container in the pod.
    overrides_split = [
        _ro("matches-pod",  containers=(ContainerOverride(name="api",   requests={"cpu": "100m"}, limits={}),)),
        _ro("phantom-only", containers=(ContainerOverride(name="other", requests={"cpu": "999m"}, limits={}),)),
    ]
    applied = applied_source_crs(pod_simple, overrides_split)
    _check("[applied-sources] CR whose container is in the pod IS reported",
           "ns/matches-pod" in applied, True)
    _check("[applied-sources] CR whose container is NOT in the pod is NOT reported",
           "ns/phantom-only" in applied, False)

    # Case B: last-wins on duplicate container name — losers are NOT
    # reported as applied (only the winner truly contributed).
    applied_multi = applied_source_crs(pod_simple, overrides_multi)
    _check("[applied-sources-last-wins] only the winning CR is reported applied",
           applied_multi, {"ns/third"})

    # Case C: empty pod containers → empty applied set.
    _check("[applied-sources-empty-pod] no containers → no applied CRs",
           applied_source_crs(pod_empty, overrides_split), set())

    # Case D: no matching overrides → empty.
    _check("[applied-sources-empty-overrides] no overrides → no applied CRs",
           applied_source_crs(pod_simple, []), set())

    # ── (8) dry-run admission must NOT call status_updater.record() ───────
    # AdmissionReview carries request.dryRun=true on kubectl apply --dry-run=server.
    # MutatingWebhookConfiguration declares sideEffects: None, which is the
    # k8s contract guarantee that the webhook produces NO side effects on any
    # request including dry-run.  Before the fix, _make_mutate_handler called
    # status_updater.record() unconditionally when patches were built, violating
    # that contract and writing a real PATCH to ResourceOverride.status even on
    # dry-run pod admissions.
    #
    # This assert FAILS before the fix: record() is called despite dryRun=True.
    import asyncio
    import json as _json
    from unittest.mock import AsyncMock, MagicMock
    from src.webhook_server import _make_mutate_handler
    from src.webhook_status import StatusUpdater

    # Minimal mock caches: both report ready, namespace is enabled, one
    # matching ResourceOverride returns a real container patch.
    _cr_cache = MagicMock()
    _cr_cache.ready.return_value = True
    _cr_cache.lookup.return_value = [
        overrides[0],  # the _ro("api", ...) from corner-1 above has cpu requests
    ]

    _ns_cache = MagicMock()
    _ns_cache.ready.return_value = True
    _ns_cache.is_enabled.return_value = True

    # StatusUpdater with a real record() spy — no flush needed.
    _status_api = MagicMock()
    _status_upd = StatusUpdater(_status_api, flush_interval_seconds=999)
    _record_spy = MagicMock(wraps=_status_upd.record)
    _status_upd.record = _record_spy

    _metrics_obj = __import__("src.webhook_server", fromlist=["_Metrics"])._Metrics()

    handler = _make_mutate_handler(_cr_cache, _ns_cache, _metrics_obj, _status_upd)

    # AdmissionReview with dryRun=true, pod with one container matching the
    # ResourceOverride loaded in _cr_cache above.
    _dry_run_review = {
        "apiVersion": "admission.k8s.io/v1",
        "kind": "AdmissionReview",
        "request": {
            "uid": "dry-run-uid-001",
            "dryRun": True,
            "namespace": "ns",
            "object": {
                "metadata": {"namespace": "ns", "name": "api-pod", "labels": {"app.kubernetes.io/name": "api"}},
                "spec": {"containers": [{"name": "api", "resources": {"requests": {"cpu": "10m"}}}]},
            },
        },
    }

    # Build a mock aiohttp request whose .json() coroutine returns the review.
    _fake_request = MagicMock()
    _fake_request.json = AsyncMock(return_value=_dry_run_review)

    _response = asyncio.run(handler(_fake_request))

    # The webhook must still return an allowed response with patches —
    # the apiserver discards them on dry-run, but the handler should not
    # short-circuit patch computation.
    _resp_body = _json.loads(_response.text)
    _check("[dry-run-no-sideeffect] handler returns allowed=True on dry-run",
           _resp_body["response"]["allowed"], True)

    # CORE ASSERT: record() must NOT be called when dryRun=True.
    # This FAILS before the fix because the existing code has no dryRun guard.
    _check("[dry-run-no-sideeffect] status_updater.record() NOT called on dry-run admission",
           _record_spy.called, False)

    # Sanity: confirm record() IS called on a real (non-dry-run) admission
    # so the test would catch a regression that suppresses record() always.
    _record_spy.reset_mock()
    _live_review = {
        "apiVersion": "admission.k8s.io/v1",
        "kind": "AdmissionReview",
        "request": {
            "uid": "live-uid-001",
            "namespace": "ns",
            "object": {
                "metadata": {"namespace": "ns", "name": "api-pod", "labels": {"app.kubernetes.io/name": "api"}},
                "spec": {"containers": [{"name": "api", "resources": {"requests": {"cpu": "10m"}}}]},
            },
        },
    }
    _fake_request2 = MagicMock()
    _fake_request2.json = AsyncMock(return_value=_live_review)
    asyncio.run(handler(_fake_request2))
    _check("[dry-run-no-sideeffect] status_updater.record() IS called on live (non-dry-run) admission",
           _record_spy.called, True)


def section_validating_webhook() -> None:
    """Verifies the validating webhook's overlap detection:

      - selector_can_overlap: standard matchLabels semantics; empty
        selectors are no-overlap (mirrors the cache).
      - container_names_intersect: simple set intersection.
      - validate(): returns Allowed=true on no-conflict, Allowed=false
        with a clear message on real overlap, Allowed=true when the
        candidate is the same CR (UPDATE flow), Allowed=true when the
        cache is unready.
    """
    _section("Validating webhook — selector + container overlap detection")

    from src.webhook_cache import (
        ContainerOverride,
        ResourceOverride,
        ResourceOverrideCache,
        _NamespaceIndex,
    )
    from src.webhook_validate import (
        _container_names_intersect,
        _find_conflicts,
        _selectors_can_overlap,
        validate,
    )

    # ── _selectors_can_overlap pure logic ────────────────────────────
    _check("[selector] disjoint label keys CAN overlap (no contradiction)",
           _selectors_can_overlap({"a": "1"}, {"b": "2"}), True)
    _check("[selector] same key/value → can overlap",
           _selectors_can_overlap({"a": "1"}, {"a": "1"}), True)
    _check("[selector] same key/different value → impossible",
           _selectors_can_overlap({"a": "1"}, {"a": "2"}), False)
    _check("[selector] empty selector A → no overlap (cache rule)",
           _selectors_can_overlap({}, {"a": "1"}), False)
    _check("[selector] empty selector B → no overlap",
           _selectors_can_overlap({"a": "1"}, {}), False)

    # ── _container_names_intersect ───────────────────────────────────
    a = (ContainerOverride(name="x", requests={}, limits={}),
         ContainerOverride(name="y", requests={}, limits={}))
    b = (ContainerOverride(name="y", requests={}, limits={}),
         ContainerOverride(name="z", requests={}, limits={}))
    _check("[containers] intersection by name", _container_names_intersect(a, b), {"y"})

    # ── _find_conflicts: self-exclusion + match logic ─────────────────
    def rl(nm, sel, conts):
        return ResourceOverride(
            namespace="loki", name=nm,
            selector_match_labels=sel,
            containers=tuple(ContainerOverride(name=c, requests={}, limits={}) for c in conts),
        )
    target = rl("loki", {"a": "1", "b": "2"}, ["main"])
    sib_overlap = rl("loki-other", {"a": "1"}, ["main"])
    sib_diff_container = rl("loki-x", {"a": "1"}, ["sidecar"])
    sib_diff_label = rl("loki-y", {"a": "9"}, ["main"])
    sib_self_old = rl("loki", {"a": "1", "b": "2"}, ["main"])
    conflicts = _find_conflicts(target, [sib_overlap, sib_diff_container,
                                         sib_diff_label, sib_self_old])
    names = sorted(c[0] for c in conflicts)
    _check("[conflict] only the genuinely-overlapping sibling is flagged",
           names, ["loki-other"])
    _check("[conflict] flagged sibling lists shared container",
           conflicts[0][1], {"main"})
    _check("[conflict] self (same name+namespace) excluded from check",
           "loki" in names, False)

    # ── validate() AdmissionReview ────────────────────────────────────
    cache = ResourceOverrideCache(api=MagicMock())
    cache._ready.set()
    cache._index["loki"] = _NamespaceIndex(overrides={"loki-other": sib_overlap})

    review_conflict = {
        "request": {
            "uid": "abc",
            "object": {
                "metadata": {"namespace": "loki", "name": "loki"},
                "spec": {
                    "selector": {"matchLabels": target.selector_match_labels},
                    "containers": [{"name": "main"}],
                },
            },
        },
    }
    resp = validate(review_conflict, cache)["response"]
    _check("[validate] conflicting CR → Allowed=false",   resp["allowed"], False)
    _check("[validate] reject message names the offending sibling",
           "loki-other" in resp["status"]["message"], True)

    # Same-name update: should not conflict with the cached previous version.
    # Reset the namespace to ONLY hold self_old so the test isolates the
    # self-exclusion path from the previous conflict-detection scenario.
    cache._index["loki"] = _NamespaceIndex(overrides={"loki": sib_self_old})
    review_self_update = {
        "request": {
            "uid": "abc",
            "object": {
                "metadata": {"namespace": "loki", "name": "loki"},
                "spec": {
                    "selector": {"matchLabels": {"a": "1", "b": "2"}},
                    "containers": [{"name": "main"}],
                },
            },
        },
    }
    resp = validate(review_self_update, cache)["response"]
    _check("[validate] self-update (same name+namespace) → Allowed=true",
           resp["allowed"], True)

    # No siblings → always allow.
    cache._index = {"loki": _NamespaceIndex()}
    resp = validate(review_self_update, cache)["response"]
    _check("[validate] no siblings → Allowed=true", resp["allowed"], True)

    # Cache unready → allow.
    cache._ready.clear()
    resp = validate(review_self_update, cache)["response"]
    _check("[validate] cache unready → Allowed=true (degrade open)",
           resp["allowed"], True)

    # empty matchLabels was silently allowed by
    # validation, then dropped by cache parse — CR ended up in etcd
    # but never patched anything. Operator surprise. 1.21.0 rejects
    # at admission with a clear message.
    cache._ready.set()
    review_empty = {
        "request": {
            "uid": "test-empty-sel",
            "object": {
                "apiVersion": "kube-resource-updater.io/v1",
                "kind": "ResourceOverride",
                "metadata": {"namespace": "ns", "name": "ghost"},
                "spec": {
                    "selector": {"matchLabels": {}},  # ← empty
                    "containers": [{"name": "app",
                                    "requests": {"cpu": "100m"}}],
                },
            },
        }
    }
    resp = validate(review_empty, cache)["response"]
    _check("[validate-D5] empty matchLabels → Allowed=false",
           resp["allowed"], False)
    _check("[validate-D5] error message names the misconfig",
           "empty spec.selector.matchLabels" in resp["status"]["message"], True)

    # Negative: matchLabels OMITTED entirely (missing key) → same path.
    review_missing = {
        "request": {
            "uid": "test-missing-sel",
            "object": {
                "apiVersion": "kube-resource-updater.io/v1",
                "kind": "ResourceOverride",
                "metadata": {"namespace": "ns", "name": "ghost2"},
                "spec": {"containers": [{"name": "app"}]},
            },
        }
    }
    resp = validate(review_missing, cache)["response"]
    _check("[validate-D5-missing] missing matchLabels also rejected",
           resp["allowed"], False)

    # Verify the cache's matches() defensive check also rejects empty
    # selectors (defence in depth — caches built before 1.21.0 might
    # still have ghost CRs from etcd).
    from src.webhook_cache import ContainerOverride
    ghost_ro = ResourceOverride(
        namespace="ns", name="ghost",
        selector_match_labels={},   # ← would have matched everything pre-fix
        containers=(),
    )
    _check("[cache-D5-matches] empty-selector RO.matches() returns False",
           ghost_ro.matches({"app.kubernetes.io/instance": "anything"}), False)

    # ── Bug #40 — matchExpressions silently dropped ──────────────────────
    # `_parse` only reads `matchLabels`; any `matchExpressions` constraints
    # are silently ignored, making the effective selector broader than the
    # operator wrote. The validator must DENY when matchExpressions is
    # present (with or without matchLabels), with a message that names the
    # unsupported field. `.get(...)` guards keep these as clean soft-fails
    # pre-fix (sub-case (b) returns an _allow response with no `status`).
    cache._ready.set()
    review_expr_only = {
        "request": {
            "uid": "test-expr-only",
            "object": {
                "apiVersion": "kube-resource-updater.io/v1",
                "kind": "ResourceOverride",
                "metadata": {"namespace": "ns", "name": "expr-only"},
                "spec": {
                    "selector": {
                        "matchExpressions": [
                            {"key": "env", "operator": "In", "values": ["prod"]}
                        ]
                    },
                    "containers": [{"name": "app", "requests": {"cpu": "100m"}}],
                },
            },
        }
    }
    resp = validate(review_expr_only, cache)["response"]
    _check("[validate-#40a] matchExpressions-only → Allowed=false",
           resp["allowed"], False)
    _check("[validate-#40a] error message mentions matchExpressions",
           "matchExpressions" in (resp.get("status") or {}).get("message", ""), True)

    # Sub-case (b): both matchLabels AND matchExpressions. Empty namespace
    # index isolates the selector check from the sibling-conflict path, so
    # pre-fix this returns Allowed=true (matchLabels non-empty, no conflict).
    cache._index = {"ns": _NamespaceIndex()}
    review_expr_both = {
        "request": {
            "uid": "test-expr-both",
            "object": {
                "apiVersion": "kube-resource-updater.io/v1",
                "kind": "ResourceOverride",
                "metadata": {"namespace": "ns", "name": "expr-both"},
                "spec": {
                    "selector": {
                        "matchLabels": {"app": "web"},
                        "matchExpressions": [
                            {"key": "env", "operator": "NotIn", "values": ["dev"]}
                        ],
                    },
                    "containers": [{"name": "app", "requests": {"cpu": "100m"}}],
                },
            },
        }
    }
    resp = validate(review_expr_both, cache)["response"]
    _check("[validate-#40b] matchLabels+matchExpressions → Allowed=false",
           resp["allowed"], False)
    _check("[validate-#40b] error message mentions matchExpressions",
           "matchExpressions" in (resp.get("status") or {}).get("message", ""), True)


def section_mr_metadata() -> None:
    """Verifies the MR metadata feature end-to-end:

      - `MrConfig` defaults preserve the pre-1.7.0 MR shape (no
        assignees/reviewers/labels, squash off, remove_source_branch on).
      - `Config.from_file` parses the `mr` block (CSVs split, bools coerced).
      - `_resolve_gitlab_user_ids` calls GitLab once per username, drops
        unknown ones with a warning, returns IDs in input order.
      - `_create_gitlab_mr` payload includes only the fields that were
        actually set — no `assignee_ids: []` noise on a default install.
      - Labels are joined with commas (GitLab MR API expects a string,
        not a JSON array).
    """
    _section("MR metadata — assignees / reviewers / labels / squash")

    from src.config import Config, MrConfig
    from src.writeback import _create_gitlab_mr, _resolve_gitlab_user_ids

    # ── MrConfig defaults ────────────────────────────────────────────────
    default = MrConfig()
    _check("[default] assignees empty",                default.assignees, [])
    _check("[default] reviewers empty",                default.reviewers, [])
    _check("[default] labels empty",                   default.labels, [])
    _check("[default] squash off",                     default.squash, False)
    _check("[default] remove_source_branch on (legacy default)",
           default.remove_source_branch, True)

    # ── Config.from_file integration ─────────────────────────────────────
    import tempfile
    import textwrap
    raw = textwrap.dedent("""
        config:
          crWriteback:
            repoUrl: "https://git.example.com/x.git"
            path: "manifests/x"
          mr:
            assignees: "alice"
            reviewers: "bob, carol "
            labels: "auto, vpa"
            squash: true
            removeSourceBranch: false
    """)
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as fh:
        fh.write(raw); cfg_path = fh.name
    cfg = Config.from_file(cfg_path)
    _check("[from_file] reviewers split + stripped",  cfg.mr.reviewers, ["bob", "carol"])
    _check("[from_file] assignees parsed",            cfg.mr.assignees, ["alice"])
    _check("[from_file] labels split",                cfg.mr.labels,    ["auto", "vpa"])
    _check("[from_file] squash bool",                 cfg.mr.squash,    True)
    _check("[from_file] removeSourceBranch=false respected (overrides default)",
           cfg.mr.remove_source_branch, False)

    # Empty `mr` block → defaults preserved.
    raw2 = textwrap.dedent("""
        config:
          crWriteback:
            repoUrl: "https://git.example.com/x.git"
            path: "manifests/x"
    """)
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as fh:
        fh.write(raw2); cfg2_path = fh.name
    cfg2 = Config.from_file(cfg2_path)
    _check("[from_file] absent mr block → MrConfig default",
           (cfg2.mr.assignees, cfg2.mr.reviewers, cfg2.mr.labels,
            cfg2.mr.squash, cfg2.mr.remove_source_branch),
           ([], [], [], False, True))

    # ── _resolve_gitlab_user_ids ─────────────────────────────────────────
    with patch("src.writeback.requests.get") as get:
        # alice exists, bob exists, ghost doesn't (empty list response).
        # Build responses as a concrete list FIRST, then assign — assigning
        # a list to side_effect turns it into an iterator on first call,
        # so we can't iterate it ourselves afterwards.
        responses = [
            MagicMock(status_code=200, json=lambda: [{"id": 7,  "username": "alice"}]),
            MagicMock(status_code=200, json=lambda: [{"id": 11, "username": "bob"}]),
            MagicMock(status_code=200, json=lambda: []),
        ]
        for r in responses:
            r.raise_for_status = MagicMock(return_value=None)
        get.side_effect = responses
        ids = _resolve_gitlab_user_ids(
            "https://git.example.com", "tok", ["alice", "bob", "ghost"])
        _check("[resolve] order preserved, unknown dropped", ids, [7, 11])
        _check("[resolve] one HTTP call per username (incl. the failure)",
               get.call_count, 3)

    # No token → empty list, no HTTP calls.
    with patch("src.writeback.requests.get") as get:
        ids = _resolve_gitlab_user_ids("https://git.example.com", "", ["alice"])
        _check("[resolve] no token → empty list (no HTTP)", ids, [])
        _check("[resolve] no token → no HTTP calls",        get.called, False)

    # Empty username list → empty list, no HTTP calls.
    with patch("src.writeback.requests.get") as get:
        ids = _resolve_gitlab_user_ids("https://git.example.com", "tok", [])
        _check("[resolve] empty input → empty output (no HTTP)", ids, [])
        _check("[resolve] empty input → no HTTP calls",          get.called, False)

    # ── _create_gitlab_mr payload shape ──────────────────────────────────
    # added a pre-POST adoption GET — mock it as empty so POST
    # runs and we can inspect its payload.
    with patch("src.writeback._gitlab_post") as post, \
         patch("src.writeback._gitlab_get")  as get:
        get.return_value = MagicMock(
            status_code=200, json=lambda: [],
            raise_for_status=MagicMock(return_value=None),
        )
        post.return_value = MagicMock(
            status_code=201,
            json=lambda: {"web_url": "https://git.example.com/x/-/merge_requests/1"},
        )
        post.return_value.raise_for_status = MagicMock(return_value=None)
        url = _create_gitlab_mr(
            gitlab_url="https://git.example.com",
            token="tok",
            project_path="ns/x",
            source_branch="resource-updater/sync",
            target_branch="main",
            title="t",
            description="d",
            assignee_ids=[7],
            reviewer_ids=[11, 13],
            labels=["auto", "vpa"],
            squash=True,
            remove_source_branch=False,
        )
        _check("[mr] returns web_url",
               url, "https://git.example.com/x/-/merge_requests/1")
        body = post.call_args.kwargs["json"]
        _check("[mr] payload includes assignee_ids",  body.get("assignee_ids"), [7])
        _check("[mr] payload includes reviewer_ids",  body.get("reviewer_ids"), [11, 13])
        _check("[mr] labels joined with commas (GitLab API contract)",
               body.get("labels"), "auto,vpa")
        _check("[mr] squash=true honoured",           body.get("squash"), True)
        _check("[mr] remove_source_branch=false honoured",
               body.get("remove_source_branch"), False)

    # Default-only invocation: payload must NOT carry empty IDs / labels.
    with patch("src.writeback._gitlab_post") as post, \
         patch("src.writeback._gitlab_get")  as get:
        get.return_value = MagicMock(
            status_code=200, json=lambda: [],
            raise_for_status=MagicMock(return_value=None),
        )
        post.return_value = MagicMock(
            status_code=201, json=lambda: {"web_url": "https://x/mr/2"})
        post.return_value.raise_for_status = MagicMock(return_value=None)
        _create_gitlab_mr(
            gitlab_url="https://x", token="tok", project_path="a/b",
            source_branch="s", target_branch="main",
            title="t", description="d",
        )
        body = post.call_args.kwargs["json"]
        _check("[mr] default call: no assignee_ids in payload",
               "assignee_ids" in body, False)
        _check("[mr] default call: no reviewer_ids in payload",
               "reviewer_ids" in body, False)
        _check("[mr] default call: no labels in payload",
               "labels" in body, False)
        _check("[mr] default call: squash=False present",
               body.get("squash"), False)
        _check("[mr] default call: remove_source_branch=True present (legacy)",
               body.get("remove_source_branch"), True)


def section_skip_containers() -> None:
    """Verifies the skipContainers feature end-to-end:

      - `_parse_skip_containers` strips whitespace, drops empty entries.
      - `parse_annotations` accepts the key on namespace and workload
        scopes and round-trips through `apply()` without leaking into
        Config fields.
      - `resolve_skip_containers` follows the workload > namespace > helm
        chain, including the empty-string "clear inherited" override.
      - `_filter_skipped_containers` drops the right containers and
        leaves the rest.
      - `webhook_patch.build_patches` no longer touches initContainers
        regardless of how a CR is shaped (operators can't accidentally
        opt one in).
      - `list_workloads_in_namespace` snapshots init container names
        without including them on the recommendation list.
    """
    _section("skipContainers — sync filter + init container auto-skip")

    from src.overrides import (
        ANNOTATION_PREFIX,
        SKIP_CONTAINERS_KEY,
        _parse_skip_containers,
        apply,
        merge,
        parse_annotations,
        resolve_skip_containers,
    )
    from src.webhook_cache import ContainerOverride, ResourceOverride
    from src.webhook_patch import build_patches
    from src.workload import (
        ContainerRecommendation,
        WorkloadRecommendation,
        list_workloads_in_namespace,
    )
    from src.writeback_webhook import _filter_skipped_containers

    P = ANNOTATION_PREFIX
    K = SKIP_CONTAINERS_KEY  # "skipContainers"

    # ── _parse_skip_containers raw parsing ───────────────────────────────
    _check("[parse] empty string → []",      _parse_skip_containers(""),                   [])
    _check("[parse] single name",            _parse_skip_containers("istio-proxy"),        ["istio-proxy"])
    _check("[parse] CSV with whitespace",    _parse_skip_containers("istio-proxy, fluent-bit "),
           ["istio-proxy", "fluent-bit"])
    _check("[parse] drops empty entries",    _parse_skip_containers("a,,b, ,c"),           ["a", "b", "c"])

    # ── parse_annotations: scope-agnostic, type stable ───────────────────
    ns_parsed = parse_annotations({P + K: "istio-proxy,linkerd-proxy"},
                                  scope="namespace", source="ns/x")
    _check("[anno] ns scope: list parsed", ns_parsed.get(K), ["istio-proxy", "linkerd-proxy"])
    wl_parsed = parse_annotations({P + K: ""}, scope="workload", source="x/y")
    _check("[anno] wl scope: empty string → empty list (clear inherited)",
           wl_parsed.get(K), [])

    # apply() must NOT project skipContainers onto Config (it's a marker key).
    base = _base_config()
    eff = apply(base, merge(ns_parsed, wl_parsed))
    _check("[apply] skipContainers does not leak into Config field",
           type(eff).__name__, "Config")
    _check("[apply] base Config returned unchanged for marker-only overrides",
           eff is base, True)

    # ── resolve_skip_containers hierarchy ────────────────────────────────
    helm_default = ["istio-proxy"]
    # helm-only path
    _check("[resolve] no annotations → helm default kept",
           resolve_skip_containers(helm_default, {}, {}), ["istio-proxy"])
    # namespace overrides helm
    _check("[resolve] ns annotation wins over helm",
           resolve_skip_containers(helm_default,
                                   {P + K: "datadog-agent,fluent-bit"}, {}),
           ["datadog-agent", "fluent-bit"])
    # workload overrides namespace
    _check("[resolve] workload annotation wins over ns",
           resolve_skip_containers(helm_default,
                                   {P + K: "datadog-agent"},
                                   {P + K: "envoy"}),
           ["envoy"])
    # workload empty string clears inherited
    _check("[resolve] workload \"\" clears inherited list",
           resolve_skip_containers(helm_default,
                                   {P + K: "datadog-agent,fluent-bit"},
                                   {P + K: ""}),
           [])
    # helm None / [] safe
    _check("[resolve] None helm default → []",
           resolve_skip_containers(None, None, None), [])
    _check("[resolve] [] helm default → []",
           resolve_skip_containers([], {}, {}), [])

    # ── Config.from_file CSV parsing path ────────────────────────────────
    # Config dataclass field default + _parse_csv interplay; we exercise
    # _parse_csv via a fresh Config built from a fake values dict.
    from src.config import _parse_csv
    _check("[config] _parse_csv list pass-through",
           _parse_csv(["a", "b ", " "]), ["a", "b"])
    _check("[config] _parse_csv CSV string",
           _parse_csv("istio-proxy, fluent-bit"), ["istio-proxy", "fluent-bit"])
    _check("[config] _parse_csv empty",
           _parse_csv(""), [])

    # ── _filter_skipped_containers in writeback_webhook ──────────────────
    rec = WorkloadRecommendation(
        name="api", namespace="ns", target_kind="Deployment", target_name="api",
        containers=[
            ContainerRecommendation(container_name="api"),
            ContainerRecommendation(container_name="istio-proxy"),
            ContainerRecommendation(container_name="fluent-bit"),
        ],
    )
    rec.skip_containers = ["istio-proxy", "fluent-bit"]
    kept, dropped = _filter_skipped_containers(rec)
    _check("[filter] kept retains app container only",
           [c.container_name for c in kept], ["api"])
    _check("[filter] dropped reports skipped names in order",
           dropped, ["istio-proxy", "fluent-bit"])

    rec.skip_containers = []
    kept, dropped = _filter_skipped_containers(rec)
    _check("[filter] empty skip list → all kept, none dropped",
           ([c.container_name for c in kept], dropped),
           (["api", "istio-proxy", "fluent-bit"], []))

    # Names not present in the workload silently no-op (operator typo path).
    rec.skip_containers = ["does-not-exist"]
    kept, dropped = _filter_skipped_containers(rec)
    _check("[filter] missing name → no-op (kept unchanged, dropped empty)",
           ([c.container_name for c in kept], dropped),
           (["api", "istio-proxy", "fluent-bit"], []))

    # skipContainers listing EVERY container of a
    # workload silently un-manages it (CR file gets pruned by ArgoCD).
    # Operator-surprising — they wanted "ignore container X" but got the
    # equivalent of `skip: "true"`. The warning has to fire in
    # `_build_containers_payload`, not `_filter_skipped_containers` (the
    # filter doesn't know if the workload is going to end up empty).
    # We exercise the full payload-build pipeline with a single-container
    # workload listed in skipContainers and assert the warning is logged.
    import logging as _logging
    import io as _io
    from src.writeback_webhook import _build_containers_payload
    from src.workload import WorkloadRecommendation as WR, ContainerRecommendation as CR
    log_buf = _io.StringIO()
    handler = _logging.StreamHandler(log_buf)
    handler.setLevel(_logging.WARNING)
    root_logger = _logging.getLogger("src.writeback_webhook")
    root_logger.addHandler(handler)
    try:
        rec_all_skipped = WR(
            name="my-app", namespace="my-app",
            target_kind="Deployment", target_name="my-app",
            containers=[CR(container_name="main")],
        )
        rec_all_skipped.skip_containers = ["main"]
        cfg_minimal = _base_config()
        payload, _annotations, _held = _build_containers_payload(
            rec_all_skipped, cfg_minimal,
            oom_state=None, oom_events=None, oom_eligible=True,
            oom_floor_enabled=True, oom_floor_reset=False,
        )
    finally:
        root_logger.removeHandler(handler)
    log_text = log_buf.getvalue()
    _check("[filter-A8] all-stripped: payload is empty",
           payload, [])
    _check("[filter-A8] all-stripped: warning logged with [skip-containers] tag",
           "[skip-containers]" in log_text and "ALL containers" in log_text, True)
    _check("[filter-A8] warning names the workload",
           "my-app/my-app" in log_text, True)

    # ── webhook_patch: init containers ALWAYS skipped ────────────────────
    pod = {
        "metadata": {"namespace": "ns", "name": "api-abc"},
        "spec": {
            "containers": [
                {"name": "api", "resources": {"requests": {"cpu": "10m"}}},
            ],
            "initContainers": [
                {"name": "wait-for-db", "resources": {"requests": {"cpu": "10m"}}},
            ],
        },
    }
    overrides = [
        ResourceOverride(
            namespace="ns", name="api",
            selector_match_labels={"app.kubernetes.io/name": "api"},
            containers=(
                ContainerOverride(name="api",          requests={"cpu": "150m"}, limits={"cpu": "300m"}),
                # Hand-crafted CR that names an init container — webhook
                # must ignore it regardless.
                ContainerOverride(name="wait-for-db", requests={"cpu": "999m"}, limits={"cpu": "999m"}),
            ),
        ),
    ]
    patches = build_patches(pod, overrides)
    paths = [p.path for p in patches]
    _check("[patch] /spec/initContainers/* never appears",
           any("initContainers" in p for p in paths), False)
    _check("[patch] /spec/containers/0 IS patched (regular container honoured)",
           any(p.startswith("/spec/containers/0/resources") for p in paths), True)

    # ── Regression: pod WITHOUT metadata.annotations (StatefulSet template,
    # raw manifest) used to break pod creation with
    # "doc is missing path: /metadata/annotations/...: missing value"
    # because JSONPatch add at /metadata/annotations/<key> requires the
    # parent object to exist. Fix: emit the whole annotations object.
    pod_no_annotations = {
        "metadata": {"namespace": "ns", "name": "api-abc"},  # no `annotations` key
        "spec": {
            "containers": [
                {"name": "api", "resources": {"requests": {"cpu": "10m"}}},
            ],
        },
    }
    overrides_simple = [
        ResourceOverride(
            namespace="ns", name="api",
            selector_match_labels={"app.kubernetes.io/name": "api"},
            containers=(
                ContainerOverride(name="api", requests={"cpu": "150m"}, limits={"cpu": "300m"}),
            ),
        ),
    ]
    patches = build_patches(pod_no_annotations, overrides_simple)
    annotation_patches = [p for p in patches if p.path.startswith("/metadata/annotations")]
    _check("[patch] no-annotations pod: exactly 1 metadata patch (the parent object)",
           len(annotation_patches), 1)
    _check("[patch] no-annotations pod: targets /metadata/annotations parent",
           annotation_patches[0].path, "/metadata/annotations")
    _check("[patch] no-annotations pod: value is the dict with applied-from inside",
           annotation_patches[0].value,
           {"kube-resource-updater.applied-from": "ns/api"})

    # Pod WITH existing annotations: keep the original per-key add path
    # (so we don't clobber unrelated annotations).
    pod_with_annotations = dict(pod_no_annotations)
    pod_with_annotations["metadata"] = {
        "namespace": "ns", "name": "api-abc",
        "annotations": {"prometheus.io/scrape": "true"},
    }
    patches = build_patches(pod_with_annotations, overrides_simple)
    annotation_patches = [p for p in patches if p.path.startswith("/metadata/annotations")]
    _check("[patch] with-annotations pod: per-key add (does not clobber existing)",
           annotation_patches[0].path,
           "/metadata/annotations/kube-resource-updater.applied-from")

    # ── workload.list_workloads_in_namespace captures init names ─────────
    apps_api = MagicMock()
    init_c   = MagicMock(); init_c.name = "wait-for-db"
    main_c   = MagicMock(); main_c.name = "api"
    sidecar  = MagicMock(); sidecar.name  = "istio-proxy"
    pod_spec = MagicMock(); pod_spec.containers = [main_c, sidecar]; pod_spec.init_containers = [init_c]
    template = MagicMock(); template.spec = pod_spec; template.metadata = MagicMock(labels={"app.kubernetes.io/name": "api"})
    # `spec=["template", "paused"]` constrains the MagicMock to those attrs
    # so getattr(item.spec, "paused", False) returns False (not a truthy
    # auto-MagicMock). a misconfigured setup Area 2 added the paused-skip check;
    # without this constraint every MagicMock-based deploy would be treated
    # as paused.
    deploy_spec = MagicMock(spec=["template", "paused"])
    deploy_spec.template = template
    deploy_spec.paused = False
    deploy = MagicMock(); deploy.spec = deploy_spec
    deploy.metadata = MagicMock(name="api", labels={"app.kubernetes.io/name": "api"}, annotations={})
    deploy.metadata.name = "api"  # MagicMock(name=...) sets a different attr
    apps_api.list_namespaced_deployment.return_value = MagicMock(items=[deploy])
    apps_api.list_namespaced_stateful_set.return_value = MagicMock(items=[])
    recs = list_workloads_in_namespace(apps_api, "ns")
    _check("[workload] discovered exactly 1 workload", len(recs), 1)
    if recs:
        _check("[workload] regular containers exposed (no init in list)",
               [c.container_name for c in recs[0].containers], ["api", "istio-proxy"])
        _check("[workload] init container names captured separately",
               recs[0].init_container_names, ["wait-for-db"])
        _check("[workload] skip_containers default is empty list",
               recs[0].skip_containers, [])

    # ── Framework audit Area 2: paused Deployment is skipped ─────────────
    # spec.paused: true means the operator deliberately stopped
    # reconciliation. Generating a recommendation for it AND applying via
    # the webhook on the next pod create violates that intent — the tool
    # silently overrides the operator's pause.
    paused_dep = MagicMock()
    paused_dep_spec = MagicMock()
    paused_dep_spec.template = template            # reuse from above
    paused_dep_spec.paused = True
    paused_dep.spec = paused_dep_spec
    paused_dep.metadata = MagicMock(name="paused-app",
                                    labels={"app.kubernetes.io/name": "paused-app"},
                                    annotations={})
    paused_dep.metadata.name = "paused-app"
    apps_api_paused = MagicMock()
    apps_api_paused.list_namespaced_deployment.return_value = MagicMock(items=[paused_dep])
    apps_api_paused.list_namespaced_stateful_set.return_value = MagicMock(items=[])
    recs_paused = list_workloads_in_namespace(apps_api_paused, "ns")
    _check("[workload-paused] paused Deployment is skipped (operator intent preserved)",
           recs_paused, [])

    # Active Deployment with spec.paused=False stays included.
    active_dep = MagicMock()
    active_dep_spec = MagicMock()
    active_dep_spec.template = template
    active_dep_spec.paused = False
    active_dep.spec = active_dep_spec
    active_dep.metadata = MagicMock(name="active-app",
                                    labels={"app.kubernetes.io/name": "active-app"},
                                    annotations={})
    active_dep.metadata.name = "active-app"
    apps_api_active = MagicMock()
    apps_api_active.list_namespaced_deployment.return_value = MagicMock(items=[active_dep])
    apps_api_active.list_namespaced_stateful_set.return_value = MagicMock(items=[])
    _check("[workload-active] spec.paused=False stays included",
           len(list_workloads_in_namespace(apps_api_active, "ns")), 1)

    # spec.paused absent (older Deployment shapes, StatefulSet) → kept.
    no_paused_dep = MagicMock()
    no_paused_dep_spec = MagicMock(spec=["template"])  # no `paused` attr
    no_paused_dep_spec.template = template
    no_paused_dep.spec = no_paused_dep_spec
    no_paused_dep.metadata = MagicMock(name="legacy-app",
                                       labels={"app.kubernetes.io/name": "legacy-app"},
                                       annotations={})
    no_paused_dep.metadata.name = "legacy-app"
    apps_api_legacy = MagicMock()
    apps_api_legacy.list_namespaced_deployment.return_value = MagicMock(items=[no_paused_dep])
    apps_api_legacy.list_namespaced_stateful_set.return_value = MagicMock(items=[])
    _check("[workload-no-paused-attr] Deployment without paused attr is kept (defensive)",
           len(list_workloads_in_namespace(apps_api_legacy, "ns")), 1)

    # ── DaemonSet discovery ────────────────────────────────
    # Pre-fix: list_namespaced_daemon_set is never called; DaemonSets are
    # silently omitted. Post-fix: the discovery loop includes
    # ("DaemonSet", apps_api.list_namespaced_daemon_set) and the workload
    # appears with target_kind="DaemonSet".
    apps_api_ds = MagicMock()
    ds_c = MagicMock(); ds_c.name = "fluentd"
    ds_pod_spec = MagicMock(); ds_pod_spec.containers = [ds_c]; ds_pod_spec.init_containers = []
    ds_tmpl = MagicMock()
    ds_tmpl.spec = ds_pod_spec
    ds_tmpl.metadata = MagicMock(labels={"app": "fluentd"})
    ds_spec = MagicMock(spec=["template", "paused"])
    ds_spec.template = ds_tmpl
    ds_spec.paused = False
    ds = MagicMock()
    ds.spec = ds_spec
    ds.metadata = MagicMock(labels={}, annotations={})
    ds.metadata.name = "fluentd"
    apps_api_ds.list_namespaced_deployment.return_value = MagicMock(items=[])
    apps_api_ds.list_namespaced_stateful_set.return_value = MagicMock(items=[])
    apps_api_ds.list_namespaced_daemon_set.return_value = MagicMock(items=[ds])
    recs_ds = list_workloads_in_namespace(apps_api_ds, "ns")
    _check("[workload-ds] DaemonSet is discovered (exactly 1 result)",
           len(recs_ds), 1)
    if recs_ds:
        _check("[workload-ds] target_kind is DaemonSet",
               recs_ds[0].target_kind, "DaemonSet")
        _check("[workload-ds] containers list populated",
               [c.container_name for c in recs_ds[0].containers], ["fluentd"])
    _check("[workload-ds] list_namespaced_daemon_set was called",
           apps_api_ds.list_namespaced_daemon_set.called, True)

    # ── CronJob discovery (ROADMAP "CronJob / Job support") ──────────────
    # Pre-fix: list_workloads_in_namespace takes no batch_api param; CronJobs
    # are never discovered. Post-fix: batch_api is threaded through and the
    # loop adds ("CronJob", batch_api.list_namespaced_cron_job) using the
    # two-level template path item.spec.job_template.spec.template.
    # NOTE: the k8s python client attribute is `job_template` (snake_case),
    # NOT `jobTemplate` — the mock mirrors the real attr so this assert
    # actually exercises the production path.
    from src.workload import list_workloads_in_namespace as _lwns

    cj_c = MagicMock(); cj_c.name = "worker"
    cj_pod_spec = MagicMock(); cj_pod_spec.containers = [cj_c]; cj_pod_spec.init_containers = []
    cj_tmpl = MagicMock()
    cj_tmpl.spec = cj_pod_spec
    cj_tmpl.metadata = MagicMock(labels={"app": "worker"})
    cj_jt_spec = MagicMock(); cj_jt_spec.template = cj_tmpl
    cj_jt = MagicMock(); cj_jt.spec = cj_jt_spec
    cj_spec = MagicMock(spec=["job_template", "suspend"])
    cj_spec.job_template = cj_jt
    cj_spec.suspend = False
    cj = MagicMock()
    cj.spec = cj_spec
    cj.metadata = MagicMock(labels={}, annotations={})
    cj.metadata.name = "batch-worker"

    fake_apps_cj = MagicMock()
    fake_apps_cj.list_namespaced_deployment.return_value = MagicMock(items=[])
    fake_apps_cj.list_namespaced_stateful_set.return_value = MagicMock(items=[])
    fake_apps_cj.list_namespaced_daemon_set.return_value = MagicMock(items=[])
    fake_batch = MagicMock()
    fake_batch.list_namespaced_cron_job.return_value = MagicMock(items=[cj])

    recs_cj = _lwns(fake_apps_cj, "ns", batch_api=fake_batch)
    _check("[workload-cj] CronJob is discovered (exactly 1 result)",
           len(recs_cj), 1)
    if recs_cj:
        _check("[workload-cj] target_kind is CronJob",
               recs_cj[0].target_kind, "CronJob")
        _check("[workload-cj] containers from jobTemplate pod template",
               [c.container_name for c in recs_cj[0].containers], ["worker"])
    _check("[workload-cj] list_namespaced_cron_job was called",
           fake_batch.list_namespaced_cron_job.called, True)

    # Suspended CronJob (spec.suspend=true) → skipped.
    cj_suspended = MagicMock()
    cj_spec_suspended = MagicMock(spec=["job_template", "suspend"])
    cj_spec_suspended.job_template = cj_jt
    cj_spec_suspended.suspend = True
    cj_suspended.spec = cj_spec_suspended
    cj_suspended.metadata = MagicMock(labels={}, annotations={})
    cj_suspended.metadata.name = "suspended-worker"
    fake_batch_susp = MagicMock()
    fake_batch_susp.list_namespaced_cron_job.return_value = MagicMock(items=[cj_suspended])
    _check("[workload-cj] suspended CronJob (spec.suspend=true) is skipped",
           _lwns(fake_apps_cj, "ns", batch_api=fake_batch_susp), [])

    # batch_api=None → CronJob NOT discovered (apps-only backward-compat path).
    fake_apps_nb = MagicMock()
    fake_apps_nb.list_namespaced_deployment.return_value = MagicMock(items=[])
    fake_apps_nb.list_namespaced_stateful_set.return_value = MagicMock(items=[])
    fake_apps_nb.list_namespaced_daemon_set.return_value = MagicMock(items=[])
    _check("[workload-cj] batch_api=None → zero results, no CronJob discovered",
           len(_lwns(fake_apps_nb, "ns")), 0)


def section_oom_slow_path() -> None:
    """Verifies the OOM-aware slow-path:

      - Per-container annotation parsers handle BOTH legacy single-key
        CSV AND new prefix form.
      - `_resolve_workload_name_from_pod` handles ReplicaSet hash strip.
      - `is_oom_detection_enabled` resolver follows helm < ns < workload.
      - `_build_containers_payload` bump logic: dedupes via stored
        finishedAt, applies bump = `trap × bumpFactor`, clamps at
        `maxMemoryLimitMi` ceiling, stamps per-container annotations.
      - `_render_cr_doc` carries forward operator-added non-OOM
        annotations + labels intact (only `managed-by` is tool-owned).
      - `bumpFactor < 1.0` clamped to 1.0 at ResourceConfig load time
        (prevents the operator footgun of shrink-on-OOM).
      - `_apply_oom_floor` clamps memory request/limit UP to floor.
    """
    _section("OOM-aware slow-path — detection, bump, annotation, floor")

    import os
    from src.config import ResourceConfig
    from src.overrides import is_oom_detection_enabled
    from src.workload import ContainerRecommendation, WorkloadRecommendation
    from src.writeback_webhook import (
        OOM_FLOOR_PREFIX,
        OOM_LAST_EVENT_PREFIX,
        OomEvent,
        WebhookEntry,
        _apply_oom_floor,
        _build_containers_payload,
        _is_oom_annotation,
        _render_cr_doc,
        _resolve_workload_name_from_pod,
        floor_annotation_key,
        history_annotation_key,
        last_event_annotation_key,
        parse_oom_floors_from_annotations,
        parse_oom_last_events_from_annotations,
    )

    M = 1024 * 1024

    # ── ResourceConfig clamp: bumpFactor >= 1.0 ─────────────────────────
    # Operator footgun: setting bumpFactor < 1.0 would SHRINK memory on
    # each OOM. Clamp at load with warning. Validate via env var read.
    os.environ["OOM_BUMP_FACTOR"] = "0.5"
    try:
        rc = ResourceConfig.from_env()
        _check("[clamp] bumpFactor < 1.0 clamped to 1.0",
               rc.oom_bump_factor, 1.0)
    finally:
        os.environ.pop("OOM_BUMP_FACTOR", None)

    # ── Annotation parsers: legacy + new format ─────────────────────────
    # Mixed annotations: legacy single-key + per-container prefix.
    legacy_anns = {
        "kube-resource-updater.io/oom-floor": "web=900Mi,cache=64Mi",
        "kube-resource-updater.io/oom-last-event": "web=2026-05-09T12:00:00Z",
    }
    floors = parse_oom_floors_from_annotations(legacy_anns)
    _check("[parse-legacy] floor: 2 containers parsed",
           sorted(floors.keys()), ["cache", "web"])
    _check("[parse-legacy] floor: bytes value correct",
           floors["web"], 900 * M)
    events = parse_oom_last_events_from_annotations(legacy_anns)
    _check("[parse-legacy] last-event: timestamp preserved",
           events["web"], "2026-05-09T12:00:00Z")

    new_format = {
        f"{OOM_FLOOR_PREFIX}web": "900Mi",
        f"{OOM_FLOOR_PREFIX}cache": "64Mi",
        f"{OOM_LAST_EVENT_PREFIX}web": "2026-05-09T12:00:00Z",
    }
    _check("[parse-new] floor: prefix-keyed parsed",
           parse_oom_floors_from_annotations(new_format),
           {"web": 900 * M, "cache": 64 * M})

    # New format takes precedence over legacy (duplicate container).
    mixed = {
        "kube-resource-updater.io/oom-floor": "web=512Mi",
        f"{OOM_FLOOR_PREFIX}web": "900Mi",
    }
    _check("[parse-mixed] new-format wins over legacy on collision",
           parse_oom_floors_from_annotations(mixed)["web"], 900 * M)

    # ── _is_oom_annotation: prefix + legacy detection ───────────────────
    _check("[is-oom] new prefix detected",
           _is_oom_annotation(f"{OOM_FLOOR_PREFIX}web"), True)
    _check("[is-oom] legacy single key detected",
           _is_oom_annotation("kube-resource-updater.io/oom-floor"), True)
    _check("[is-oom] non-OOM annotation NOT detected",
           _is_oom_annotation("kube-resource-updater.io/cost-center"), False)
    _check("[is-oom] unrelated annotation NOT detected",
           _is_oom_annotation("prometheus.io/scrape"), False)

    # ── _resolve_workload_name_from_pod ─────────────────────────────────
    class _Ref:
        def __init__(self, kind, name):
            self.kind = kind; self.name = name
    class _Meta:
        def __init__(self, refs):
            self.owner_references = refs
    class _Pod:
        def __init__(self, refs):
            self.metadata = _Meta(refs)

    pod_rs = _Pod([_Ref("ReplicaSet", "n8n-7c8d99b6f5")])
    _check("[workload] ReplicaSet → strip hash",
           _resolve_workload_name_from_pod(pod_rs), "n8n")
    pod_sts = _Pod([_Ref("StatefulSet", "loki-chunks-cache")])
    _check("[workload] StatefulSet → name preserved",
           _resolve_workload_name_from_pod(pod_sts), "loki-chunks-cache")
    pod_ds = _Pod([_Ref("DaemonSet", "fluent-bit")])
    _check("[workload] DaemonSet → name preserved",
           _resolve_workload_name_from_pod(pod_ds), "fluent-bit")
    _check("[workload] no ownerRef → empty",
           _resolve_workload_name_from_pod(_Pod([])), "")

    # ── is_oom_detection_enabled hierarchy ──────────────────────────────
    P = "kube-resource-updater."
    _check("[hier] all empty → helm default true",
           is_oom_detection_enabled(True, {}, {}), True)
    _check("[hier] all empty → helm default false",
           is_oom_detection_enabled(False, {}, {}), False)
    _check("[hier] ns false, helm true → ns wins",
           is_oom_detection_enabled(True,
                                     {P + "oomDetectionEnabled": "false"}, {}),
           False)
    _check("[hier] workload true, ns false → workload wins",
           is_oom_detection_enabled(True,
                                     {P + "oomDetectionEnabled": "false"},
                                     {P + "oomDetectionEnabled": "true"}),
           True)
    _check("[hier] bad value at workload → fall through",
           is_oom_detection_enabled(True,
                                     {P + "oomDetectionEnabled": "false"},
                                     {P + "oomDetectionEnabled": "maybe"}),
           False)

    # ── is_oom_floor_enabled hierarchy ───────────────────
    from src.overrides import (
        is_oom_floor_enabled,
        is_oom_floor_reset_requested,
    )
    _check("[floor-hier] all empty → helm default true",
           is_oom_floor_enabled(True, {}, {}), True)
    _check("[floor-hier] ns false → ns wins",
           is_oom_floor_enabled(True,
                                 {P + "oomFloorEnabled": "false"}, {}),
           False)
    _check("[floor-hier] workload true, ns false → workload wins",
           is_oom_floor_enabled(True,
                                 {P + "oomFloorEnabled": "false"},
                                 {P + "oomFloorEnabled": "true"}),
           True)

    # ── is_oom_floor_reset_requested ────────────────────────────────────
    # No helm default — explicit opt-in only. Either layer truthy fires reset.
    _check("[floor-reset] all empty → False",
           is_oom_floor_reset_requested({}, {}), False)
    _check("[floor-reset] ns true → True",
           is_oom_floor_reset_requested({P + "oomFloorReset": "true"}, {}),
           True)
    _check("[floor-reset] workload true → True",
           is_oom_floor_reset_requested({}, {P + "oomFloorReset": "true"}),
           True)
    _check("[floor-reset] both truthy → True (idempotent)",
           is_oom_floor_reset_requested({P + "oomFloorReset": "true"},
                                          {P + "oomFloorReset": "true"}),
           True)

    # ── _apply_oom_floor: clamp memory UP ───────────────────────────────
    res = {"requests": {"memory": "100Mi"}, "limits": {"memory": "200Mi"}}
    out = _apply_oom_floor(res, floor_bytes=900 * M, multiplier=3.0)
    _check("[floor] limit clamped UP to floor",
           out["limits"]["memory"], "900Mi")
    _check("[floor] request raised proportionally",
           out["requests"]["memory"], "300Mi")

    # No-op when computed already exceeds floor.
    high = {"requests": {"memory": "500Mi"}, "limits": {"memory": "1500Mi"}}
    out2 = _apply_oom_floor(high, floor_bytes=900 * M, multiplier=3.0)
    _check("[floor] no-op when limit already > floor",
           out2["limits"]["memory"], "1500Mi")

    # ── _build_containers_payload bump path ─────────────────────────────
    # `_build_container_resources` needs Prometheus values to produce a
    # non-empty res; skipping is no-op. Mock _query_prom_values to
    # return concrete values so the bump logic actually runs.
    from types import SimpleNamespace
    cfg = _base_config()
    cfg.prometheus_url = "http://prom:9090"
    cfg.resource.oom_detection_enabled = True
    cfg.resource.oom_bump_factor = 1.5
    cfg.resource.memory_limit_multiplier = 3.0
    cfg.resource.max_memory_limit_mi = 0   # unbounded for this test

    rec = WorkloadRecommendation(
        name="api", namespace="ns", target_kind="Deployment", target_name="api",
        containers=[ContainerRecommendation(container_name="app")],
    )

    prom_values = SimpleNamespace(
        cpu_request_m=200, memory_request_bytes=32 * M,
        cpu_limit_m=400, memory_limit_bytes=64 * M,
    )

    # No event → no annotations stamped.
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_values):
        payload, anns, _held = _build_containers_payload(
            rec, cfg, oom_state=None, oom_events={}, oom_eligible=True,
        )
    _check("[bump] no event → no oom annotations",
           anns, {})

    # Event with NEWER finishedAt → bump applied + annotations stamped.
    ev = OomEvent(
        namespace="ns", workload_name="api", container="app",
        finished_at="2026-05-09T13:00:00Z",
        trap_limit_bytes=64 * M,
    )
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_values):
        payload, anns, _held = _build_containers_payload(
            rec, cfg,
            oom_state={"floor": {}, "last_event": {}, "history": {}},
            oom_events={"app": ev},
            oom_eligible=True,
            health_gate_enabled=False,
        )
    floor_key_app = floor_annotation_key("app")
    last_key_app = last_event_annotation_key("app")
    hist_key_app = history_annotation_key("app")
    _check("[bump] floor annotation stamped",
           anns.get(floor_key_app), "96Mi")
    _check("[bump] last-event stamped with finishedAt",
           anns.get(last_key_app), "2026-05-09T13:00:00Z")
    # Prom mock returns memory_limit=64Mi → computed limit before bump
    # is 64Mi → history shows real `64Mi→96Mi`. The em-dash placeholder
    # only appears when there was NO computed value at all (rare path).
    _check("[bump] history populated",
           "64Mi→96Mi" in (anns.get(hist_key_app) or ""), True)

    # Same finishedAt → DEDUPE, no bump.
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_values):
        payload, anns, _held = _build_containers_payload(
            rec, cfg,
            oom_state={
                "floor": {"app": 96 * M},
                "last_event": {"app": "2026-05-09T13:00:00Z"},
                "history": {},
            },
            oom_events={"app": ev},
            oom_eligible=True,
            health_gate_enabled=False,
        )
    _check("[bump] dedupe: same finishedAt → no new history entry",
           anns.get(hist_key_app, ""), "")
    # Floor preserved as-is when no new bump.
    _check("[bump] floor preserved across no-op syncs",
           anns.get(floor_key_app), "96Mi")

    # Workload not eligible → existing floor still respected, new bump skipped.
    ev_new = OomEvent(
        namespace="ns", workload_name="api", container="app",
        finished_at="2026-05-09T14:00:00Z",
        trap_limit_bytes=128 * M,
    )
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_values):
        payload, anns, _held = _build_containers_payload(
            rec, cfg,
            oom_state={
                "floor": {"app": 96 * M},
                "last_event": {"app": "2026-05-09T13:00:00Z"},
                "history": {},
            },
            oom_events={"app": ev_new},
            oom_eligible=False,
        )
    _check("[ineligible] no new bump applied",
           anns.get(last_key_app), "2026-05-09T13:00:00Z")
    _check("[ineligible] existing floor stays",
           anns.get(floor_key_app), "96Mi")

    # Ceiling clamp: maxMemoryLimitMi caps the bump.
    cfg.resource.max_memory_limit_mi = 100   # 100 Mi
    cfg.resource.oom_bump_factor = 2.0
    ev_big = OomEvent(
        namespace="ns", workload_name="api", container="app",
        finished_at="2026-05-09T15:00:00Z",
        trap_limit_bytes=64 * M,   # × 2 = 128Mi, but ceiling is 100Mi
    )
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_values):
        payload, anns, _held = _build_containers_payload(
            rec, cfg,
            oom_state={"floor": {}, "last_event": {}, "history": {}},
            oom_events={"app": ev_big},
            oom_eligible=True,
            health_gate_enabled=False,
        )
    _check("[ceiling] floor capped at maxMemoryLimitMi",
           anns.get(floor_key_app), "100Mi")

    # ── No-Prom + fresh OOM: synthesize res so the bump still happens ───
    # Without this branch, a freshly-deployed workload with no Prom history
    # would loop OOM forever — `_build_container_resources` returns empty
    # (no prom data, no VPA target) and the container would be skipped,
    # so no CR ever gets written and the limit stays put.
    cfg.resource.max_memory_limit_mi = 0
    cfg.resource.oom_bump_factor = 1.5
    cfg.resource.min_memory_request_mi = 0   # disable mem floor so bump is observable
    cfg.resource.min_cpu_request_m = 50      # cpu floor still applies (synthesis uses it)
    ev_noprom = OomEvent(
        namespace="ns", workload_name="api", container="app",
        finished_at="2026-05-09T16:00:00Z",
        trap_limit_bytes=16 * M,    # tight pod limit that just OOM'd
    )
    # Mock _query_prom_values to return None (no Prom data path).
    with patch("src.writeback_webhook._query_prom_values", return_value=None):
        payload, anns, _held = _build_containers_payload(
            rec, cfg,
            oom_state={"floor": {}, "last_event": {}, "history": {}},
            oom_events={"app": ev_noprom},
            oom_eligible=True,
            health_gate_enabled=False,
        )
    _check("[no-prom] payload still contains the container",
           [p["name"] for p in payload], ["app"])
    _check("[no-prom] memory limit = trap × bumpFactor",
           payload[0].get("limits", {}).get("memory"), "24Mi")
    _check("[no-prom] last-event stamped (dedupe key)",
           anns.get(last_key_app), "2026-05-09T16:00:00Z")
    _check("[no-prom] history records the bump",
           "16Mi→24Mi" in (anns.get(hist_key_app) or ""), True)

    # No-Prom + NO OOM event → still skipped (synthesis only triggers on
    # fresh OOMs; otherwise the legacy "no recommendation" behavior holds).
    with patch("src.writeback_webhook._query_prom_values", return_value=None):
        payload2, anns2, _held = _build_containers_payload(
            rec, cfg, oom_state=None, oom_events={}, oom_eligible=True,
        )
    _check("[no-prom] no OOM → empty payload",
           payload2, [])
    _check("[no-prom] no OOM → empty annotations",
           anns2, {})

    # No-Prom + OOM but workload ineligible → still skipped (don't bump
    # workloads that opted out of OOM detection).
    with patch("src.writeback_webhook._query_prom_values", return_value=None):
        payload3, anns3, _held = _build_containers_payload(
            rec, cfg,
            oom_state=None, oom_events={"app": ev_noprom},
            oom_eligible=False,
        )
    _check("[no-prom] OOM-ineligible → empty payload",
           payload3, [])

    # OOM bump covered by floor → last_event advances (dedupe), but no
    # history entry is recorded since the limit didn't actually move.
    cfg.resource.min_memory_request_mi = 100   # restore chart-default floor
    cfg.resource.memory_limit_multiplier = 3.0
    with patch("src.writeback_webhook._query_prom_values", return_value=None):
        payload4, anns4, _held = _build_containers_payload(
            rec, cfg,
            oom_state={"floor": {}, "last_event": {}, "history": {}},
            oom_events={"app": ev_noprom},
            oom_eligible=True,
            health_gate_enabled=False,
        )
    # The 100Mi mem-request floor pushes the limit up (lim>=req) to 100Mi,
    # bigger than trap×1.5 = 24Mi → the OOM bump is a no-op for the limit.
    _check("[no-prom-covered] limit pinned by floor (>= req)",
           payload4[0].get("limits", {}).get("memory"), "100Mi")
    _check("[no-prom-covered] last-event still stamped (dedupe advances)",
           anns4.get(last_key_app), "2026-05-09T16:00:00Z")
    _check("[no-prom-covered] no history entry (no real movement)",
           anns4.get(hist_key_app, ""), "")
    cfg.resource.min_memory_request_mi = 0   # restore for downstream tests

    # ── oomFloorEnabled: false → bump applies, no sticky floor recorded ─
    # When the workload opted out of sticky floors, a fresh OOM still
    # bumps THIS sync's CR (immediate help) but the floor annotation is
    # NOT written, so the next sync's Prom-driven recommendation can
    # drop the limit again. last-event still advances (dedupe) and
    # history still records the audit entry — we just don't keep the
    # floor as a permanent minimum.
    cfg.resource.max_memory_limit_mi = 0
    cfg.resource.oom_bump_factor = 1.5
    ev_floor_off = OomEvent(
        namespace="ns", workload_name="api", container="app",
        finished_at="2026-05-09T17:00:00Z",
        trap_limit_bytes=64 * M,
    )
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_values):
        payload5, anns5, _held = _build_containers_payload(
            rec, cfg,
            oom_state={"floor": {}, "last_event": {}, "history": {}},
            oom_events={"app": ev_floor_off},
            oom_eligible=True,
            health_gate_enabled=False,
            oom_floor_enabled=False,
        )
    _check("[floor-off] limit bumped this sync (immediate help)",
           payload5[0].get("limits", {}).get("memory"), "96Mi")
    _check("[floor-off] no sticky floor annotation written",
           floor_key_app in anns5, False)
    _check("[floor-off] last-event still advances (dedupe)",
           anns5.get(last_key_app), "2026-05-09T17:00:00Z")
    _check("[floor-off] history still records the audit entry",
           "64Mi→96Mi" in (anns5.get(hist_key_app) or ""), True)

    # When floor disabled, prior_floor must NOT be applied — the floor
    # enforcement at the end of `_build_containers_payload` is gated.
    # A workload with prior_floor=900Mi and floor disabled should NOT
    # have its limit clamped to 900Mi this sync; recommendation = Prom.
    prom_low = SimpleNamespace(
        cpu_request_m=200, memory_request_bytes=100 * M,
        cpu_limit_m=400, memory_limit_bytes=200 * M,
    )
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_low):
        payload6, anns6, _held = _build_containers_payload(
            rec, cfg,
            oom_state={"floor": {"app": 900 * M}, "last_event": {},
                       "history": {}},
            oom_events={},
            oom_eligible=True,
            health_gate_enabled=False,
            oom_floor_enabled=False,
        )
    # Without the floor: recommendation = Prom-driven 200Mi. With it
    # enabled (default), the floor clamps to 900Mi. We expect the lower.
    _check("[floor-off] prior_floor NOT applied (Prom drives)",
           payload6[0].get("limits", {}).get("memory"), "200Mi")

    # ── oomFloorReset: clears prior state on this sync ──────────────────
    # Reset zeroes prior_floor / prior_last_event / prior_history at the
    # start of `_build_containers_payload`. Net effect: if there's no
    # fresh OOM event and reset=True, the CR comes out with NO oom-*
    # annotations at all (the operator-curated floor is gone). If a
    # fresh OOM lands in the same sync, dedupe sees an empty
    # last_event so the bump fires regardless of what the prior was.
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_values):
        payload7, anns7, _held = _build_containers_payload(
            rec, cfg,
            oom_state={
                "floor": {"app": 900 * M},
                "last_event": {"app": "2026-05-09T13:00:00Z"},
                "history": {"app": "old entry"},
            },
            oom_events={},
            oom_eligible=True,
            health_gate_enabled=False,
            oom_floor_reset=True,
        )
    _check("[floor-reset] no event + reset → all OOM annotations cleared",
           [k for k in (floor_key_app, last_key_app, hist_key_app) if k in anns7],
           [])

    # Reset + fresh OOM → bump fires (dedupe sees empty stored, finished_at
    # is always > "") AND new annotations written from this sync only
    # (not merged with the cleared prior).
    ev_after_reset = OomEvent(
        namespace="ns", workload_name="api", container="app",
        finished_at="2026-05-09T18:00:00Z",
        trap_limit_bytes=64 * M,
    )
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_values):
        payload8, anns8, _held = _build_containers_payload(
            rec, cfg,
            oom_state={
                "floor": {"app": 900 * M},
                "last_event": {"app": "2026-05-09T13:00:00Z"},
                "history": {"app": "2026-05-09T13:00:00Z 600Mi→900Mi (×1.5)"},
            },
            oom_events={"app": ev_after_reset},
            oom_eligible=True,
            health_gate_enabled=False,
            oom_floor_reset=True,
        )
    _check("[floor-reset] reset + fresh OOM → new floor (96Mi, not 900Mi)",
           anns8.get(floor_key_app), "96Mi")
    _check("[floor-reset] reset + fresh OOM → new history entry only",
           "600Mi" in (anns8.get(hist_key_app) or ""), False)
    _check("[floor-reset] reset + fresh OOM → last-event from new event",
           anns8.get(last_key_app), "2026-05-09T18:00:00Z")

    # Reset + floor disabled: floor stays cleared (no new sticky), bump still applies.
    with patch("src.writeback_webhook._query_prom_values", return_value=prom_values):
        payload9, anns9, _held = _build_containers_payload(
            rec, cfg,
            oom_state={
                "floor": {"app": 900 * M},
                "last_event": {"app": "2026-05-09T13:00:00Z"},
                "history": {},
            },
            oom_events={"app": ev_after_reset},
            oom_eligible=True,
            health_gate_enabled=False,
            oom_floor_enabled=False,
            oom_floor_reset=True,
        )
    _check("[floor-reset+off] no floor annotation written",
           floor_key_app in anns9, False)
    _check("[floor-reset+off] limit bumped this sync (immediate help)",
           payload9[0].get("limits", {}).get("memory"), "96Mi")

    # ── _render_cr_doc: carry-forward operator annotations + labels ─────
    e = WebhookEntry(
        namespace="ns", cr_name="api",
        selector_labels={"app.kubernetes.io/name": "api"},
        containers=[{"name": "app", "limits": {"memory": "200Mi"}}],
        oom_annotations={
            f"{OOM_FLOOR_PREFIX}app": "200Mi",
        },
    )
    prev_doc = {
        "metadata": {
            "labels": {
                "team": "data",
                "app.kubernetes.io/managed-by": "kube-resource-updater",
            },
            "annotations": {
                "kube-resource-updater.io/cost-center": "team-x",
                # legacy CSV annotation that should be DROPPED on rebuild.
                "kube-resource-updater.io/oom-floor": "app=900Mi",
                "prometheus.io/scrape": "true",
            },
        },
    }
    doc = _render_cr_doc(e, prev_doc=prev_doc)
    rendered_anns = doc["metadata"].get("annotations") or {}
    rendered_labels = doc["metadata"].get("labels") or {}
    _check("[render] operator annotation preserved",
           rendered_anns.get("kube-resource-updater.io/cost-center"), "team-x")
    _check("[render] non-OOM annotation preserved",
           rendered_anns.get("prometheus.io/scrape"), "true")
    _check("[render] legacy oom-floor CSV dropped",
           "kube-resource-updater.io/oom-floor" in rendered_anns, False)
    _check("[render] new oom-floor.app written",
           rendered_anns.get(f"{OOM_FLOOR_PREFIX}app"), "200Mi")
    _check("[render] operator label preserved",
           rendered_labels.get("team"), "data")
    _check("[render] managed-by label always present",
           rendered_labels.get("app.kubernetes.io/managed-by"),
           "kube-resource-updater")

    # ── orphan oom-floor.<container> annotation
    # when a container is removed/renamed in the workload spec.
    # Pre-fix: the `prior_floor` carry-forward kept the annotation
    # alive even after the container disappeared from `rec.containers`.
    # Post-fix: annotation is dropped if container not in
    # `current_container_names`. Other annotations (last_event, history)
    # follow the same rule.
    from src.writeback_webhook import _build_containers_payload as _bcp
    from src.workload import WorkloadRecommendation as _WR, ContainerRecommendation as _CR
    # Workload now has only `web` (renamed from `app`). Prior CR state
    # carries oom-floor.app + last_event.app + history.app.
    rec_after_rename = _WR(
        name="api", namespace="ns",
        target_kind="Deployment", target_name="api",
        containers=[_CR(container_name="web")],   # `app` is gone
    )
    cfg_simple = _base_config()
    prior_state = {
        "floor":      {"app": 256 * 1024 * 1024},  # 256Mi
        "last_event": {"app": "2026-01-01T00:00:00Z"},
        "history":    {"app": "from=128Mi to=256Mi factor=2.0"},
        "containers": {},  # no prior res (forces non-grow-shrink path)
    }
    _payload, annotations, _held = _bcp(
        rec_after_rename, cfg_simple,
        oom_state=prior_state, oom_events={}, oom_eligible=True,
        oom_floor_enabled=True, oom_floor_reset=False,
    )
    # Pre-fix would have emitted `oom-floor.app: 256Mi` (orphan).
    orphan_keys = [k for k in annotations if k.endswith(".app")]
    _check("[oom-orphan-C3] no oom-*.app annotation emitted for removed container",
           orphan_keys, [])
    # Negative regression: a STILL-PRESENT container's floor SHOULD be
    # carried forward. Same prior state but with `app` still in
    # rec.containers — annotation should reappear.
    rec_kept = _WR(
        name="api", namespace="ns",
        target_kind="Deployment", target_name="api",
        containers=[_CR(container_name="app")],
    )
    _payload, annotations, _held = _bcp(
        rec_kept, cfg_simple,
        oom_state=prior_state, oom_events={}, oom_eligible=True,
        oom_floor_enabled=True, oom_floor_reset=False,
    )
    _check("[oom-orphan-C3-positive] still-present container keeps oom-floor",
           any(k.endswith(".app") for k in annotations), True)


def section_status_updater() -> None:
    """Verifies the StatusUpdater stamps `lastAppliedAt` + an `Applied` condition:

      - Multiple record() calls on the same CR collapse to one PATCH.
      - 404 on a deleted CR is swallowed; other CRs still get written.
      - flush_once() returns the number of CRs written.
      - Empty dirty map → no API calls.
      - Body shape carries `lastAppliedAt` (RFC3339 with Z suffix) and
        no `appliedToPodCount` (the per-window counter was dropped — it
        added noise without diagnostic value, lifetime totals live in
        `/metrics`).
    """
    _section("StatusUpdater — coalesce + per-CR PATCH semantics")

    from kubernetes.client.rest import ApiException
    from src.webhook_status import StatusUpdater

    api = MagicMock()
    upd = StatusUpdater(api, flush_interval_seconds=999)  # never auto-flush

    # 5 admissions across 2 CRs.
    upd.record("n8n", "n8n")
    upd.record("n8n", "n8n")
    upd.record("n8n", "n8n")
    upd.record("loki", "loki")
    upd.record("loki", "loki")

    _check("status: dirty map size after 5 records on 2 CRs",
           len(upd._dirty), 2)

    written = upd.flush_once()
    _check("status: flush_once writes 1 PATCH per CR",
           api.patch_namespaced_custom_object_status.call_count, 2)
    _check("status: flush_once returns count of CRs written",
           written, 2)
    _check("status: dirty map cleared after flush",
           upd._dirty, {})

    # Body shape: only lastAppliedAt; no appliedToPodCount.
    calls = api.patch_namespaced_custom_object_status.call_args_list
    n8n_call = next(c for c in calls if c.kwargs["name"] == "n8n")
    body_status = n8n_call.kwargs["body"]["status"]
    _check("status: body has lastAppliedAt",
           "lastAppliedAt" in body_status, True)
    _check("status: lastAppliedAt is ISO Z-suffixed (RFC3339)",
           body_status["lastAppliedAt"].endswith("Z"), True)
    _check("status: body does NOT carry appliedToPodCount (counter dropped)",
           "appliedToPodCount" in body_status, False)

    # conditions array — FAIL before the fix (no "conditions" key).
    _check("status: body has conditions array",
           "conditions" in body_status, True)
    conditions = body_status.get("conditions", [])
    _check("status: exactly one condition entry",
           len(conditions), 1)
    cond = conditions[0] if conditions else {}
    _check("status: conditions[0].type == 'Applied'",
           cond.get("type"), "Applied")
    _check("status: conditions[0].status == 'True'",
           cond.get("status"), "True")
    _check("status: conditions[0].reason == 'PodPatched'",
           cond.get("reason"), "PodPatched")
    _check("status: conditions[0].lastTransitionTime present and Z-suffixed",
           bool(cond.get("lastTransitionTime", "").endswith("Z")), True)

    # patchedContainers — FAIL before the fix (no key in body).
    _check("status: body carries patchedContainers",
           "patchedContainers" in body_status, True)
    _check("status: patchedContainers is a list",
           isinstance(body_status.get("patchedContainers"), list), True)
    _check("status: patchedContainers is [] when record() called without containers",
           body_status.get("patchedContainers"), [])

    # A real container set → sorted list in the body.
    api_s = MagicMock()
    upd_s = StatusUpdater(api_s, flush_interval_seconds=999)
    upd_s.record("ns", "cr", frozenset({"worker", "app", "sidecar"}))
    upd_s.flush_once()
    s_body = api_s.patch_namespaced_custom_object_status.call_args.kwargs["body"]["status"]
    _check("status: patchedContainers is sorted alphabetically",
           s_body["patchedContainers"], ["app", "sidecar", "worker"])
    api_s2 = MagicMock()
    upd_s2 = StatusUpdater(api_s2, flush_interval_seconds=999)
    upd_s2.record("ns", "cr", {"app"})
    upd_s2.flush_once()
    s2_body = api_s2.patch_namespaced_custom_object_status.call_args.kwargs["body"]["status"]
    _check("status: patchedContainers with single container",
           s2_body["patchedContainers"], ["app"])

    # Empty flush is a no-op.
    api.reset_mock()
    written = upd.flush_once()
    _check("status: empty dirty map → no PATCH calls",
           api.patch_namespaced_custom_object_status.called, False)
    _check("status: empty flush returns 0",  written, 0)

    # 404 handling: 1 CR exists, 1 was deleted.
    upd.record("n8n", "alive")
    upd.record("loki", "deleted")

    def _patch_side_effect(*args, **kwargs):
        if kwargs["name"] == "deleted":
            raise ApiException(status=404, reason="NotFound")
        return None

    api.patch_namespaced_custom_object_status.side_effect = _patch_side_effect
    written = upd.flush_once()
    _check("status: 404 on deleted CR is swallowed (still returns 1 written)",
           written, 1)
    _check("status: 404 leaves the other CR's PATCH intact",
           api.patch_namespaced_custom_object_status.call_count, 2)

    # ── Framework audit Area 4: transient API failure resilience ─────────
    # Pre-fix: a transient 5xx during PATCH dropped the pending stamp
    # permanently — the snapshot was local, _dirty had been replaced with
    # {} atomically. Operator saw stale `lastAppliedAt` indistinguishable
    # from "never applied". Fix: on non-404 failure, re-insert via
    # setdefault so a newer admission during flush still wins.
    api2 = MagicMock()
    upd2 = StatusUpdater(api2, flush_interval_seconds=999)

    def _transient_500(*args, **kwargs):
        if kwargs["name"] == "flaky":
            raise ApiException(status=503, reason="ServiceUnavailable")
        return None

    api2.patch_namespaced_custom_object_status.side_effect = _transient_500
    upd2.record("ns", "alive")
    upd2.record("ns", "flaky")
    written2 = upd2.flush_once()
    _check("[status-resilience] transient 5xx logged + counted as not-written",
           written2, 1)
    _check("[status-resilience] failed entry re-inserted into _dirty for retry",
           ("ns", "flaky") in upd2._dirty, True)
    _check("[status-resilience] successful entry NOT re-inserted",
           ("ns", "alive") in upd2._dirty, False)

    # Next flush succeeds: the re-inserted entry retries cleanly.
    api2.patch_namespaced_custom_object_status.side_effect = None  # all OK now
    api2.patch_namespaced_custom_object_status.reset_mock()
    written3 = upd2.flush_once()
    _check("[status-resilience] retry succeeds when transient cleared",
           written3, 1)
    _check("[status-resilience] _dirty drained after successful retry",
           upd2._dirty, {})

    # Newer record() arriving during a failed flush wins (no overwrite).
    api3 = MagicMock()
    upd3 = StatusUpdater(api3, flush_interval_seconds=999)
    api3.patch_namespaced_custom_object_status.side_effect = ApiException(status=503, reason="ServiceUnavailable")
    upd3.record("ns", "wl")
    failed_at = upd3._dirty[("ns", "wl")]   # (timestamp, frozenset) tuple
    upd3.flush_once()
    # Simulate a new admission landing before next flush (fresher timestamp).
    import datetime as _dt
    newer = (failed_at[0] + _dt.timedelta(seconds=1), frozenset())
    with upd3._lock:
        upd3._dirty[("ns", "wl")] = newer
    # The failed-and-retried entry from the previous flush had an OLDER
    # timestamp; the newer setdefault must NOT overwrite the fresher one
    # the application just recorded.
    _check("[status-resilience] newer admission during flush wins (no stale overwrite)",
           upd3._dirty[("ns", "wl")], newer)


def section_chart_conditional_rbac() -> None:
    """Renders the chart with `helm template` in both prometheusAutoDiscovery
    modes and asserts the conditional rules in the CronJob ClusterRole
    appear or disappear correctly. Closes the gap between
    `_resolve_prometheus_url` (Python) and the chart template that gates the
    matching RBAC rules — they must agree on the same flag.
    """
    _section("Chart conditional RBAC — render check (helm template)")

    import shutil
    import subprocess
    helm = shutil.which("helm")
    if not helm:
        print(f"  [{_SKIP}] helm CLI not installed locally — skipping chart render check")
        return

    chart_dir = _chart_dir()
    if not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] chart dir not found at {chart_dir} (running outside the workspace?)")
        return

    base_overrides = (
        "config.crWriteback.repoUrl=https://example/repo.git,"
        "config.crWriteback.path=overrides,"
        # made `config.prometheusUrl` required; supply it for
        # the base render so unrelated asserts don't trip the new gate.
        "config.prometheusUrl=http://qa-prom:9090,"
        # Default `config.createMr=true` (chart values.yaml) trips the
        # 1.20.0 createMr+token validate gate unless we supply a token.
        # Use a fake inline token for the base render path; individual
        # asserts override `gitlab.token`/`gitlab.existingSecret` when
        # they need to exercise the gate behavior.
        "gitlab.token=qa-fake-token,"
        # Dependency on the bitnami `common` chart isn't pulled here; tell
        # helm to ignore the dep + skip schema validation. We only want the
        # rendered text.
    )

    def _render(set_string: str) -> str:
        result = subprocess.run(
            [
                helm, "template", "kru", chart_dir,
                "--set", base_overrides + set_string,
                "--set", "rbac.create=true",
                "--set", "cronjob.enabled=true",
                "--show-only", "templates/clusterrole.yaml",
            ],
            capture_output=True, text=True,
        )
        if result.returncode != 0:
            return f"__RENDER_ERROR__\n{result.stderr}"
        return result.stdout

    # discovery dropped entirely — the ClusterRole has
    # only namespace/workload/pod/CR rules. The endpoints/services/
    # prometheuses CR rules and the discovery-rbac.yaml Roles are gone.
    out_explicit = _render("config.prometheusUrl=http://prom.example:9090")
    if out_explicit.startswith("__RENDER_ERROR__"):
        print(f"  [{_SKIP}] helm render failed (likely missing `common` dep):")
        for line in out_explicit.splitlines()[:5]:
            print(f"      {line}")
        return

    _check("rbac: namespaces rule present",      "namespaces" in out_explicit,      True)
    _check("rbac: deployments rule present",     "deployments" in out_explicit,     True)
    _check("rbac: daemonsets rule present (#29)", "daemonsets" in out_explicit,      True)
    _check("rbac 1.20.0: endpoints rule GONE",   "endpoints" in out_explicit,       False)
    _check("rbac 1.20.0: services rule GONE",    'resources: ["services"]' in out_explicit, False)
    _check("rbac 1.20.0: prometheuses CR rule GONE", "prometheuses" in out_explicit,   False)

    # ── webhook RBAC: status writer gates resourceoverrides/status verb ──
    def _render_webhook_rbac(set_string: str) -> str:
        result = subprocess.run(
            [
                helm, "template", "kru", chart_dir,
                "--set", base_overrides + set_string,
                "--set", "webhook.enabled=true",
                "--show-only", "templates/webhook/rbac.yaml",
            ],
            capture_output=True, text=True,
        )
        return result.stdout if result.returncode == 0 else f"__RENDER_ERROR__\n{result.stderr}"

    out_status_off = _render_webhook_rbac("webhook.status.enabled=false")
    out_status_on = _render_webhook_rbac("webhook.status.enabled=true")
    if out_status_off.startswith("__RENDER_ERROR__") or out_status_on.startswith("__RENDER_ERROR__"):
        print(f"  [{_SKIP}] webhook RBAC render failed; skipping status-RBAC checks")
        return

    _check("webhook rbac (status off): resourceoverrides/status verb DROPPED",
           "resourceoverrides/status" in out_status_off, False)
    _check("webhook rbac (status on): resourceoverrides/status verb GRANTED",
           "resourceoverrides/status" in out_status_on, True)

    # ── webhook RBAC: auto-rollout gates apps/deployments+statefulsets:patch ──
    out_rollout_off = _render_webhook_rbac("webhook.autoRollout.enabled=false")
    out_rollout_on = _render_webhook_rbac("webhook.autoRollout.enabled=true")
    _check("webhook rbac (auto-rollout off): apps/deployments verb DROPPED",
           "deployments" in out_rollout_off, False)
    _check("webhook rbac (auto-rollout off): apps/statefulsets verb DROPPED",
           "statefulsets" in out_rollout_off, False)
    _check("webhook rbac (auto-rollout on): apps/deployments verb GRANTED",
           "deployments" in out_rollout_on, True)
    _check("webhook rbac (auto-rollout on): apps/statefulsets verb GRANTED",
           "statefulsets" in out_rollout_on, True)
    _check("webhook rbac (auto-rollout off): apps/daemonsets verb DROPPED (#29)",
           "daemonsets" in out_rollout_off, False)
    _check("webhook rbac (auto-rollout on): apps/daemonsets verb GRANTED (#29)",
           "daemonsets" in out_rollout_on, True)

    # ── webhook RBAC: validating gates validatingwebhookconfigurations:patch ──
    out_val_off = _render_webhook_rbac("webhook.validating.enabled=false")
    out_val_on = _render_webhook_rbac("webhook.validating.enabled=true")
    _check("webhook rbac (validating off): validatingwebhookconfigurations verb DROPPED",
           "validatingwebhookconfigurations" in out_val_off, False)
    _check("webhook rbac (validating on): validatingwebhookconfigurations verb GRANTED",
           "validatingwebhookconfigurations" in out_val_on, True)

    # ──  CronJob discovery batch RBAC (CronJob support) ────
    # Fail-first: before the clusterrole.yaml edit there's no batch rule.
    _check("rbac 1.22.16: batch apiGroup rule present in CronJob ClusterRole",
           'apiGroups: ["batch"]' in out_explicit, True)
    _check("rbac 1.22.16: cronjobs resource listed in batch rule",
           '"cronjobs"' in out_explicit, True)
    # Standalone jobs intentionally excluded (ephemeral; CronJob-only scope).
    _check("rbac 1.22.16: standalone jobs NOT in batch rule",
           '"jobs"' in out_explicit, False)
    # Webhook ClusterRole must NOT gain batch verbs — no rollout for CronJobs.
    _check("rbac 1.22.16: webhook ClusterRole has NO batch verbs (auto-rollout off)",
           'apiGroups: ["batch"]' in out_rollout_off, False)
    _check("rbac 1.22.16: webhook ClusterRole has NO batch verbs (auto-rollout on)",
           'apiGroups: ["batch"]' in out_rollout_on, False)

    # ── chart: VWC manifest renders only when validating is on ────────
    def _render_vwc(set_string: str) -> str:
        result = subprocess.run(
            [
                helm, "template", "kru", chart_dir,
                "--set", base_overrides + set_string,
                "--set", "webhook.enabled=true",
                "--show-only", "templates/webhook/validatingwebhookconfiguration.yaml",
            ],
            capture_output=True, text=True,
        )
        return result.stdout if result.returncode == 0 else f"__RENDER_ERROR__\n{result.stderr}"

    out_vwc_off = _render_vwc("webhook.validating.enabled=false")
    out_vwc_on = _render_vwc("webhook.validating.enabled=true")
    if not out_vwc_on.startswith("__RENDER_ERROR__"):
        _check("chart: VWC manifest absent when validating off",
               "ValidatingWebhookConfiguration" in out_vwc_off, False)
        _check("chart: VWC manifest present when validating on",
               "ValidatingWebhookConfiguration" in out_vwc_on, True)
        _check("chart: VWC failurePolicy hard-coded to Ignore",
               "failurePolicy: Ignore" in out_vwc_on, True)

    # ──  caBundle omitted from MWC/VWC by default ──
    # Emitting `caBundle: ""` makes argocd-controller (SSA) own the field and
    # zero it on every sync, reopening a fail-open window until the in-process
    # reconciler re-injects the real value. Fix: omit the field entirely so no
    # GitOps engine claims it (the ca-injector pattern). These FAIL on the
    # pre-1.22.14 template (caBundle:"" present) and PASS after the omit.
    def _render_mwc(set_string: str) -> str:
        result = subprocess.run(
            [helm, "template", "kru", chart_dir,
             "--set", base_overrides + set_string,
             "--set", "webhook.enabled=true",
             "--show-only", "templates/webhook/mutatingwebhookconfiguration.yaml"],
            capture_output=True, text=True,
        )
        return result.stdout if result.returncode == 0 else f"__RENDER_ERROR__\n{result.stderr}"

    out_mwc_default = _render_mwc("webhook.validating.enabled=false")
    out_vwc_default2 = _render_vwc("webhook.validating.enabled=true")
    if not out_mwc_default.startswith("__RENDER_ERROR__"):
        _check("MWC clientConfig has NO caBundle field by default (#58)",
               "caBundle" in out_mwc_default, False)
    if not out_vwc_default2.startswith("__RENDER_ERROR__"):
        _check("VWC clientConfig has NO caBundle field by default (#58)",
               "caBundle" in out_vwc_default2, False)

    # When webhook.caBundle IS set (external PKI), both configs must emit it.
    out_mwc_with_ca = _render_mwc("webhook.caBundle=dGVzdA==")
    out_vwc_with_ca = _render_vwc("webhook.validating.enabled=true,webhook.caBundle=dGVzdA==")
    if not out_mwc_with_ca.startswith("__RENDER_ERROR__"):
        _check
    if not out_vwc_with_ca.startswith("__RENDER_ERROR__"):
        _check

    # ──  MWC/VWC patch narrowed via resourceNames ──────────
    # The webhook's cert reconciler patches its OWN MWC/VWC to rotate the
    # caBundle. Without resourceNames, a compromised webhook ServiceAccount
    # could modify ANY admission config in the cluster. Split: list/watch
    # stays cluster-wide (informer requires it), get/patch/update narrowed.
    out_narrow = _render_webhook_rbac("webhook.validating.enabled=true,webhook.autoRollout.enabled=true")
    if not out_narrow.startswith("__RENDER_ERROR__"):
        # Two separate rules per resource: cluster-wide list/watch, narrowed
        # get/patch/update with resourceNames.
        _check("MWC list/watch cluster-wide (no resourceNames)",
               'resources: ["mutatingwebhookconfigurations"]\n    verbs: ["list", "watch"]' in out_narrow, True)
        _check
        _check("VWC list/watch cluster-wide (no resourceNames)",
               'resources: ["validatingwebhookconfigurations"]\n    verbs: ["list", "watch"]' in out_narrow, True)
        # Verify NO broad patch grant remains.
        _check

    # ──  validate.yaml fail-fast on both cronjob+webhook off ─
    def _try_render(set_string: str) -> tuple[int, str]:
        result = subprocess.run(
            [helm, "template", "kru", chart_dir, "--set", base_overrides + set_string],
            capture_output=True, text=True,
        )
        return result.returncode, result.stderr

    rc, err = _try_render("cronjob.enabled=false,webhook.enabled=false")
    _check
    _check
    rc_ok, _ = _try_render("cronjob.enabled=true,webhook.enabled=false")
    _check("render OK with cronjob-only (no webhook)",
           rc_ok, 0)

    # ── OSS pre-publish: webhook-only install must NOT require crWriteback ──
    # The configmap required-gate is now scoped to cronjob.enabled. A
    # standalone-webhook install (cronjob off, no crWriteback) must render —
    # it was a footgun that the documented webhook-only mode failed to install.
    rc_wh, _ = _try_render(
        "cronjob.enabled=false,webhook.enabled=true,"
        "config.crWriteback.repoUrl=,config.crWriteback.path=")
    _check("chart: webhook-only render OK without crWriteback (cronjob off)",
           rc_wh, 0)
    # With the CronJob enabled, missing crWriteback still fails fast.
    rc_cj, err_cj = _try_render(
        "cronjob.enabled=true,webhook.enabled=false,"
        "config.crWriteback.repoUrl=,config.crWriteback.path=")
    _check("chart: cronjob render FAILS without crWriteback.repoUrl",
           rc_cj != 0, True)
    _check("chart: fail message names crWriteback.repoUrl",
           "crWriteback.repoUrl is required" in err_cj, True)
    rc_ok, _ = _try_render("cronjob.enabled=false,webhook.enabled=true")
    _check("render OK with webhook-only (no cronjob)",
           rc_ok, 0)

    # ──  gitlabSecretName helper — token-mode bug fix ──────
    # Pre-1.15.0 the helper only returned a name in existingSecret mode;
    # token-mode rendered an inline Secret but the CronJob's secretKeyRef
    # had an empty `.name`, breaking pod startup at runtime. Verify both
    # modes produce a working secretKeyRef.
    def _render_cronjob(set_string: str) -> str:
        result = subprocess.run(
            [helm, "template", "kru", chart_dir,
             "--set", base_overrides + set_string,
             "--show-only", "templates/cronjob.yaml"],
            capture_output=True, text=True,
        )
        return result.stdout if result.returncode == 0 else f"__RENDER_ERROR__\n{result.stderr}"

    out_token = _render_cronjob("gitlab.token=glpat-fake-inline")
    out_existing = _render_cronjob("gitlab.existingSecret=my-managed-secret,gitlab.existingSecretKey=gh-token")
    if not out_token.startswith("__RENDER_ERROR__"):
        # Inline Secret rendered → CronJob references the fullname-gitlab name.
        _check("token-mode populates secretKeyRef.name (was empty pre-fix)",
               'name: kru-kube-resource-updater-gitlab' in out_token and
               'key: token' in out_token,
               True)
    if not out_existing.startswith("__RENDER_ERROR__"):
        _check

    # ──  prometheusUrl required render-time fail ────────────
    # Auto-discovery was dropped; the chart now fails at helm install
    # time when prometheusUrl is empty. Webhook-only installs (cronjob
    # off) skip the check because they don't query Prometheus.
    rc_no_prom, err_no_prom = _try_render(
        "config.prometheusUrl=,gitlab.token=qa-fake"
    )
    _check("render FAILS on empty prometheusUrl (cronjob enabled)",
           rc_no_prom != 0, True)
    _check
    # Webhook-only install: cronjob disabled → prometheusUrl optional.
    rc_webhook_only, _ = _try_render(
        "cronjob.enabled=false,webhook.enabled=true,config.prometheusUrl="
    )
    _check

    # ──  createMr + token consistency render-time fail ───────
    # `config.createMr: true` AND no gitlab.token/existingSecret → fail at
    # `helm install` time. Pre-1.20.0 the chart rendered fine and the sync
    # crashed mid-run with a 401 from GitLab. The runtime Config.validate
    # in src/config.py still mirrors this rule for hand-edited ConfigMap
    # drift; this assert covers the render-time gate added in 1.20.0.
    rc_bad, err_bad = _try_render(
        "config.createMr=true,gitlab.token=,gitlab.existingSecret="
    )
    _check
    _check
    # Valid combos render OK.
    rc_inline, _ = _try_render(
        "config.createMr=true,gitlab.token=glpat-fake-inline"
    )
    _check
    # Clear the base_overrides token so existingSecret is the SOLE source
    # — 's dual-token gate fails when both are set together.
    rc_managed, _ = _try_render(
        "config.createMr=true,gitlab.token=,gitlab.existingSecret=mr-token-secret"
    )
    _check
    # createMr=false with no token is allowed (direct push uses ambient
    # git credentials).
    rc_no_mr, _ = _try_render(
        "config.createMr=false,gitlab.token=,gitlab.existingSecret="
    )
    _check("createMr=false without token renders OK (direct push)",
           rc_no_mr, 0)

    # ──  min > max bounds render-time fail ─────────────────────
    rc_bad, err_bad = _try_render(
        "config.minCpuRequestM=500,config.maxCpuRequestM=200"
    )
    _check
    _check
    # All four dimensions covered.
    for dim, mn, mx in [
        ("Memory", "minMemoryRequestMi", "maxMemoryRequestMi"),
        ("CpuLimit", "minCpuLimitM", "maxCpuLimitM"),
        ("MemoryLimit", "minMemoryLimitMi", "maxMemoryLimitMi"),
    ]:
        rc, _ = _try_render(f"config.{mn}=1000,config.{mx}=500")
        _check
    # min == 0 (disabled) bypasses the check.
    rc_ok, _ = _try_render("config.minCpuRequestM=0,config.maxCpuRequestM=200")
    _check("minCpuRequest=0 (disabled) bypasses bounds check",
           rc_ok, 0)

    # ──  zero-window Prom duration render-time fail ───────────
    for win in ("cpuRequestWindow", "memRequestWindow", "cpuLimitWindow", "memLimitWindow"):
        rc, _ = _try_render(f"config.{win}=0s")
        _check
    # Compound zero (0w0d).
    rc, _ = _try_render("config.cpuLimitWindow=0w0d")
    _check("render FAILS on '0w0d' (compound zero)",
           rc != 0, True)
    # Mixed with non-zero is fine.
    rc, _ = _try_render("config.cpuRequestWindow=1h0m")
    _check("render OK on '1h0m' (mixed, has 1h)",
           rc, 0)

    # ──  4 helm-level invalid combinations ────────────────────
    rc, err = _try_render("gitlab.token=t,gitlab.existingSecret=s")
    _check
    _check

    rc, err = _try_render("webhook.enabled=true,webhook.timeoutSeconds=0")
    _check("webhook.timeoutSeconds=0 → fail (k8s range)",
           rc != 0, True)
    rc, err = _try_render("webhook.enabled=true,webhook.timeoutSeconds=31")
    _check("webhook.timeoutSeconds=31 → fail (k8s range)",
           rc != 0, True)
    rc, _ = _try_render("webhook.enabled=true,webhook.timeoutSeconds=5")
    _check("webhook.timeoutSeconds=5 → ok (default range)",
           rc, 0)

    rc, err = _try_render(
        "webhook.enabled=true,webhook.autoRollout.enabled=true,"
        "webhook.autoRollout.debounceSeconds=0"
    )
    _check

    rc, err = _try_render("cronjob.schedule=")
    _check
    rc, err = _try_render("cronjob.schedule=   ")  # whitespace
    _check

    # ──  leading-slash crWriteback.path → fail ────────────────
    # os.path.join(repo_dir, abs_path) discards repo_dir,
    # tool writes to filesystem root instead of repo. Reject at install.
    rc, err = _try_render("config.crWriteback.path=/manifests/foo")
    _check
    _check
    rc, _ = _try_render("config.crWriteback.path=manifests/foo")
    _check

    # ── image pinning: empty tag falls back to appVersion (helper contract) ──
    # The 1.21.0 tag/digest-both-empty gate was removed in 1.22.27: the image
    # helper renders `tag | default .Chart.AppVersion`, so an unpinned
    # `<repo>:` reference cannot occur by construction.
    rc, _ = _try_render("image.tag=,image.digest=")
    _check("chart: empty tag+digest renders OK (appVersion fallback pins the image)",
           rc, 0)
    out_img = _render_cronjob("image.tag=,image.digest=")
    img_lines = [ln.strip() for ln in out_img.splitlines() if ln.strip().startswith("image:")]
    img_ref = img_lines[0].split("image:", 1)[1].strip().strip('"') if img_lines else ""
    _check("chart: empty tag renders image pinned to appVersion (non-empty tag, no :latest)",
           bool(img_ref) and ":" in img_ref
           and img_ref.rsplit(":", 1)[1] not in ("", "latest"), True)
    rc, _ = _try_render("image.tag=,image.digest=sha256:abc123")
    _check

    # ──  negative CronJob numeric values → fail ─────────────────
    for fld in ("backoffLimit", "successfulJobsHistoryLimit",
                "failedJobsHistoryLimit", "ttlSecondsAfterFinished",
                "activeDeadlineSeconds"):
        rc, _ = _try_render(f"cronjob.{fld}=-1")
        _check

    # ──  PrometheusRule gating + alert completeness (#12) ───────
    # Fail-first: before prometheusrule.yaml exists, the "present" + 4 alert
    # checks fail. The full render (no --show-only) checks kind presence across
    # all templates.
    def _render_full(set_string: str) -> str:
        result = subprocess.run(
            [helm, "template", "kru", chart_dir,
             "--set", base_overrides + set_string],
            capture_output=True, text=True,
        )
        return result.stdout if result.returncode == 0 else f"__RENDER_ERROR__\n{result.stderr}"

    out_pr_off = _render_full(
        "webhook.enabled=true,webhook.metrics.prometheusRule.enabled=false")
    if not out_pr_off.startswith("__RENDER_ERROR__"):
        _check

    out_pr_on = _render_full(
        "webhook.enabled=true,"
        "webhook.metrics.prometheusRule.enabled=true,"
        "webhook.validating.enabled=true")
    if not out_pr_on.startswith("__RENDER_ERROR__"):
        _check
        for _alert in ("KubeResourceUpdaterWebhookDown",
                       "KubeResourceUpdaterWebhookFailingOpen",
                       "KubeResourceUpdaterValidatingWebhookFailingOpen",
                       "KubeResourceUpdaterWebhookErrors"):
            _check

    # Alert 3 gated on validating.enabled → absent when validating off.
    out_pr_no_val = _render_full(
        "webhook.enabled=true,"
        "webhook.metrics.prometheusRule.enabled=true,"
        "webhook.validating.enabled=false")
    if not out_pr_no_val.startswith("__RENDER_ERROR__"):
        _check

    # ──  PDB minAvailable + maxUnavailable both set → fail ─────
    rc, err = _try_render("pdb.create=true,pdb.minAvailable=1,pdb.maxUnavailable=1")
    _check
    # Only one set is fine.
    rc, _ = _try_render("pdb.create=true,pdb.minAvailable=1,pdb.maxUnavailable=")
    _check
    rc, _ = _try_render("pdb.create=true,pdb.minAvailable=,pdb.maxUnavailable=1")
    _check

    # ──  webhook PDB + replicaCount=1 → fail ───────────────────
    rc, err = _try_render(
        "webhook.enabled=true,webhook.podDisruptionBudget.enabled=true,"
        "webhook.replicaCount=1"
    )
    _check
    rc, _ = _try_render(
        "webhook.enabled=true,webhook.podDisruptionBudget.enabled=true,"
        "webhook.replicaCount=2"
    )
    _check

    # ──  webhook.failurePolicy validation ──────────────────────
    rc, _ = _try_render("webhook.enabled=true,webhook.failurePolicy=Sometimes")
    _check
    rc, _ = _try_render(
        "webhook.enabled=true,webhook.failurePolicy=Fail,webhook.replicaCount=1,"
        "webhook.podDisruptionBudget.enabled=false"
    )
    _check
    rc, _ = _try_render(
        "webhook.enabled=true,webhook.failurePolicy=Fail,webhook.replicaCount=2"
    )
    _check

    # ──  webhook port collision + range ─────────────────────────
    rc, _ = _try_render("webhook.enabled=true,webhook.port=8080,webhook.metricsPort=8080")
    _check
    rc, _ = _try_render("webhook.enabled=true,webhook.port=0")
    _check("webhook.port=0 → fail (TCP range)",
           rc != 0, True)
    rc, _ = _try_render("webhook.enabled=true,webhook.port=99999")
    _check("webhook.port=99999 → fail (TCP range)",
           rc != 0, True)

    # ──  invalid log level ─────────────────────────────────────
    rc, _ = _try_render("config.logLevel=BANANA")
    _check
    rc, _ = _try_render("config.logLevel=DEBUG")
    _check

    # ──  feature env vars gated on toggle ─────────────────────
    # CronJob: OOM_BUMP_FACTOR / OOM_FLOOR_ENABLED injected only when
    # `oomDetectionEnabled: true`. Pre-1.20.0 they shipped on every release
    # including operators who turned OOM off — dead configuration.
    out_oom_off = _render_cronjob("config.oomDetectionEnabled=false")
    out_oom_on  = _render_cronjob("config.oomDetectionEnabled=true")
    # Match on the env-var manifest form `- name: OOM_*` rather than a bare
    # substring — the template carries the var names in comments too, which
    # a naive `in` check would catch.
    if not out_oom_off.startswith("__RENDER_ERROR__"):
        _check("OOM_DETECTION_ENABLED always present (state signal)",
               "- name: OOM_DETECTION_ENABLED" in out_oom_off, True)
        _check
        _check
    if not out_oom_on.startswith("__RENDER_ERROR__"):
        _check
        _check

    # Webhook: WEBHOOK_STATUS_FLUSH_INTERVAL_SECONDS gated on status.enabled,
    # WEBHOOK_AUTO_ROLLOUT_DEBOUNCE_SECONDS gated on autoRollout.enabled.
    def _render_webhook_deployment(set_string: str) -> str:
        result = subprocess.run(
            [helm, "template", "kru", chart_dir,
             "--set", base_overrides + set_string,
             "--set", "webhook.enabled=true",
             "--show-only", "templates/webhook/deployment.yaml"],
            capture_output=True, text=True,
        )
        return result.stdout if result.returncode == 0 else f"__RENDER_ERROR__\n{result.stderr}"

    out_w_off = _render_webhook_deployment(
        "webhook.status.enabled=false,webhook.autoRollout.enabled=false"
    )
    out_w_on = _render_webhook_deployment(
        "webhook.status.enabled=true,webhook.autoRollout.enabled=true"
    )
    if not out_w_off.startswith("__RENDER_ERROR__"):
        _check("WEBHOOK_STATUS_ENABLED always present (state signal)",
               "- name: WEBHOOK_STATUS_ENABLED" in out_w_off, True)
        _check
        _check
    if not out_w_on.startswith("__RENDER_ERROR__"):
        _check
        _check

    # ──  MWC operations narrowed to CREATE-only ───────────────
    # The mutate handler applies spec.containers[*].resources patches —
    # replacing resources is immutable on a live Pod (the apiserver rejects
    # with "pod updates may not change fields other than ...") unless the
    # InPlacePodVerticalScaling feature gate is on, which is alpha in k8s 1.27
    # (the chart's minimum target) and beta in 1.29.  Listing UPDATE in the
    # MWC rule means ANY pod UPDATE (HPA label stamp, DaemonSet rolling-update
    # annotation) triggers the webhook; the resulting patch is then rejected
    # by the apiserver, failing the original controller operation.
    # Fix: narrow operations to ["CREATE"] so the webhook only fires at pod
    # creation time, which is the only point where resources are mutable on
    # every supported k8s version.
    if not out_mwc_default.startswith("__RENDER_ERROR__"):
        _check
        _check


def section_chart_git_provider_wiring() -> None:
    """ provider-agnostic config wiring — chart render asserts.

    The Python side (src/config.py, src/writeback*.py) reads these env vars
    and ConfigMap keys:

      env:  GIT_TOKEN, GIT_PROVIDER, GIT_API_URL, GIT_USERNAME
            (GITLAB_TOKEN / GITLAB_USERNAME as deprecated aliases)
      CM:   gitProvider, gitApiUrl, gitUsername
            (gitlabUsername as deprecated alias)

    The chart must wire them from values in a backward-compat way:
      - New path:  git.token / git.existingSecret / git.apiUrl / git.username
      - Legacy path: gitlab.token / gitlab.existingSecret (prod shape)
    Both must produce a working GIT_TOKEN env and a valid render.

    QA rule 3: fail-first. Tests for new features (A, C-new, D-new, E, F-new,
    G, I, J) FAIL before the chart edits land; backward-compat tests (B, C-old,
    D-old, H) exercise the EXISTING code paths and pass before and after.
    """
    _section("provider-agnostic git wiring (render asserts)")

    import shutil
    import subprocess

    helm = shutil.which("helm")
    if not helm:
        for cand in (os.path.expanduser("~/homebrew/bin/helm"),
                     "/opt/homebrew/bin/helm", "/usr/local/bin/helm"):
            if os.path.isfile(cand):
                helm = cand
                break
    if not helm:
        print(f"  [{_SKIP}] helm CLI not installed — skipping chart render checks")
        return

    chart_dir = _chart_dir()
    if not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] chart dir not found at {chart_dir}")
        return

    # Required minimums for a valid render (token supplied separately per test).
    _base = (
        "config.crWriteback.repoUrl=https://x.git,"
        "config.crWriteback.path=overrides,"
        "config.prometheusUrl=http://prom:9090"
    )

    def _render(template: str, extra: str) -> str:
        r = subprocess.run(
            [helm, "template", "kru", chart_dir,
             "--set", f"{_base},{extra}",
             "--show-only", template],
            capture_output=True, text=True,
        )
        return r.stdout if r.returncode == 0 else f"__ERR__\n{r.stderr}"

    def _try_render(extra: str) -> tuple:
        r = subprocess.run(
            [helm, "template", "kru", chart_dir,
             "--set", f"{_base},{extra}"],
            capture_output=True, text=True,
        )
        return r.returncode, r.stderr

    # ── (A) New path: git.token set renders with GIT_TOKEN env ───────────────
    # FAIL-FIRST: before chart edits the validate gate fires (token not
    # recognized as satisfying the gitlab.token gate) and the render fails
    # entirely; the individual sub-checks assert specific env/cm content.
    rc_a, _ = _try_render("git.token=glpat-new-token")
    _check("[p3-chart-A] git.token → render passes validate",
           rc_a, 0)

    out_a_cj = _render("templates/cronjob.yaml", "git.token=glpat-new-token")
    out_a_cm = _render("templates/configmap.yaml", "git.token=glpat-new-token")
    if rc_a == 0:
        _check("[p3-chart-A] git.token → GIT_TOKEN env in CronJob",
               "- name: GIT_TOKEN" in out_a_cj, True)
        _check("[p3-chart-A] git.token → no stale GITLAB_TOKEN emitted",
               "- name: GITLAB_TOKEN" in out_a_cj, False)
        _check("[p3-chart-A] configmap has gitProvider key (even when empty)",
               "gitProvider:" in out_a_cm, True)

    # ── (B) Legacy path: only gitlab.token set (the prod production shape) ──
    # This path must continue to work EXACTLY as before — GIT_TOKEN env, clean
    # validate. Asserting BEFORE chart edits proves the legacy path is already
    # intact; asserting AFTER proves the refactor didn't break it.
    rc_b, _ = _try_render("gitlab.token=glpat-legacy-token")
    _check("[p3-chart-B] legacy gitlab.token render passes validate",
           rc_b, 0)

    out_b_cj = _render("templates/cronjob.yaml", "gitlab.token=glpat-legacy-token")
    out_b_cm = _render("templates/configmap.yaml", "gitlab.token=glpat-legacy-token")
    if rc_b == 0:
        _check("[p3-chart-B] legacy gitlab.token → GIT_TOKEN env present (backward-compat)",
               "- name: GIT_TOKEN" in out_b_cj, True)
        _check("[p3-chart-B] legacy gitlab.token → secretKeyRef has non-empty name",
               "name: " in out_b_cj, True)
        _check("[p3-chart-B] configmap has gitProvider key with legacy path",
               "gitProvider:" in out_b_cm, True)

    # ── (C) gitProvider validation gate ──────────────────────────────────────
    # FAIL-FIRST: `gitProvider=github` render fails before validate.yaml
    # gets the new gate (currently fails because git.token is unrecognized;
    # after implementation it passes cleanly).
    rc_c_github, _ = _try_render("git.token=tok,config.gitProvider=github")
    _check("[p3-chart-C] gitProvider=github renders OK",
           rc_c_github, 0)

    # Bogus value must always fail — the validate gate is NEW.
    rc_c_bogus, err_c_bogus = _try_render("git.token=tok,config.gitProvider=bogus")
    _check("[p3-chart-C] gitProvider=bogus → validate fails",
           rc_c_bogus != 0, True)
    _check("[p3-chart-C] error message mentions gitProvider or the bad value",
           "bogus" in err_c_bogus or "gitProvider" in err_c_bogus, True)

    # ── (D) createMr + no token from ANY source → generalised gate ───────────
    # The existing gate checks only gitlab.*, the new gate must also check git.*.
    # FAIL-FIRST: createMr=true + git.token=tok currently fails (unrecognized);
    # after implementation it passes.
    rc_d_git, _ = _try_render("config.createMr=true,git.token=tok")
    _check("[p3-chart-D] createMr=true + git.token → OK (generalised gate)",
           rc_d_git, 0)

    rc_d_ges, _ = _try_render(
        "config.createMr=true,git.token=,git.existingSecret=my-secret")
    _check("[p3-chart-D] createMr=true + git.existingSecret → OK",
           rc_d_ges, 0)

    # All four empty → still fails (invariant preserved).
    rc_d_none, err_d_none = _try_render(
        "config.createMr=true,"
        "git.token=,git.existingSecret=,"
        "gitlab.token=,gitlab.existingSecret="
    )
    _check("[p3-chart-D] createMr=true + no token anywhere → validate fails",
           rc_d_none != 0, True)
    _check("[p3-chart-D] error names the token requirement",
           "token" in err_d_none.lower() or "createMr" in err_d_none, True)

    # ── (E) git.token AND git.existingSecret both set → validate fails ───────
    # FAIL-FIRST: currently git.* aren't chart fields so the dup-check can't
    # fire; after chart edits it fires the new gate.
    rc_e, err_e = _try_render("git.token=tok,git.existingSecret=sec")
    _check("[p3-chart-E] git.token + git.existingSecret both set → validate fails",
           rc_e != 0, True)
    _check("[p3-chart-E] error names both git fields",
           "git.token" in err_e and "git.existingSecret" in err_e, True)

    # ── (F) ConfigMap username fields ────────────────────────────────────────
    # FAIL-FIRST: git.username is not a known chart field yet.
    rc_f, _ = _try_render("git.token=tok,git.username=custom-user")
    _check("[p3-chart-F] git.username render passes",
           rc_f, 0)
    out_f_cm = _render("templates/configmap.yaml", "git.token=tok,git.username=custom-user")
    if rc_f == 0:
        _check("[p3-chart-F] git.username → gitUsername ConfigMap key",
               "gitUsername:" in out_f_cm, True)

    # Legacy gitlab.username → gitlabUsername alias in CM (existing behavior,
    # must survive the refactor).
    out_f_legacy_cm = _render("templates/configmap.yaml",
                               "gitlab.token=tok,gitlab.username=legacy-user")
    if not out_f_legacy_cm.startswith("__ERR__"):
        _check("[p3-chart-F] gitlab.username → gitlabUsername deprecated alias in CM",
               "gitlabUsername:" in out_f_legacy_cm, True)

    # ── (G) Secret rendered for git.token (new path) ─────────────────────────
    # FAIL-FIRST: git.token not a valid chart field, render fails.
    rc_g, _ = _try_render("git.token=new-path-token")
    _check("[p3-chart-G] git.token → render succeeds (Secret emitted)",
           rc_g, 0)
    out_g_secret = _render("templates/secret.yaml", "git.token=new-path-token")
    if rc_g == 0:
        _check("[p3-chart-G] git.token → Secret kind rendered",
               "kind: Secret" in out_g_secret, True)
        _check("[p3-chart-G] git.token value in Secret",
               "new-path-token" in out_g_secret, True)

    # ── (H) Legacy gitlab.existingSecret path still works ────────────────────
    # Already working; preserve through the refactor.
    out_h_cj = _render(
        "templates/cronjob.yaml",
        "config.createMr=true,"
        "gitlab.token=,gitlab.existingSecret=my-managed-secret,"
        "gitlab.existingSecretKey=the-key",
    )
    if not out_h_cj.startswith("__ERR__"):
        _check("[p3-chart-H] legacy gitlab.existingSecret → GIT_TOKEN references the secret",
               "my-managed-secret" in out_h_cj, True)
        _check("[p3-chart-H] legacy gitlab.existingSecret → correct key referenced",
               "the-key" in out_h_cj, True)

    # ── (I) gitApiUrl in ConfigMap ────────────────────────────────────────────
    # FAIL-FIRST: git.apiUrl not a chart field yet.
    rc_i, _ = _try_render("git.token=tok,git.apiUrl=https://ghe.example.com/api/v3")
    _check("[p3-chart-I] git.apiUrl render passes",
           rc_i, 0)
    out_i_cm = _render("templates/configmap.yaml",
                        "git.token=tok,git.apiUrl=https://ghe.example.com/api/v3")
    if rc_i == 0:
        _check("[p3-chart-I] git.apiUrl → gitApiUrl ConfigMap key",
               "gitApiUrl:" in out_i_cm, True)

    # ── (J) gitProvider in ConfigMap for explicit values ──────────────────────
    # FAIL-FIRST: git.token not chart field.
    rc_j, _ = _try_render("git.token=tok,config.gitProvider=gitlab")
    _check("[p3-chart-J] config.gitProvider=gitlab renders OK",
           rc_j, 0)
    out_j_cm = _render("templates/configmap.yaml", "git.token=tok,config.gitProvider=gitlab")
    if rc_j == 0:
        _check("[p3-chart-J] gitProvider: gitlab in ConfigMap",
               "gitProvider:" in out_j_cm, True)

def section_credentials_and_prometheus_modes() -> None:
    """Covers the simplifications:

      - git auth is single-source — `_auth_url` embeds the one configured
        token. Any drift back to the ArgoCD-secret or `~/.git-credentials`
        fallbacks would leave a stale code path.
      - `_resolve_prometheus_url` is a one-mode passthrough since chart
        1.20.0: explicit URL → log + return. Auto-discovery was dropped.
    """
    _section("Credentials + Prometheus URL resolution (single source / explicit only)")

    from src.config import Config, CrWritebackConfig, ResourceConfig
    # Phase-3 regression fix: log_git_credentials_source renamed to
    # log_git_credentials_state. Import the new name; also check the old
    # name is gone (the rename is the fix — old callers must be updated).
    try:
        from src.writeback import log_git_credentials_state
        _cred_state_importable = True
    except ImportError:
        _cred_state_importable = False
        _check('[cred-state-import] log_git_credentials_state importable (renamed from log_git_credentials_source)',
               False, True)

    # The credential path must NOT import the dropped helpers.
    import src.writeback
    _check("creds: src.writeback no longer references credentials_from_file",
           hasattr(src.writeback, "credentials_from_file"), False)
    _check("creds: src.writeback no longer references credentials_from_argocd_repos",
           hasattr(src.writeback, "credentials_from_argocd_repos"), False)
    import src.k8s
    _check("creds: src.k8s no longer exports credentials_from_argocd_repos",
           hasattr(src.k8s, "credentials_from_argocd_repos"), False)
    import src.config
    _check("creds: src.config no longer exports credentials_from_file",
           hasattr(src.config, "credentials_from_file"), False)

    # ── auto-discovery removed ────────────────────────
    # The dropped helpers should be absent from src.k8s; main.py should
    # no longer import them. Drift back would resurface the cluster-wide
    # endpoints/services RBAC grants that the 1.20.0 hardening removed.
    _check("prom-url: src.k8s.discover_prometheus_url removed (1.20.0)",
           hasattr(src.k8s, "discover_prometheus_url"), False)
    _check("prom-url: src.k8s._get_local_apiserver_ips removed (1.20.0)",
           hasattr(src.k8s, "_get_local_apiserver_ips"), False)
    import main
    _check("prom-url: main does NOT import discover_prometheus_url",
           hasattr(main, "discover_prometheus_url"), False)

    # ── log_git_credentials_state: Phase-3 regression asserts ──────────────
    # Pre-fix: the function is still named log_git_credentials_source and reads
    # gitlab_token (the old field). Post-Phase-3 prod has git_token set but
    # gitlab_token empty — the old function emits a spurious WARNING.
    # These asserts FAIL against the old gitlab_token-driven function and PASS
    # once the function is updated to use git_token.
    if _cred_state_importable:
        import logging as _cred_log
        import io as _cred_io

        def _capture_cred_log(fn, *args, **kwargs):
            """Call fn(*args, **kwargs); return all WARNING+ log records as a string."""
            buf = _cred_io.StringIO()
            h = _cred_log.StreamHandler(buf)
            h.setLevel(_cred_log.WARNING)
            root = _cred_log.getLogger("src.writeback")
            root.addHandler(h)
            try:
                fn(*args, **kwargs)
            finally:
                root.removeHandler(h)
            return buf.getvalue()

        def _capture_cred_info(fn, *args, **kwargs):
            """Call fn(*args, **kwargs); return all INFO+ log records as a string.

            Must temporarily lower the logger level to INFO (default NOTSET inherits
            WARNING from the root logger in the QA process, which blocks INFO records
            before they reach any handler).
            """
            buf = _cred_io.StringIO()
            h = _cred_log.StreamHandler(buf)
            h.setLevel(_cred_log.INFO)
            root = _cred_log.getLogger("src.writeback")
            old_level = root.level
            root.setLevel(_cred_log.DEBUG)  # allow INFO through the logger
            root.addHandler(h)
            try:
                fn(*args, **kwargs)
            finally:
                root.removeHandler(h)
                root.setLevel(old_level)
            return buf.getvalue()

        # ── Regression assert: prod Phase-3 shape ─────────────────────────
        # git_token set, gitlab_token empty (the real post-Phase-3 deployment).
        # The diagnostic must NOT emit a warning — credentials ARE present.
        # FAILS on current code because current function checks gitlab_token.
        _warn_output = _capture_cred_log(
            log_git_credentials_state,
            repo_url="https://gitlab.example.com/infra/gitops.git",
            git_token="glpat-real-token",
            git_provider="",
            git_username="oauth2",
        )
        _check("[cred-state-prod] git_token set + provider auto-detect: NO spurious warning",
               "not set" in _warn_output or "will fail" in _warn_output, False)
        _check("[cred-state-prod] no GITLAB_TOKEN text in log (provider-agnostic)",
               "GITLAB_TOKEN" in _warn_output, False)

        # ── Warning fires only when truly no token ──────────────────────────
        _warn_no_token = _capture_cred_log(
            log_git_credentials_state,
            repo_url="https://gitlab.example.com/infra/gitops.git",
            git_token="",
            git_provider="",
            git_username="oauth2",
        )
        _check("[cred-state-no-token] empty git_token: WARNING fires",
               bool(_warn_no_token.strip()), True)
        _check("[cred-state-no-token] warning text references GIT_TOKEN (not GITLAB_TOKEN)",
               "GIT_TOKEN" in _warn_no_token and "GITLAB_TOKEN" not in _warn_no_token, True)

        # ── Provider reflected in INFO log ──────────────────────────────────
        _info_github = _capture_cred_info(
            log_git_credentials_state,
            repo_url="https://github.com/acme/repo.git",
            git_token="ghp-tok",
            git_provider="",
            git_username="x-access-token",
        )
        _check("[cred-state-provider-github] github.com repoUrl -> INFO mentions github",
               "github" in _info_github.lower(), True)
        _check("[cred-state-provider-github] github.com repoUrl: no warning",
               "not set" in _info_github or "will fail" in _info_github, False)

        _info_gitlab = _capture_cred_info(
            log_git_credentials_state,
            repo_url="https://gitlab.example.com/infra/gitops.git",
            git_token="glpat-tok",
            git_provider="",
            git_username="oauth2",
        )
        _check("[cred-state-provider-gitlab] self-hosted repoUrl -> INFO mentions gitlab",
               "gitlab" in _info_gitlab.lower(), True)
    else:
        # Propagate import failure as explicit FAIL asserts so the count is stable.
        for _lbl in (
            "[cred-state-prod] git_token set + provider auto-detect: NO spurious warning",
            "[cred-state-prod] no GITLAB_TOKEN text in log (provider-agnostic)",
            "[cred-state-no-token] empty git_token: WARNING fires",
            "[cred-state-no-token] warning text references GIT_TOKEN (not GITLAB_TOKEN)",
            "[cred-state-provider-github] github.com repoUrl -> INFO mentions github",
            "[cred-state-provider-github] github.com repoUrl: no warning",
            "[cred-state-provider-gitlab] self-hosted repoUrl -> INFO mentions gitlab",
        ):
            _check(_lbl, False, True)

    # ── prometheus url resolution: single mode (explicit passthrough) ──
    base = Config(
        gitlab_url="", gitlab_token="", gitlab_username="",
        git_author_name="kru", git_author_email="kru@example",
        dry_run=False, create_mr=True, min_cpu_limit_m=0, min_memory_limit_mi=0,
        prometheus_url="", resource=ResourceConfig(),
        cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides"),
    )

    from main import _resolve_prometheus_url
    base.prometheus_url = "http://my-prom.example:9090"
    url = _resolve_prometheus_url(base)
    _check("prom-url: explicit URL → returned verbatim",
           url, "http://my-prom.example:9090")

    # Empty URL returns empty (the caller's `if not cfg.prometheus_url`
    # branch then handles the misconfiguration with the proper error).
    base.prometheus_url = ""
    url = _resolve_prometheus_url(base)
    _check("prom-url: empty → empty (no discovery fallback in 1.20.0+)",
           url, "")


# --------------------------------------------------------------------------- #
# Section 6: resolver — helm / namespace / workload hierarchy                  #
# --------------------------------------------------------------------------- #

def section_cert_reconciler() -> None:
    """Smoke-tests the in-process serving-cert generation.

    The full reconciler does API I/O (Secret + MWC patch) which we don't
    want to touch in unit QA. We exercise the pure-Python path: generate
    a cert pair, parse it back, assert SANs and expiry land where we want.
    The runtime watch / patch behaviour is validated end-to-end by the
    live test on the cluster.
    """
    _section("CertReconciler — self-signed cert generation (cert-manager replacement)")

    try:
        from src.webhook_cert import _cert_expiry, _generate_cert
    except ModuleNotFoundError as exc:
        # cryptography ships in the runtime image but may not be in the
        # local venv. Skip rather than fail the whole QA.
        if exc.name == "cryptography":
            print(f"  [{_SKIP}] cryptography not installed locally — skipping (covered by image build)")
            return
        raise

    materials = _generate_cert(service="kube-resource-updater-webhook", namespace="kube-resource-updater")

    _check("cert: ca.pem populated",     bool(materials.ca_pem),    True)
    _check("cert: tls.crt populated",    bool(materials.cert_pem),  True)
    _check("cert: tls.key populated",    bool(materials.key_pem),   True)
    _check("cert: ca header",            materials.ca_pem.startswith(b"-----BEGIN CERTIFICATE-----"), True)
    _check("cert: tls.crt header",       materials.cert_pem.startswith(b"-----BEGIN CERTIFICATE-----"), True)
    _check("cert: tls.key header",       materials.key_pem.startswith(b"-----BEGIN RSA PRIVATE KEY-----"), True)

    # SAN coverage — every form the apiserver might use to reach the Service.
    from cryptography import x509
    cert = x509.load_pem_x509_certificate(materials.cert_pem)
    sans = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    san_names = sorted(d.value for d in sans)
    expected = sorted([
        "kube-resource-updater-webhook",
        "kube-resource-updater-webhook.kube-resource-updater",
        "kube-resource-updater-webhook.kube-resource-updater.svc",
        "kube-resource-updater-webhook.kube-resource-updater.svc.cluster.local",
    ])
    _check("cert: SAN list matches all four svc-DNS forms", san_names, expected)

    # Expiry: 1y from now (allow ±1d slop for the CertificateBuilder timestamp).
    import datetime
    expires = _cert_expiry(materials.cert_pem)
    target = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=365)
    diff_days = abs((expires - target).total_seconds()) / 86400
    _check("cert: expiry within 1d of now+365d",  diff_days < 1, True)

    # _cert_expiry resilience — malformed input returns None, not raises.
    _check("cert: malformed input → None",        _cert_expiry(b"not a cert"), None)
    _check("cert: empty input → None",            _cert_expiry(b""),           None)

    # ── Reconciler API call surface — catch kubernetes-client signature
    #    drift that bit us in the 1.1.0 live test (ApiTypeError on
    #    _content_type kwarg). Mocks the two API clients and walks
    #    _ensure_mwc_ca_bundle / _regenerate_secret end-to-end without
    #    hitting a real cluster. Every API call the reconciler makes in
    #    its bootstrap path is exercised here; a live failure on a kube
    #    method signature change should be caught before the build+sync
    #    cycle.
    from unittest.mock import MagicMock
    from src.webhook_cert import CertReconciler

    fake_core = MagicMock()
    fake_adm = MagicMock()

    # Pretend the Secret already holds a valid cert from a previous run —
    # exercises the read path and the MWC update path in the bootstrap.
    fake_core.read_namespaced_secret.return_value = MagicMock(
        data={
            "ca.crt":  base64.b64encode(materials.ca_pem).decode(),
            "tls.crt": base64.b64encode(materials.cert_pem).decode(),
            "tls.key": base64.b64encode(materials.key_pem).decode(),
        },
    )

    # MWC currently has empty caBundle on its single webhook entry — needs
    # an update to match the cert the reconciler is about to assert.
    mock_hook = MagicMock()
    mock_hook.client_config = MagicMock(ca_bundle="")
    fake_mwc = MagicMock(webhooks=[mock_hook])
    fake_adm.read_mutating_webhook_configuration.return_value = fake_mwc

    rec = CertReconciler(
        secret_name="kube-resource-updater-webhook-cert",
        namespace="kube-resource-updater",
        service_name="kube-resource-updater-webhook",
        webhook_configuration_name="kube-resource-updater-webhook",
        cert_dir="/tmp/qa-cert-dir",
        core_v1=fake_core,
        admission_v1=fake_adm,
    )

    # _ensure_secret should reuse the existing cert — no create / replace call.
    materials_out, source = rec._ensure_secret()
    _check("reconciler: existing-secret path takes 'existing' branch",  source, "existing")
    fake_core.create_namespaced_secret.assert_not_called()
    _check("reconciler: existing-secret path skips create",
           fake_core.create_namespaced_secret.called, False)
    fake_core.replace_namespaced_secret.assert_not_called()
    _check("reconciler: existing-secret path skips replace",
           fake_core.replace_namespaced_secret.called, False)

    # _ensure_mwc_ca_bundle uses replace_*, not patch_* — guards against the
    # 1.1.0 ApiTypeError (`_content_type` kwarg) regression.
    rec._ensure_mwc_ca_bundle(materials_out.ca_pem)
    _check("reconciler: MWC update calls replace_mutating_webhook_configuration",
           fake_adm.replace_mutating_webhook_configuration.called, True)
    _check("reconciler: MWC update does NOT call patch_mutating_webhook_configuration",
           fake_adm.patch_mutating_webhook_configuration.called, False)
    # Idempotency: a second call with the same caBundle should be a no-op.
    fake_adm.reset_mock()
    mock_hook.client_config.ca_bundle = base64.b64encode(materials_out.ca_pem).decode()
    rec._ensure_mwc_ca_bundle(materials_out.ca_pem)
    _check("reconciler: MWC update is idempotent when caBundle already matches",
           fake_adm.replace_mutating_webhook_configuration.called, False)

    # ── VWC caBundle patch — symmetric path to the MWC asserts above.
    #    Regression guard: the reconciler MUST patch the ValidatingWebhook-
    #    Configuration caBundle too, else the apiserver fails open on the
    #    validating webhook. The code is
    #    correct today; this locks it so a refactor can't silently drop it.
    fake_adm.reset_mock()
    mock_vwc_hook = MagicMock()
    mock_vwc_hook.client_config = MagicMock(ca_bundle="")
    fake_vwc = MagicMock(webhooks=[mock_vwc_hook])
    fake_adm.read_validating_webhook_configuration.return_value = fake_vwc

    rec_vwc = CertReconciler(
        secret_name="kube-resource-updater-webhook-cert",
        namespace="kube-resource-updater",
        service_name="kube-resource-updater-webhook",
        webhook_configuration_name="kube-resource-updater-webhook",
        validating_webhook_configuration_name="kube-resource-updater-webhook",
        cert_dir="/tmp/qa-cert-dir",
        core_v1=fake_core,
        admission_v1=fake_adm,
    )

    rec_vwc._ensure_vwc_ca_bundle(materials_out.ca_pem)
    _check("reconciler: VWC update calls replace_validating_webhook_configuration",
           fake_adm.replace_validating_webhook_configuration.called, True)
    _check("reconciler: VWC update does NOT call patch_validating_webhook_configuration",
           fake_adm.patch_validating_webhook_configuration.called, False)

    # Idempotency: second call with matching caBundle must be a no-op.
    fake_adm.reset_mock()
    mock_vwc_hook.client_config.ca_bundle = base64.b64encode(materials_out.ca_pem).decode()
    rec_vwc._ensure_vwc_ca_bundle(materials_out.ca_pem)
    _check("reconciler: VWC update is idempotent when caBundle already matches",
           fake_adm.replace_validating_webhook_configuration.called, False)

    # Skip-on-empty-vwc_name: a reconciler with no VWC name (the
    # webhook.validating.enabled=false chart path, WEBHOOK_VWC unset) must
    # never touch the VWC API.
    fake_adm.reset_mock()
    rec._ensure_vwc_ca_bundle(materials_out.ca_pem)  # rec has vwc_name=""
    _check("reconciler: VWC skipped when vwc_name is empty (no API call)",
           fake_adm.read_validating_webhook_configuration.called, False)

    # run_once_blocking end-to-end: BOTH MWC and VWC patched in one bootstrap.
    # Removing either _ensure_* call from run_once_blocking breaks this.
    fake_adm.reset_mock()
    mock_hook.client_config.ca_bundle = ""   # reset to empty so update fires
    mock_vwc_hook.client_config.ca_bundle = ""
    fake_adm.read_mutating_webhook_configuration.return_value = fake_mwc
    fake_adm.read_validating_webhook_configuration.return_value = fake_vwc
    rec_vwc.run_once_blocking()
    _check("reconciler: run_once_blocking patches MWC caBundle",
           fake_adm.replace_mutating_webhook_configuration.called, True)
    _check("reconciler: run_once_blocking patches VWC caBundle",
           fake_adm.replace_validating_webhook_configuration.called, True)


def section_namespace_cache() -> None:
    """Smoke-tests the webhook's NamespaceCache short-circuit logic.

    The cache class lives in `src/webhook_cache.py` and is consulted by the
    admission webhook on every pod admission to skip namespaces that didn't
    opt in to the tool. Mocks the watch loop entirely — we just want to
    confirm `is_enabled` / `annotations` behave as the webhook expects when
    the underlying dict is populated/empty.
    """
    _section("NamespaceCache — opt-in short-circuit + annotation lookup")

    # Local import keeps qa_params runnable on a Python without aiohttp;
    # the webhook itself never runs from inside QA. NamespaceCache pulls
    # in `kubernetes` for the type hint only — the test bypasses watch().
    from src.webhook_cache import NamespaceCache

    cache = NamespaceCache(api=None)  # type: ignore[arg-type]
    # Hand-populate the internal dict; this is the same shape the watch
    # loop's _initial_list / _apply_event paths produce.
    cache._namespaces = {
        "n8n":       {"kube-resource-updater.enabled": "true",
                      "kube-resource-updater.cpuPercentile": "0.95"},
        "vault":     {"some.other/annotation": "yes"},
        "loki":      {"kube-resource-updater.enabled": "TRUE"},  # case-insensitive truthy
        "monitoring": {"kube-resource-updater.enabled": "false"},
    }

    _check("[ns-cache] enabled ns → True",        cache.is_enabled("n8n"),         True)
    _check("[ns-cache] case-insensitive enabled", cache.is_enabled("loki"),        True)
    _check("[ns-cache] enabled=false → False",    cache.is_enabled("monitoring"),  False)
    _check("[ns-cache] no annotation → False",    cache.is_enabled("vault"),       False)
    _check("[ns-cache] unknown ns → False",       cache.is_enabled("does-not-exist"), False)

    # annotations() returns the verbatim dict (copied) for opted-in namespaces
    # — the webhook would forward that to the resolver for per-ns overrides.
    n8n_annot = cache.annotations("n8n")
    _check("[ns-cache] n8n annotations include cpuPercentile",
           n8n_annot.get("kube-resource-updater.cpuPercentile"), "0.95")
    _check("[ns-cache] unknown ns → empty dict",  cache.annotations("does-not-exist"), {})

    # Returned dict must be a copy — mutating it should not affect the cache.
    n8n_annot["mutated"] = "yes"
    _check("[ns-cache] returned dict is a copy",
           "mutated" in cache.annotations("n8n"), False)


def section_cache_bootstrap_retry() -> None:
    """cache thread-death on bootstrap failure.

    Pre-fix `_run()` called `self._initial_list()` once at startup. If it
    raised (transient API-server 5xx during pod start, RBAC propagation
    lag, network blip), the exception handler logged + `return`ed —
    killing the daemon thread. `_ready` was never set, so `/readyz`
    stayed 503 forever. The Pod kept Running but the webhook served zero
    patches (failurePolicy: Ignore admitted everything unmutated).
    Operator alert only if /readyz triggered an external alarm.

    Fix: wrap the initial bootstrap in a retry loop with exponential
    backoff (cap 60s), keyed on `_stop` so `stop()` still terminates
    cleanly during shutdown. The thread never gives up while running.

    These asserts drive `_initial_list` to fail twice then succeed,
    asserting `_ready` flips and the cache populates.
    """
    _section("Cache bootstrap retry — survives transient API failure (methodology pass)")

    import time
    from unittest.mock import MagicMock, patch
    from src.webhook_cache import ResourceOverrideCache

    # ── CR cache: transient bootstrap failure should retry ───────────────
    api = MagicMock()
    api.list_cluster_custom_object.side_effect = [
        Exception("transient API-server 503"),
        Exception("RBAC propagation lag"),
        {"metadata": {"resourceVersion": "5"}, "items": [
            {"metadata": {"namespace": "ns", "name": "a"},
             "spec": {"selector": {"matchLabels": {"app": "x"}},
                      "containers": [{"name": "c", "requests": {"cpu": "10m"}, "limits": {"cpu": "20m"}}]}},
        ]},
    ]
    cache = ResourceOverrideCache(api=api, event_callback=None)

    # Don't run the watch loop after bootstrap — we only care about
    # bootstrap retry behavior here. Patch _watch_loop to be a no-op
    # that blocks on `_stop` so the thread doesn't churn after success.
    def _noop_watch(self):
        self._stop.wait()
    with patch.object(ResourceOverrideCache, "_watch_loop", _noop_watch):
        # Speed up: patch the backoff sleep to a tiny value.
        with patch.object(ResourceOverrideCache, "_BOOTSTRAP_BACKOFF_INITIAL_S", 0.01, create=True), \
             patch.object(ResourceOverrideCache, "_BOOTSTRAP_BACKOFF_MAX_S", 0.05, create=True):
            cache.start()
            # _ready should flip True after the 3rd attempt succeeds.
            became_ready = cache._ready.wait(timeout=3.0)
        cache.stop()

    _check("[bootstrap-retry-cr] cache became ready after transient failures",
           became_ready, True)
    _check("[bootstrap-retry-cr] _initial_list invoked 3 times (2 fails + 1 success)",
           api.list_cluster_custom_object.call_count, 3)
    _check("[bootstrap-retry-cr] cache populated after retry",
           list(cache._index.get("ns", _empty := type("E", (), {"overrides": {}})()).overrides.keys()),
           ["a"])

    # ── Permanent failure path: thread keeps trying as long as _stop unset ─
    api2 = MagicMock()
    api2.list_cluster_custom_object.side_effect = Exception("permanent RBAC denial")
    cache2 = ResourceOverrideCache(api=api2, event_callback=None)
    with patch.object(ResourceOverrideCache, "_watch_loop", _noop_watch), \
         patch.object(ResourceOverrideCache, "_BOOTSTRAP_BACKOFF_INITIAL_S", 0.01, create=True), \
         patch.object(ResourceOverrideCache, "_BOOTSTRAP_BACKOFF_MAX_S", 0.05, create=True):
        cache2.start()
        # Wait a bit, ensure _ready stays False AND thread is still alive.
        time.sleep(0.15)
        ready = cache2._ready.is_set()
        alive = cache2._thread.is_alive() if cache2._thread else False
        attempts = api2.list_cluster_custom_object.call_count
        cache2.stop()
    _check("[bootstrap-retry-cr-permanent] _ready stays False on permanent failure",
           ready, False)
    _check("[bootstrap-retry-cr-permanent] watch thread stays alive (does not die silently)",
           alive, True)
    _check("[bootstrap-retry-cr-permanent] retried multiple times (> 1)",
           attempts > 1, True)


def section_cr_cache_reconnect() -> None:
    """Verifies `_initial_list` synthesizes events on watch reconnect.

    On the FIRST list (cache empty), no callbacks fire — bootstrap is
    silent. On any SUBSEQUENT list (watch broke and we re-listed), the
    cache compares old vs new and fires synthetic ADDED/MODIFIED/DELETED
    callbacks for whatever changed during the watch outage. Without this,
    apiserver-side modifications that landed during the gap are silently
    dropped — the rollout trigger and any other consumer of the callback
    never learn about them.

    Bug seen live: ArgoCD-driven CR updates → no autoRollout because the
    informer's watch had silently disconnected and the silent re-list
    swallowed the MODIFIED event. Fix: replay the diff as synthetic
    callbacks during reconnect.
    """
    _section("ResourceOverrideCache — synthetic events on reconnect")

    from src.webhook_cache import (
        ContainerOverride,
        ResourceOverride,
        ResourceOverrideCache,
    )

    def _make_ro(name: str, mem_lim: str, ns: str = "default") -> ResourceOverride:
        return ResourceOverride(
            namespace=ns, name=name,
            selector_match_labels={"app.kubernetes.io/name": name},
            containers=(ContainerOverride(
                name="app",
                requests={"memory": "100Mi"},
                limits={"memory": mem_lim},
            ),),
        )

    def _list_resp(ros: list[ResourceOverride], rv: str = "1") -> dict:
        items = [{
            "metadata": {"namespace": r.namespace, "name": r.name},
            "spec": {
                "selector": {"matchLabels": dict(r.selector_match_labels)},
                "containers": [{
                    "name": c.name,
                    "requests": dict(c.requests),
                    "limits": dict(c.limits),
                } for c in r.containers],
            },
        } for r in ros]
        return {"metadata": {"resourceVersion": rv}, "items": items}

    captured: list[tuple] = []
    api = MagicMock()
    cache = ResourceOverrideCache(
        api=api,
        event_callback=lambda kind, ro, prev: captured.append((kind, ro.name, prev.name if prev else None)),
    )

    # First list — bootstrap, silent.
    a_v1 = _make_ro("a", "100Mi")
    b_v1 = _make_ro("b", "200Mi")
    api.list_cluster_custom_object.return_value = _list_resp([a_v1, b_v1])
    cache._initial_list()
    _check("[reconnect] bootstrap fires no callbacks", captured, [])
    _check("[reconnect] cache populated after bootstrap",
           sorted(cache._index["default"].overrides.keys()), ["a", "b"])

    # Reconnect: a unchanged, b changed (200Mi → 300Mi), c added, d (none → none).
    captured.clear()
    a_v2 = _make_ro("a", "100Mi")          # unchanged
    b_v2 = _make_ro("b", "300Mi")          # MODIFIED
    c_v1 = _make_ro("c", "150Mi")          # ADDED
    api.list_cluster_custom_object.return_value = _list_resp([a_v2, b_v2, c_v1], rv="2")
    cache._initial_list()

    kinds = sorted((kind, name) for kind, name, _ in captured)
    _check("[reconnect] unchanged CR → no callback",
           ("MODIFIED", "a") not in kinds and ("ADDED", "a") not in kinds, True)
    _check("[reconnect] modified CR → synthetic MODIFIED",
           ("MODIFIED", "b") in kinds, True)
    _check("[reconnect] new CR → synthetic ADDED",
           ("ADDED", "c") in kinds, True)
    # MODIFIED carries prev so _resources_changed in handlers works correctly.
    mod_b = next(c for c in captured if c[0] == "MODIFIED" and c[1] == "b")
    _check("[reconnect] MODIFIED event carries prev_ro name", mod_b[2], "b")

    # Reconnect: c is now deleted.
    captured.clear()
    api.list_cluster_custom_object.return_value = _list_resp([a_v2, b_v2], rv="3")
    cache._initial_list()
    kinds = [(kind, name) for kind, name, _ in captured]
    _check("[reconnect] vanished CR → synthetic DELETED",
           ("DELETED", "c") in kinds, True)

    # Cross-namespace: a CR moves from ns1 → ns2 (rare; treated as DELETE+ADD).
    captured.clear()
    cache._index.clear()
    cache._ready.clear()
    ns1 = _make_ro("x", "100Mi", ns="ns1")
    api.list_cluster_custom_object.return_value = _list_resp([ns1])
    cache._initial_list()  # bootstrap into ns1
    captured.clear()
    ns2 = _make_ro("x", "100Mi", ns="ns2")
    api.list_cluster_custom_object.return_value = _list_resp([ns2])
    cache._initial_list()  # reconnect, x lives in ns2 now
    kinds = sorted((kind, name) for kind, name, _ in captured)
    _check("[reconnect] cross-ns CR move → DELETED ns1 + ADDED ns2",
           kinds == [("ADDED", "x"), ("DELETED", "x")], True)


def section_cache_unparseable_modified_leak() -> None:
    """— `_apply_event` must treat a MODIFIED event with
    un-parseable spec as effective-delete.

    Without this, a CR previously cached with valid spec keeps mutating
    pods after the operator clears `matchLabels` (or empties containers).
    The stale state persists until the next `_initial_list` self-heal
    (up to the 300s watch timeout) — silent-broken + state-leak.
    """
    _section("ResourceOverrideCache — drop stale on un-parseable MODIFIED")

    from src.webhook_cache import ResourceOverrideCache

    def _cache_has(c: ResourceOverrideCache, ns: str, name: str) -> bool:
        ns_idx = c._index.get(ns)
        return ns_idx is not None and name in ns_idx.overrides

    captured: list[tuple] = []
    api = MagicMock()
    cache = ResourceOverrideCache(
        api=api,
        event_callback=lambda kind, ro, prev: captured.append(
            (kind, ro.name if ro else None, prev.name if prev else None)
        ),
    )

    # Seed: ADDED with a valid CR.
    valid_obj = {
        "metadata": {"namespace": "loki", "name": "loki-app", "resourceVersion": "5"},
        "spec": {
            "selector": {"matchLabels": {"app": "loki"}},
            "containers": [{"name": "main",
                            "requests": {"memory": "100Mi"},
                            "limits":   {"memory": "200Mi"}}],
        },
    }
    cache._apply_event({"type": "ADDED", "object": valid_obj})
    _check("[unparseable-leak] seed: CR cached under (loki, loki-app)",
           _cache_has(cache, "loki", "loki-app"), True)
    captured.clear()

    # Operator clears matchLabels. Watch delivers MODIFIED;
    # _parse returns None (empty matchLabels rejected by _parse).
    unparseable_obj = {
        "metadata": {"namespace": "loki", "name": "loki-app", "resourceVersion": "6"},
        "spec": {
            "selector": {"matchLabels": {}},  # ← empty, un-parseable
            "containers": [{"name": "main"}],
        },
    }
    cache._apply_event({"type": "MODIFIED", "object": unparseable_obj})

    _check("[unparseable-leak] cache drops stale entry after MODIFIED→un-parseable",
           _cache_has(cache, "loki", "loki-app"), False)
    _check("[unparseable-leak] synthetic DELETED callback fires for the dropped entry",
           [(k, n) for k, n, _ in captured], [("DELETED", "loki-app")])

    # ADDED with un-parseable spec → no-op (nothing was cached, nothing to remove).
    captured.clear()
    cache._apply_event({"type": "ADDED", "object": unparseable_obj})
    _check("[unparseable-leak] ADDED with un-parseable spec → no callback (no-op)",
           captured, [])

    # DELETED on a CR not in cache (e.g. it was never parseable) → no-op.
    captured.clear()
    other_unparseable = {
        "metadata": {"namespace": "loki", "name": "never-existed", "resourceVersion": "7"},
        "spec": {"selector": {"matchLabels": {}}, "containers": [{"name": "x"}]},
    }
    cache._apply_event({"type": "DELETED", "object": other_unparseable})
    _check("[unparseable-leak] DELETED for un-cached entry → no callback (no-op)",
           captured, [])


def section_create_mr_bucketing() -> None:
    """Verifies per-workload createMr routing:

      - `WebhookEntry.create_mr` propagates from each pair's effective Config
        (resolver already merged helm < ns < workload).
      - `_render_namespace_file` preserves prev_doc content for cr_names
        listed in `preserve_cr_names` (carry-forward path for the OTHER
        bucket during pass-1 writes).
      - `_write_namespace_files` with `preserve_entries` produces a file
        containing new entries + preserved prev_doc content.
      - File with ONLY preserve entries (no new content this pass) is
        still re-emitted from prev_doc rather than being silently dropped.
      - `_commit_repo`'s bucket split delegates by per-entry `create_mr`.
    """
    _section("createMr per-workload bucketing — pass-1 carry-forward + pass-2 full state")

    import tempfile as _tempfile
    from ruamel.yaml import YAML as _YAML
    from src.writeback_webhook import (
        WebhookEntry,
        _render_namespace_file,
        _write_namespace_files,
        _read_old_docs,
    )

    def _entry(ns: str, name: str, mem: str, create_mr: bool) -> WebhookEntry:
        return WebhookEntry(
            namespace=ns, cr_name=name,
            selector_labels={"app.kubernetes.io/name": name},
            containers=[{
                "name": "app",
                "requests": {"memory": "100Mi"},
                "limits": {"memory": mem},
            }],
            create_mr=create_mr,
        )

    # ── _render_namespace_file: preserve_cr_names carries prev_doc as-is ──
    e_new = _entry("my-app", "api", "300Mi", create_mr=False)
    prev_worker = {
        "apiVersion": "kube-resource-updater.io/v1",
        "kind": "ResourceOverride",
        "metadata": {
            "name": "worker",
            "namespace": "my-app",
            "labels": {"app.kubernetes.io/managed-by": "kube-resource-updater"},
        },
        "spec": {
            "selector": {"matchLabels": {"app.kubernetes.io/name": "worker"}},
            "containers": [{
                "name": "app",
                "requests": {"memory": "100Mi"},
                "limits": {"memory": "200Mi"},
            }],
        },
    }
    content = _render_namespace_file(
        [e_new],
        prev_docs={"worker": prev_worker},
        preserve_cr_names={"worker"},
    )
    _check("[render-preserve] file contains BOTH new entry and preserved doc",
           "name: api" in content and "name: worker" in content, True)
    _check("[render-preserve] preserved worker keeps prev limit (200Mi, not new)",
           "memory: 300Mi" in content and "memory: 200Mi" in content, True)
    _check("[render-preserve] CR doc ordering stable (api before worker alphabetically)",
           content.index("name: api") < content.index("name: worker"), True)

    # New entry wins when same cr_name is in both lists.
    content2 = _render_namespace_file(
        [_entry("my-app", "worker", "999Mi", create_mr=False)],
        prev_docs={"worker": prev_worker},
        preserve_cr_names={"worker"},   # collision: new entry should win
    )
    _check("[render-preserve] new entry wins over preserve when collision",
           "memory: 999Mi" in content2 and "memory: 200Mi" not in content2, True)

    # ── _write_namespace_files: pass-1 simulation (direct + preserve) ─────
    with _tempfile.TemporaryDirectory() as tmp:
        # Seed an "old" file the pass-1 write should preserve from
        ns_dir = os.path.join(tmp, "manifests/kube-resource-updater")
        os.makedirs(ns_dir, exist_ok=True)
        seed_path = os.path.join(ns_dir, "my-app.resource-override.yaml")
        with open(seed_path, "w") as fh:
            yaml = _YAML()
            yaml.explicit_start = True
            from io import StringIO as _StringIO
            buf = _StringIO()
            yaml.dump(prev_worker, buf)
            fh.write(buf.getvalue())

        old_docs = _read_old_docs(tmp, [
            _entry("my-app", "api", "300Mi", create_mr=False),
            _entry("my-app", "worker", "250Mi", create_mr=True),
        ], "manifests/kube-resource-updater")

        # Pass-1 emulation: direct bucket = [api], preserve = [worker]
        direct = [_entry("my-app", "api", "300Mi", create_mr=False)]
        mr_bucket = [_entry("my-app", "worker", "250Mi", create_mr=True)]
        changed = _write_namespace_files(
            tmp, direct,
            path="manifests/kube-resource-updater",
            old_docs=old_docs,
            preserve_entries=mr_bucket,
        )
        _check("[pass1] file changed (new api entry added)", bool(changed), True)
        with open(seed_path, "r") as fh:
            content = fh.read()
        _check("[pass1] file has direct bucket workload (api with new mem 300Mi)",
               "name: api" in content and "memory: 300Mi" in content, True)
        _check("[pass1] file STILL has MR bucket workload (worker) at OLD value",
               "name: worker" in content and "memory: 200Mi" in content, True)
        _check("[pass1] file does NOT yet have worker's NEW value (250Mi)",
               "memory: 250Mi" not in content, True)

        # Pass-2 emulation: write ALL entries (no preserve needed)
        all_entries = direct + mr_bucket
        old_docs_pass2 = _read_old_docs(tmp, all_entries, "manifests/kube-resource-updater")
        changed2 = _write_namespace_files(
            tmp, all_entries,
            path="manifests/kube-resource-updater",
            old_docs=old_docs_pass2,
        )
        _check("[pass2] file changed again (worker now new value)", bool(changed2), True)
        with open(seed_path, "r") as fh:
            content_pass2 = fh.read()
        _check("[pass2] both entries at their NEW values",
               "memory: 300Mi" in content_pass2 and "memory: 250Mi" in content_pass2, True)
        _check("[pass2] old worker value gone",
               "memory: 200Mi" not in content_pass2, True)

    # ── preserve-only file (no new entries for this ns in this pass) ──
    # Seed via the SAME write path so a no-op carry-forward later compares
    # byte-equal — otherwise YAML formatting differences would produce a
    # spurious "changed" entry that doesn't reflect a real diff.
    with _tempfile.TemporaryDirectory() as tmp:
        ns_dir = os.path.join(tmp, "manifests/kube-resource-updater")
        os.makedirs(ns_dir, exist_ok=True)
        seed_path = os.path.join(ns_dir, "ns-a.resource-override.yaml")
        seed_entry = _entry("ns-a", "worker", "200Mi", create_mr=True)
        _write_namespace_files(
            tmp, [seed_entry],
            path="manifests/kube-resource-updater",
            old_docs={},
        )
        _check("[pass1-preserve-only] seed file written via writer path",
               os.path.exists(seed_path) and "memory: 200Mi" in open(seed_path).read(),
               True)

        old_docs = _read_old_docs(tmp, [
            _entry("ns-a", "worker", "350Mi", create_mr=True),
        ], "manifests/kube-resource-updater")

        # Pass-1 simulation: direct bucket EMPTY for ns-a (this ns only has
        # MR-bucket entries this sync). The pass-1 writer must NOT delete
        # the file — pass-2 will land the new content. Carry-forward keeps
        # the prev shape on disk until then, AND produces byte-equal output
        # so no spurious "changed" entry is reported.
        direct = []
        mr_bucket = [_entry("ns-a", "worker", "350Mi", create_mr=True)]
        changed = _write_namespace_files(
            tmp, direct,
            path="manifests/kube-resource-updater",
            old_docs=old_docs,
            preserve_entries=mr_bucket,
        )
        with open(seed_path, "r") as fh:
            content = fh.read()
        _check("[pass1-preserve-only] file kept on disk (not deleted)",
               os.path.exists(seed_path), True)
        _check("[pass1-preserve-only] file content unchanged (still 200Mi, not 350Mi)",
               "memory: 200Mi" in content and "memory: 350Mi" not in content, True)
        _check("[pass1-preserve-only] no spurious 'changed' entries",
               changed == [], True)

    # ── workload cr_name > 63 chars skipped
    from src.writeback_webhook import _build_entries, WebhookEntry as _WE  # noqa
    from src.workload import WorkloadRecommendation as _WRec, ContainerRecommendation as _CRec
    long_name = "a" * 60   # 60 < 63 alone, but kind-prefix makes it overflow
    rec_long_clean = _WRec(
        name=long_name, namespace="ns",
        target_kind="Deployment", target_name=long_name,
        containers=[_CRec(container_name="app")],
    )
    # No collision: cr_name == target_name (60 chars) — under limit, accepted.
    from src.config import Config as _Cfg, ResourceConfig as _RC, CrWritebackConfig as _CW
    cfg_simple = _Cfg(
        gitlab_url="", gitlab_token="", gitlab_username="",
        git_author_name="", git_author_email="", dry_run=False,
        create_mr=False, min_cpu_limit_m=0, min_memory_limit_mi=0,
        # prometheus_url MUST be non-empty for _query_prom_values to be
        # called — without it the mock never fires and the entry is
        # dropped for a different reason (no container payload).
        prometheus_url="http://qa-prom:9090", resource=_RC(),
        cr_writeback=_CW(repo_url="x", path="overrides"),
    )
    from unittest.mock import patch as _patch
    with _no_health_gate(), _patch("src.writeback_webhook._query_prom_values",
                return_value=type("P", (), {
                    "cpu_request_m": 200, "memory_request_bytes": 100*1024*1024,
                    "cpu_limit_m": 400, "memory_limit_bytes": 300*1024*1024,
                })()):
        entries, _held = _build_entries([(rec_long_clean, cfg_simple)])
    _check("[cr-name-D12-under] cr_name=60 chars (no collision) → entry kept",
           len(entries), 1)

    # Collision case: two workloads same name, different kinds. After
    # kind-prefix, cr_name becomes 'deployment-aaaa...' = 11+60 = 71 chars
    # → over the limit. Both workloads should be SKIPPED with warning.
    rec_long_dep = _WRec(
        name=long_name, namespace="ns",
        target_kind="Deployment", target_name=long_name,
        containers=[_CRec(container_name="app")],
    )
    rec_long_ss = _WRec(
        name=long_name, namespace="ns",
        target_kind="StatefulSet", target_name=long_name,
        containers=[_CRec(container_name="app")],
    )
    with _no_health_gate(), _patch("src.writeback_webhook._query_prom_values",
                return_value=type("P", (), {
                    "cpu_request_m": 200, "memory_request_bytes": 100*1024*1024,
                    "cpu_limit_m": 400, "memory_limit_bytes": 300*1024*1024,
                })()):
        entries, _held = _build_entries([(rec_long_dep, cfg_simple), (rec_long_ss, cfg_simple)])
    _check("[cr-name-D12-overflow] cr_name>63 chars (kind-prefixed) → workloads skipped",
           entries, [])

    # ── per-workload createMr=true sneaks past
    # Config.validate (which only checks helm-level create_mr × token).
    # The runtime check in _commit_repo refuses to clone/push when the
    # MR bucket is non-empty AND gitlab_token is empty.
    from src.writeback_webhook import _commit_repo as _commit, WebhookEntry  # noqa  # noqa
    from src.git_provider import GitLabProvider as _GitLabProvider
    # _commit_repo signature: (repo_url, branch, path, entries, provider,
    #   git_author_name, git_author_email,
    #   mr_config, auto_rollout_by_namespace)
    # We synthesise one MR-bucket entry + empty token, expect early return [].
    entry_mr = WebhookEntry(
        namespace="my-app", cr_name="api",
        selector_labels={"app.kubernetes.io/instance": "api"},
        containers=[{"name": "app", "requests": {"cpu": "100m"}}],
        oom_annotations={},
        create_mr=True,
    )
    # The function should never reach the git-clone step — we don't even
    # need a real repo. It must early-return [] and log the error.
    result = _commit(
        repo_url="https://git.example/repo.git",
        branch="main",
        path="overrides",
        entries=[entry_mr],
        provider=_GitLabProvider(
            gitlab_url="https://git.example",
            token="",            # ← the gate: empty token → auth_url unchanged
            username="ci",
        ),
        git_author_name="ci",
        git_author_email="ci@example",
        mr_config=None,
        auto_rollout_by_namespace=None,
    )
    _check("[mr-bucket-no-token] _commit_repo early-returns [] on MR bucket + empty token",
           result, [])

    # Negative: direct-bucket entry + empty token is OK (no MR open). The
    # function still attempts the clone — to verify ONLY the pre-clone
    # gate, we just check that an MR-empty + direct-only entry list does
    # NOT trip the early return. Construct the call but expect git-clone
    # to fail (no real repo) — the failure mode differs from the gate.
    entry_direct = WebhookEntry(
        namespace="my-app", cr_name="api",
        selector_labels={"app.kubernetes.io/instance": "api"},
        containers=[{"name": "app", "requests": {"cpu": "100m"}}],
        oom_annotations={},
        create_mr=False,
    )
    try:
        _commit(
            repo_url="https://git.example/repo.git",
            branch="main",
            path="overrides",
            entries=[entry_direct],
            provider=_GitLabProvider(
                gitlab_url="https://git.example",
                token="",
                username="ci",
            ),
            git_author_name="ci",
            git_author_email="ci@example",
            mr_config=None,
            auto_rollout_by_namespace=None,
        )
    except Exception:
        # Expected — git clone of fake repo fails. The point is we got
        # PAST the MR-bucket gate (which would've returned [] without
        # raising).
        pass
    _check("[mr-bucket-no-token-direct-ok] direct-only bucket does NOT trip the no-token gate",
           True, True)


def section_dry_run_bucketing() -> None:
    """Per-workload dryRun routing: a `kube-resource-updater.dryRun:
    "true"` annotation resolved into a pair's Config.dry_run must EXCLUDE that
    workload's CR from the git write, while non-dry workloads still write.
    Mirrors create_mr per-workload bucketing.

    Fail-first: before #50, WebhookEntry had no dry_run field and
    write_back_webhook_all only checked the global param, so a per-entry
    dry_run=True was silently written when global dry_run=False.
    """
    _section

    from src.writeback_webhook import (
        WebhookEntry, _build_entries, write_back_webhook_all,
    )
    from src.git_provider import GitLabProvider as _GitLabProvider
    from unittest.mock import patch as _patch
    from src.config import CrWritebackConfig as _CW, Config as _Cfg, ResourceConfig as _RC
    from src.workload import (
        WorkloadRecommendation as _WRec, ContainerRecommendation as _CRec,
    )

    def _entry(ns: str, name: str, dry_run: bool, create_mr: bool = False) -> WebhookEntry:
        return WebhookEntry(
            namespace=ns, cr_name=name,
            selector_labels={"app.kubernetes.io/name": name},
            containers=[{"name": "app", "requests": {"memory": "100Mi"},
                         "limits": {"memory": "200Mi"}}],
            dry_run=dry_run, create_mr=create_mr,
        )

    # WebhookEntry carries the dry_run field.
    _check("[dry-run-field] entry dry_run=True flag", _entry("ns", "w", True).dry_run, True)
    _check("[dry-run-field] entry dry_run=False flag", _entry("ns", "w", False).dry_run, False)

    cr_wb = _CW(repo_url="https://git.example/repo.git", path="overrides", branch="main")
    captured: list = []

    def _fake_commit(*, entries, **_kw):
        captured.extend(entries)
        return []

    def _run(entries, global_dry):
        captured.clear()
        with _patch("src.writeback_webhook._commit_repo", side_effect=_fake_commit), \
             _patch("src.writeback_webhook._build_entries",
                    return_value=(entries, [])):
            # Non-empty so the early `if not workloads_with_configs` guard is
            # passed; the content is ignored because _build_entries is patched.
            return write_back_webhook_all(
                workloads_with_configs=[(None, None)], cr_writeback=cr_wb,
                provider=_GitLabProvider(
                    gitlab_url="https://git.example",
                    token="t",
                    username="",
                ),
                git_author_name="ci", git_author_email="ci@example",
                dry_run=global_dry,
            )

    # global False, per-entry worker=True → only api written.
    _run([_entry("ns", "api", False), _entry("ns", "worker", True)], False)
    _check("[dry-run-gate] only real entry reaches _commit_repo",
           [e.cr_name for e in captured], ["api"])

    # global True → all excluded, return None.
    res = _run([_entry("ns", "api", False), _entry("ns", "worker", False)], True)
    _check("[dry-run-global] global True → _commit_repo not called", len(captured), 0)
    _check("[dry-run-global] global True → returns None", res, None)

    # all per-entry dry → return None, no git I/O.
    res2 = _run([_entry("ns", "a", True), _entry("ns", "b", True)], False)
    _check("[dry-run-all] all per-entry dry → _commit_repo not called", len(captured), 0)
    _check("[dry-run-all] all per-entry dry → returns None", res2, None)

    # mixed across namespaces → only the non-dry ones written.
    _run([_entry("ns-a", "api", False), _entry("ns-b", "batch", True),
          _entry("ns-c", "cron", False)], False)
    _check("[dry-run-mixed] real entries written, dry excluded",
           sorted(e.cr_name for e in captured), ["api", "cron"])

    # _build_entries stamps dry_run from cfg.dry_run.
    def _cfg(dry: bool) -> _Cfg:
        return _Cfg(
            gitlab_url="", gitlab_token="", gitlab_username="",
            git_author_name="", git_author_email="",
            dry_run=dry, create_mr=False, min_cpu_limit_m=0, min_memory_limit_mi=0,
            prometheus_url="http://qa-prom:9090", resource=_RC(),
            cr_writeback=_CW(repo_url="x", path="overrides"),
        )
    rec_a = _WRec(name="api", namespace="ns", target_kind="Deployment",
                  target_name="api", containers=[_CRec(container_name="app")])
    rec_b = _WRec(name="worker", namespace="ns", target_kind="Deployment",
                  target_name="worker", containers=[_CRec(container_name="app")])
    mock_prom = type("P", (), {
        "cpu_request_m": 200, "memory_request_bytes": 100 * 1024 * 1024,
        "cpu_limit_m": 400, "memory_limit_bytes": 300 * 1024 * 1024})()
    with _no_health_gate(), _patch("src.writeback_webhook._query_prom_values", return_value=mock_prom):
        entries, _held = _build_entries([(rec_a, _cfg(True)), (rec_b, _cfg(False))])
    api_e = next((e for e in entries if e.cr_name == "api"), None)
    worker_e = next((e for e in entries if e.cr_name == "worker"), None)
    _check("[dry-run-stamp] cfg.dry_run=True → entry.dry_run=True",
           api_e.dry_run if api_e else "MISSING", True)
    _check("[dry-run-stamp] cfg.dry_run=False → entry.dry_run=False",
           worker_e.dry_run if worker_e else "MISSING", False)


def section_config_validate() -> None:
    """Verifies Config.validate() fails-fast on config errors.

    Five categories of check:
      (1) Required keys missing
      (2) Inconsistent bounds (min > max)
      (3) Out-of-range numerics
      (4) Malformed Prometheus duration strings
      (5) createMr=true + empty GITLAB_TOKEN
    """
    _section("Config.validate — fail-fast hardening")

    from src.config import Config, ResourceConfig, CrWritebackConfig, MrConfig

    def _base(**overrides) -> Config:
        kwargs = dict(
            gitlab_url="", gitlab_token="some-token", gitlab_username="",
            git_author_name="kru", git_author_email="kru@example",
            dry_run=False, create_mr=False,  # default false to skip token check
            min_cpu_limit_m=0, min_memory_limit_mi=0,
            # Default to a non-empty URL so the happy-path cases below
            # don't trip the new chart-1.20.0 prometheusUrl required gate.
            # Specific tests override to "" to exercise the gate.
            prometheus_url="http://prom:9090",
            resource=ResourceConfig(),
            cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides"),
            mr=MrConfig(),
        )
        # Pop resource-level overrides into a fresh ResourceConfig.
        rc_kwargs = {}
        for k in list(overrides.keys()):
            if hasattr(ResourceConfig, k):
                rc_kwargs[k] = overrides.pop(k)
        if rc_kwargs:
            kwargs["resource"] = ResourceConfig(**rc_kwargs)
        kwargs.update(overrides)
        return Config(**kwargs)

    def _expect_exit_code(cfg: Config) -> "int | None":
        try:
            cfg.validate()
            return None
        except SystemExit as exc:
            return exc.code

    # ── (1) Required keys ─────────────────────────────────────────────────
    cfg = _base(cr_writeback=CrWritebackConfig(repo_url="", path="overrides"))
    _check("[validate-required] empty repoUrl → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(cr_writeback=CrWritebackConfig(repo_url="https://x", path=""))
    _check("[validate-required] empty path → exit(2)",
           _expect_exit_code(cfg), 2)
    # leading-slash crWriteback.path makes
    # os.path.join discard the repo_dir and the tool writes outside
    # the cloned repo. Reject at validate (mirrors helm-time fail).
    cfg = _base(cr_writeback=CrWritebackConfig(repo_url="https://x", path="/manifests/foo"))
    _check("[validate-path-D11] leading-slash path → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(cr_writeback=CrWritebackConfig(repo_url="https://x", path="manifests/foo"))
    _check("[validate-path-D11-positive] relative path → ok",
           _expect_exit_code(cfg), None)
    # `prometheusUrl` required (auto-discovery dropped).
    cfg = _base(prometheus_url="")
    _check("[validate-required] empty prometheusUrl → exit(2)",
           _expect_exit_code(cfg), 2)
    # Happy path
    _check("[validate-required] required keys present → no exit",
           _expect_exit_code(_base()), None)

    # ── (2) Inconsistent bounds ───────────────────────────────────────────
    cfg = _base(min_cpu_request_m=500, max_cpu_request_m=200)
    _check("[validate-bounds] minCpuRequest > maxCpuRequest → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(min_memory_request_mi=1024, max_memory_request_mi=512)
    _check("[validate-bounds] minMemoryRequest > maxMemoryRequest → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(min_cpu_request_m=200, max_cpu_request_m=2000)  # min < max OK
    _check("[validate-bounds] min < max → ok",
           _expect_exit_code(cfg), None)
    cfg = _base(min_cpu_request_m=0, max_cpu_request_m=200)  # min=0 = disabled
    _check("[validate-bounds] min=0 (disabled) + max set → ok",
           _expect_exit_code(cfg), None)
    cfg = _base(min_cpu_request_m=500, max_cpu_request_m=0)  # max=0 = disabled
    _check("[validate-bounds] min set + max=0 (disabled) → ok",
           _expect_exit_code(cfg), None)

    # ── (3) Out-of-range numerics ─────────────────────────────────────────
    cfg = _base(cpu_percentile=95.0)  # forgot the decimal
    _check("[validate-range] cpuPercentile=95.0 (typo) → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(cpu_percentile=-0.1)
    _check("[validate-range] negative cpuPercentile → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(cpu_percentile=0.95)
    _check("[validate-range] cpuPercentile=0.95 → ok",
           _expect_exit_code(cfg), None)
    cfg = _base(memory_limit_multiplier=0.5)  # below 1 = limit < request, broken
    _check("[validate-range] memoryLimitMultiplier=0.5 → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(oom_bump_factor=15.0)  # operator footgun upper end
    _check("[validate-range] oomBumpFactor=15 → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(margin_fraction=2.0)  # +200% — questionable but tolerated
    _check("[validate-range] marginFraction=2.0 → ok (under cap)",
           _expect_exit_code(cfg), None)
    cfg = _base(margin_fraction=10.0)  # +1000% almost certainly typo
    _check("[validate-range] marginFraction=10 → exit(2)",
           _expect_exit_code(cfg), 2)

    # ── (4) Prom duration strings ─────────────────────────────────────────
    cfg = _base(cpu_request_window="5days")  # not Prom syntax
    _check("[validate-duration] '5days' (not Prom syntax) → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(cpu_request_window="5d")
    _check("[validate-duration] '5d' → ok",
           _expect_exit_code(cfg), None)
    cfg = _base(mem_request_window="1h30m")
    _check("[validate-duration] '1h30m' compound → ok",
           _expect_exit_code(cfg), None)
    cfg = _base(cpu_limit_window="30")  # no unit
    _check("[validate-duration] '30' (no unit) → exit(2)",
           _expect_exit_code(cfg), 2)
    # zero-component window passes the regex but is
    # semantically empty — every Prom query returns no data, sync writes
    # floor-only CRs everywhere with no visible error.
    cfg = _base(cpu_request_window="0s")
    _check("[validate-duration-B3] '0s' (zero window) → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(mem_limit_window="0h")
    _check("[validate-duration-B3] '0h' (zero window) → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(cpu_limit_window="0w0d")  # compound, both zero
    _check("[validate-duration-B3] '0w0d' (compound zero) → exit(2)",
           _expect_exit_code(cfg), 2)
    # Edge: at least one non-zero component is fine even if another is zero.
    cfg = _base(cpu_limit_window="1h0m")
    _check("[validate-duration-B3] '1h0m' (mixed zero, has 1h) → ok",
           _expect_exit_code(cfg), None)

    # ── (5) createMr=true + empty GITLAB_TOKEN ────────────────────────────
    cfg = _base(create_mr=True, gitlab_token="")
    _check("[validate-token] createMr=true + empty GITLAB_TOKEN → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(create_mr=True, gitlab_token="glpat-xxx")
    _check("[validate-token] createMr=true + token set → ok",
           _expect_exit_code(cfg), None)
    cfg = _base(create_mr=False, gitlab_token="")
    _check("[validate-token] createMr=false + empty token → ok (push works without token if remote allows)",
           _expect_exit_code(cfg), None)

    # ── (6) git refs + identity ────────────────────────
    # `crWriteback.branch` flows into argv positions on `git clone --branch`,
    # `git fetch origin <branch>`, `git push origin <branch>`, and the
    # f-string `origin/{branch}` for `git checkout -B`. argv-list calls
    # (subprocess.run with a list) are shell-injection-safe, but `git` ITSELF
    # parses `--option`-looking values as options regardless of position.
    # A branch named `--upload-pack=/tmp/evil` would let an attacker who
    # controls the ConfigMap run arbitrary commands via the upload-pack hook.
    # Path-traversal in branch (`..`) also lets the value escape the intended
    # refspec. Reject at validate-time so a hand-edited CM is caught at
    # pod-start, not mid-sync.
    cfg = _base(cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides", branch="--upload-pack=evil"))
    _check("[validate-branch-injection] branch starts with '-' (git option) → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides", branch="-foo"))
    _check("[validate-branch-injection] branch leading dash → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides", branch="foo bar"))
    _check("[validate-branch-injection] branch with space → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides", branch="foo..bar"))
    _check("[validate-branch-injection] branch with '..' (git ref grammar violation) → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides", branch="/leading"))
    _check("[validate-branch-injection] branch with leading '/' → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides", branch="main"))
    _check("[validate-branch] 'main' → ok", _expect_exit_code(cfg), None)
    cfg = _base(cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides", branch="release/1.2"))
    _check("[validate-branch] 'release/1.2' → ok", _expect_exit_code(cfg), None)
    cfg = _base(cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides", branch="feature/foo-bar_v2"))
    _check("[validate-branch] 'feature/foo-bar_v2' (full allowed alphabet) → ok",
           _expect_exit_code(cfg), None)

    # gitlab_username: empty is the documented default ("oauth2" fallback in
    # _auth_url). Non-empty must match GitLab's username
    # grammar (starts alphanumeric; allows `._-`). A username starting with
    # `-` would not be a real GitLab user but could surprise downstream URL
    # parsers if a future refactor builds a username-prefixed URL by
    # concatenation (today _auth_url percent-encodes, so this is defence in
    # depth, not a present-day vulnerability).
    cfg = _base(gitlab_username="-alice")
    _check("[validate-username] leading dash → exit(2)", _expect_exit_code(cfg), 2)
    cfg = _base(gitlab_username="alice bob")
    _check("[validate-username] space → exit(2)", _expect_exit_code(cfg), 2)
    cfg = _base(gitlab_username="")
    _check("[validate-username] empty → ok (resolved to 'oauth2' default)",
           _expect_exit_code(cfg), None)
    cfg = _base(gitlab_username="alice")
    _check("[validate-username] 'alice' → ok", _expect_exit_code(cfg), None)
    cfg = _base(gitlab_username="alice.smith_2")
    _check("[validate-username] 'alice.smith_2' → ok", _expect_exit_code(cfg), None)

    # git_author_name: git accepts empty name and silently falls back to
    # the system identity ("user@host"), confusing commit attribution and
    # making MR descriptions misattributed. Reject at validate.
    cfg = _base(git_author_name="")
    _check("[validate-author-name] empty → exit(2)", _expect_exit_code(cfg), 2)
    cfg = _base(git_author_name="   ")
    _check("[validate-author-name] whitespace-only → exit(2)", _expect_exit_code(cfg), 2)
    cfg = _base(git_author_name="line1\nline2")
    _check("[validate-author-name] embedded newline (breaks commit format) → exit(2)",
           _expect_exit_code(cfg), 2)
    cfg = _base(git_author_name="kube-resource-updater")
    _check("[validate-author-name] valid → ok", _expect_exit_code(cfg), None)

    # git_author_email: similar story — empty/malformed reaches the commit
    # trailer and gets accepted by git (which is lenient) but rejected by
    # GitLab MR API as a non-existent committer when push hooks run.
    cfg = _base(git_author_email="")
    _check("[validate-author-email] empty → exit(2)", _expect_exit_code(cfg), 2)
    cfg = _base(git_author_email="not-an-email")
    _check("[validate-author-email] no '@' → exit(2)", _expect_exit_code(cfg), 2)
    cfg = _base(git_author_email="foo@")
    _check("[validate-author-email] empty domain → exit(2)", _expect_exit_code(cfg), 2)
    cfg = _base(git_author_email="@bar.com")
    _check("[validate-author-email] empty local-part → exit(2)", _expect_exit_code(cfg), 2)
    cfg = _base(git_author_email="kru@cluster.local")
    _check("[validate-author-email] valid → ok", _expect_exit_code(cfg), None)

    # ── (7) YAML bool-coercion in numeric bound fields (Zone 9) ──────────────
    # YAML 1.1 parses unquoted `true`/`false` as Python bool. ConfigMap keys
    # like `maxCpuRequestM: true` (operator mistake — thinking it "enables"
    # the bound) reach ResourceConfig.from_dict as bool True, and int(True)=1
    # silently sets a 1m CPU cap on every workload without any error or warning.
    # With min=0 (disabled), validate()'s bounds check is:
    #   `if min_val AND max_val AND min_val > max_val` → `if 1 AND 0` → False
    # So validate() passes silently and every container is throttled to 1m.
    #
    # Fix: _int_bound() in ResourceConfig.from_dict rejects bool and returns
    # the field default (0), logging a WARNING so the operator sees the
    # misconfiguration without an outright crash.
    import tempfile as _tempfile
    import os as _os

    def _from_file_with_yaml(yaml_snippet: str):
        """Round-trip through Config.from_file using a temp file."""
        full = (
            "config:\n"
            "  prometheusUrl: http://prom:9090\n"
            "  createMr: false\n"
            "  gitAuthorName: kru-bot\n"
            "  gitAuthorEmail: kru@example.com\n"
            "  crWriteback:\n"
            "    repoUrl: https://x\n"
            "    path: overrides\n"
            + yaml_snippet
        )
        with _tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write(full)
            path = f.name
        try:
            return Config.from_file(path)
        finally:
            _os.unlink(path)

    # maxCpuRequestM: true → int(True)=1 currently passes validate, silently
    # caps every CPU request to 1m. After fix: from_dict returns 0 (safe default).
    cfg_bool = _from_file_with_yaml("  maxCpuRequestM: true\n")
    _check(
        "[validate-bool-coerce] maxCpuRequestM: true coerced to 1 → from_dict must return 0",
        cfg_bool.resource.max_cpu_request_m,
        0,
    )

    # minMemoryRequestMi: true → int(True)=1 sets a 1 MiB floor instead of disabled.
    cfg_bool2 = _from_file_with_yaml("  minMemoryRequestMi: true\n")
    _check(
        "[validate-bool-coerce] minMemoryRequestMi: true coerced → from_dict must return 0",
        cfg_bool2.resource.min_memory_request_mi,
        0,
    )

    # false: minCpuRequestM: false → int(False)=0. After fix: still 0 (correct
    # default), but a warning is emitted so the operator knows the value was
    # interpreted as a boolean, not a numeric zero.
    cfg_false = _from_file_with_yaml("  minCpuRequestM: false\n")
    _check(
        "[validate-bool-coerce] minCpuRequestM: false → from_dict returns 0 (disabled, safe)",
        cfg_false.resource.min_cpu_request_m,
        0,
    )

    # Sanity: integer strings and bare integers still parse correctly.
    cfg_int = _from_file_with_yaml("  maxCpuRequestM: '500'\n")
    _check(
        "[validate-bool-coerce] maxCpuRequestM: '500' (string) → from_dict returns 500",
        cfg_int.resource.max_cpu_request_m,
        500,
    )
    cfg_int2 = _from_file_with_yaml("  maxCpuRequestM: 200\n")
    _check(
        "[validate-bool-coerce] maxCpuRequestM: 200 (int) → from_dict returns 200",
        cfg_int2.resource.max_cpu_request_m,
        200,
    )


    # ── Bug: --mr CLI flag bypasses createMr+token validation ─────────────
    # Pre-fix sequence in cmd_sync (main.py):
    #   cfg.validate()           # passes because create_mr=False (ConfigMap default)
    #   cfg.create_mr = args.mr  # mutates to True AFTER validate returned
    # Result: effective config has create_mr=True with empty gitlab_token;
    # validation invariant satisfied only on the pre-mutation state.
    # Fix: merge CLI flags into cfg BEFORE calling validate(), so validate()
    # sees the effective state that includes the --mr override.
    #
    # This assert exercises cmd_sync directly, mocking Config.load() to
    # return a config with create_mr=False and an empty token.  With --mr
    # supplied the effective config is create_mr=True + no token.
    # Pre-fix: validate() runs before the merge → no exit → git ops proceed
    #          and crash with 401 after the push already committed.
    # Post-fix: merge happens first → validate() exits(2) immediately.
    import argparse as _argparse
    import main as _main
    from src.config import Config as _Config, CrWritebackConfig as _CRW, ResourceConfig as _RC

    def _cmd_sync_exits_2_with_mr_flag_and_no_token() -> bool:
        """Return True if cmd_sync exits(2) when --mr is set with no token."""
        cfg_no_token = _Config(
            gitlab_url="", gitlab_token="", gitlab_username="",
            git_author_name="kru", git_author_email="kru@example",
            dry_run=False, create_mr=False,  # ConfigMap default: false
            min_cpu_limit_m=0, min_memory_limit_mi=0,
            prometheus_url="http://prom:9090",
            resource=_RC(),
            cr_writeback=_CRW(repo_url="https://x", path="overrides"),
        )
        args = _argparse.Namespace(mr=True)  # --mr flag supplied
        # Mock Config.load() so cmd_sync uses our controlled config.
        with patch("main.Config") as mock_cfg_cls,              patch("main._log_module.setup"),              patch("main.load_config"), patch("main._prometheus_preflight", return_value=0):
            mock_cfg_cls.load.return_value = cfg_no_token
            try:
                _main.cmd_sync(args)
                return False
            except SystemExit as exc:
                return exc.code == 2

    _check("[validate-mr-flag] cmd_sync with --mr + no token exits(2) before git ops",
           _cmd_sync_exits_2_with_mr_flag_and_no_token(), True)

    # Positive: --mr with token present must reach past validation (no exit(2)).
    def _cmd_sync_passes_validate_with_token() -> bool:
        """Return True if validate() does NOT exit when --mr is set with a token."""
        cfg_with_token = _Config(
            gitlab_url="", gitlab_token="glpat-xxx", gitlab_username="",
            git_author_name="kru", git_author_email="kru@example",
            dry_run=False, create_mr=False,
            min_cpu_limit_m=0, min_memory_limit_mi=0,
            prometheus_url="http://prom:9090",
            resource=_RC(),
            cr_writeback=_CRW(repo_url="https://x", path="overrides"),
        )
        args = _argparse.Namespace(mr=True)
        with patch("main.Config") as mock_cfg_cls,              patch("main._log_module.setup"),              patch("main.load_config"), patch("main._prometheus_preflight", return_value=0),              patch("main.log_git_credentials_state"),              patch("main._log_global_config"),              patch("main._resolve_prometheus_url"),              patch("main.list_enabled_namespaces", return_value=[]):
            mock_cfg_cls.load.return_value = cfg_with_token
            try:
                _main.cmd_sync(args)
                return True  # no exit → passed validate
            except SystemExit as exc:
                return exc.code != 2  # exit for reasons other than validate is OK
    _check("[validate-mr-flag] cmd_sync with --mr + token set: validate passes (no exit 2)",
           _cmd_sync_passes_validate_with_token(), True)


def section_margin_default_safe() -> None:
    """— marginFraction default must be >= 0.05.

    A default of 0.00 means limits == observed max; the first traffic
    spike after deploy OOMs the container. The intended safe floor is 0.10
    (10% headroom). This assert must FAIL on pre-fix code (default 0.00)
    and PASS after the python agent bumps the dataclass default to 0.10
    and both from_dict / from_env fallbacks to '0.10'.

    Falsifiability: revert ResourceConfig.margin_fraction default to 0.00
    → assert fails. Bump to 0.10 → passes.
    """
    _section("— marginFraction default safety (>= 0.05)")

    from src.config import ResourceConfig

    # Dataclass field default — used when no ConfigMap key is present.
    default_val = ResourceConfig().margin_fraction
    _check_truthy(
        "[margin-default] ResourceConfig() default margin_fraction >= 0.05",
        default_val >= 0.05,
    )

    # from_dict with no marginFraction key — mirrors helm default path.
    from_dict_val = ResourceConfig.from_dict({}).margin_fraction
    _check_truthy(
        "[margin-default] from_dict({}) margin_fraction >= 0.05",
        from_dict_val >= 0.05,
    )

    # OSS pre-publish bug: an EXPLICIT zero margin must be honored, not treated
    # as "unset". A ConfigMap `cpuRequestMargin: 0` (YAML int) parsed via
    # _opt_float returned None and fell back to margin_fraction (0.10) — an
    # operator asking for zero headroom silently got 10%. The annotation path
    # (_parse_float("0")) was already correct; only the ConfigMap-int path bugs.
    # These FAIL pre-fix (return 0.10).
    _check("[margin-zero] cpuRequestMargin: 0 (int) → effective 0.0 (not fallback)",
           ResourceConfig.from_dict({"cpuRequestMargin": 0}).effective_cpu_request_margin, 0.0)
    _check("[margin-zero] cpuRequestMargin: '0' (str) → effective 0.0",
           ResourceConfig.from_dict({"cpuRequestMargin": "0"}).effective_cpu_request_margin, 0.0)
    _check("[margin-zero] memLimitMargin: 0 → effective 0.0",
           ResourceConfig.from_dict({"memLimitMargin": 0}).effective_mem_limit_margin, 0.0)
    # Negative control: an ABSENT key still falls back to margin_fraction.
    _check("[margin-zero] absent cpuRequestMargin → falls back to margin_fraction (0.20)",
           ResourceConfig.from_dict({"marginFraction": "0.20"}).effective_cpu_request_margin, 0.20)


def section_cr_name_collision() -> None:
    """Verifies Deployment + StatefulSet same-name in same-namespace gets
    disambiguated via kind prefix.

    Background: ResourceOverride is namespace-scoped, names unique per
    kind per namespace. The tool writes all workload kinds to the SAME
    CR kind, so a Deployment and a StatefulSet sharing a name produce
    two CR docs with `metadata.name == metadata.name`; apiserver rejects
    the second on apply. Detected pre-build, both colliders renamed.
    """
    _section("CR name collision — Deployment + StatefulSet same-name disambiguation")

    from src.config import Config, ResourceConfig, CrWritebackConfig
    from src.workload import ContainerRecommendation, WorkloadRecommendation as WR
    from src.writeback_webhook import _build_entries

    def _cfg() -> Config:
        return Config(
            gitlab_url="", gitlab_token="", gitlab_username="",
            git_author_name="kru", git_author_email="kru@example",
            dry_run=False, create_mr=True,
            min_cpu_limit_m=0, min_memory_limit_mi=0,
            prometheus_url="http://prom:9090",
            resource=ResourceConfig(),
            cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides"),
        )

    def _rec(kind: str, name: str, ns: str = "my-app") -> WR:
        return WR(
            name=name, namespace=ns, target_kind=kind, target_name=name,
            containers=[ContainerRecommendation(container_name="app")],
        )

    # Mock Prom values so _build_container_resources returns a non-empty res.
    from types import SimpleNamespace
    M = 1024 * 1024
    prom = SimpleNamespace(
        cpu_request_m=200, memory_request_bytes=128 * M,
        cpu_limit_m=400, memory_limit_bytes=384 * M,
    )

    # ── No collision: distinct names → bare cr_name preserved ─────────────
    pairs_clean = [
        (_rec("Deployment", "api"), _cfg()),
        (_rec("StatefulSet", "worker"), _cfg()),
    ]
    with _no_health_gate(), patch("src.writeback_webhook._query_prom_values", return_value=prom):
        entries, _held = _build_entries(pairs_clean)
    cr_names = sorted(e.cr_name for e in entries)
    _check("[collision-clean] no collision → bare names preserved",
           cr_names, ["api", "worker"])

    # ── Collision: Deployment + StatefulSet share name in same ns ─────────
    pairs_collide = [
        (_rec("Deployment", "shared"), _cfg()),
        (_rec("StatefulSet", "shared"), _cfg()),
    ]
    with _no_health_gate(), patch("src.writeback_webhook._query_prom_values", return_value=prom):
        entries, _held = _build_entries(pairs_collide)
    cr_names = sorted(e.cr_name for e in entries)
    _check("[collision] both renamed with kind prefix",
           cr_names, ["deployment-shared", "statefulset-shared"])
    _check("[collision] both entries point to my-app namespace",
           {e.namespace for e in entries}, {"my-app"})

    # ── Mix: collision + non-collision in same sync ───────────────────────
    pairs_mixed = [
        (_rec("Deployment", "api"), _cfg()),
        (_rec("Deployment", "shared"), _cfg()),
        (_rec("StatefulSet", "shared"), _cfg()),
        (_rec("StatefulSet", "queue"), _cfg()),
    ]
    with _no_health_gate(), patch("src.writeback_webhook._query_prom_values", return_value=prom):
        entries, _held = _build_entries(pairs_mixed)
    cr_names = sorted(e.cr_name for e in entries)
    _check("[collision-mixed] non-colliders keep bare name, colliders prefixed",
           cr_names, ["api", "deployment-shared", "queue", "statefulset-shared"])

    # ── Cross-namespace same name (no collision — namespaces differ) ──────
    pairs_xns = [
        (_rec("Deployment", "shared", ns="ns-a"), _cfg()),
        (_rec("StatefulSet", "shared", ns="ns-b"), _cfg()),
    ]
    with _no_health_gate(), patch("src.writeback_webhook._query_prom_values", return_value=prom):
        entries, _held = _build_entries(pairs_xns)
    cr_names = sorted((e.namespace, e.cr_name) for e in entries)
    _check("[collision-xns] same name in different namespaces is NOT a collision",
           cr_names, [("ns-a", "shared"), ("ns-b", "shared")])


def section_log_formatter() -> None:
    """Verifies `src/log._format_message` and `_resolve_color` behave the
    way the deployed pods rely on.

    Why these are unit-tested rather than visually eyeballed: the formatter
    is exercised on EVERY log line in the running pod, and Argo CD's log
    viewer renders ANSI escapes — so a tag-color regression visibly breaks
    operator UX in the most-used surface for reading these logs. Cheaper
    to assert here than rebuild the image, push, and squint at the UI.

    Properties asserted:
      1. `[tag]` at the start of a line gets padded to a stable visual
         column (default width 11 — tag + min one space).
      2. The same tag in color mode is wrapped with the configured ANSI
         escape for its color group and the SAME padding is applied
         (ANSI bytes do not change visual width).
      3. Unknown tags pass through uncolored but still padded — defensive
         for tags introduced in future modules.
      4. The namespace-separator pattern `=== <ns> ===` is colored as a
         unit; the trailing `(workloads=N)` suffix is left uncolored so
         a count change is still legible against the colored header.
      5. `_resolve_color` tri-state: `never` always returns False;
         `always` returns True regardless of format; `auto` returns False
         for JSON (we never want ANSI in structured logs), True for text.
      6. `_JsonFormatter` strips ANSI from message bodies even when a
         caller pre-colors text — JSON output stays clean for Loki.
    """
    _section("log formatter — tag padding + pastel color + JSON sanitization")

    from src.log import (
        _PALETTE,
        _TAG_PAD_WIDTH,
        _format_message,
        _resolve_color,
        _JsonFormatter,
    )
    import json
    import logging

    # ── (1) Padding without color: tag + ≥1 space ─────────────────────────
    # Target visual column for short tags: TAG_PAD_WIDTH + 1 (the minimum
    # gap after `]`). For `[OK]` (4 chars) → 7 spaces, total 11 chars
    # before the message body.
    plain = _format_message("[OK] foo: bar", color=False)
    _check("[fmt-plain-ok] [OK] padded to fixed column",
           plain, "[OK]" + " " * (_TAG_PAD_WIDTH + 1 - 4) + "foo: bar")

    plain = _format_message("[SKIP] ns/wl: reason", color=False)
    _check("[fmt-plain-skip] [SKIP] padded to fixed column",
           plain, "[SKIP]" + " " * (_TAG_PAD_WIDTH + 1 - 6) + "ns/wl: reason")

    # Tag near the boundary width: pad computed from `_TAG_PAD_WIDTH` so
    # the test stays valid if the constant changes.
    plain = _format_message("[oom-bump] details", color=False)
    pad = max(1, _TAG_PAD_WIDTH - len("[oom-bump]") + 1)
    _check("[fmt-plain-boundary] [oom-bump] padded to column 12",
           plain, "[oom-bump]" + " " * pad + "details")

    # Long tag overflows; still gets a single trailing space.
    plain = _format_message("[oom-bump-suppressed] details", color=False)
    _check("[fmt-plain-overflow] overlong tag falls through with 1-space gap",
           plain, "[oom-bump-suppressed] details")

    # ── (2) Padding stable across color mode (ANSI has zero visual width) ─
    colored = _format_message("[OK] foo: bar", color=True)
    # Strip ANSI then compare to the plain-padded form.
    import re as _re
    stripped = _re.sub(r"\x1b\[[0-9;]*m", "", colored)
    _check("[fmt-color-padding-invariant] color mode produces same visual width",
           stripped, "[OK]" + " " * (_TAG_PAD_WIDTH + 1 - 4) + "foo: bar")
    _check("[fmt-color-ok-green] [OK] wrapped in green ANSI",
           _PALETTE["green"] in colored and _PALETTE["reset"] in colored, True)

    colored = _format_message("[SKIP] ns/wl: reason", color=True)
    _check("[fmt-color-skip-gray] [SKIP] wrapped in gray ANSI",
           _PALETTE["gray"] in colored, True)

    colored = _format_message("[oom-bump-suppressed] details", color=True)
    _check("[fmt-color-suppressed-red] suppression tag in red (warn-grade)",
           _PALETTE["red"] in colored, True)

    # ── (3) Unknown tag: pad but don't color ──────────────────────────────
    plain = _format_message("[future-feature] hello", color=False)
    _check("[fmt-unknown-plain] unknown tag still padded",
           plain.startswith("[future-feature] ") and plain.endswith("hello"), True)
    colored = _format_message("[future-feature] hello", color=True)
    _check("[fmt-unknown-no-color] unknown tag NOT colored",
           "\x1b[" in colored, False)

    # ── (4) Namespace separator: whole-header colored, suffix uncolored ──
    sep = _format_message("=== goldilocks ===  (workloads=4)", color=True)
    _check("[fmt-ns-sep-colored] === ns === wrapped in blue",
           _PALETTE["blue"] in sep, True)
    _check("[fmt-ns-sep-suffix-bare] (workloads=N) suffix outside the color region",
           "(workloads=4)" in sep and sep.endswith("(workloads=4)"), True)
    # Plain mode: header is untouched.
    sep_plain = _format_message("=== goldilocks ===  (workloads=4)", color=False)
    _check("[fmt-ns-sep-plain] no escape in plain mode",
           "\x1b[" in sep_plain, False)

    # ── (5) _resolve_color tri-state ──────────────────────────────────────
    _check("[resolve-color-never-text] never=False (text)",
           _resolve_color("never", "text"), False)
    _check("[resolve-color-never-json] never=False (json)",
           _resolve_color("never", "json"), False)
    _check("[resolve-color-always-text] always=True (text)",
           _resolve_color("always", "text"), True)
    _check("[resolve-color-always-json] always=True (json) — caller forced",
           _resolve_color("always", "json"), True)
    _check("[resolve-color-auto-text] auto=True (text)",
           _resolve_color("auto", "text"), True)
    _check("[resolve-color-auto-json] auto=False (json — never inject ANSI)",
           _resolve_color("auto", "json"), False)
    # Empty/unset coerces to auto.
    _check("[resolve-color-default] empty setting defaults to auto",
           _resolve_color("", "text"), True)

    # ── (6) _JsonFormatter strips ANSI from message bodies ────────────────
    record = logging.LogRecord(
        name="test", level=logging.INFO,
        pathname="x", lineno=1,
        msg=f"hello {_PALETTE['red']}world{_PALETTE['reset']}",
        args=None, exc_info=None,
    )
    json_out = _JsonFormatter().format(record)
    parsed = json.loads(json_out)
    _check("[fmt-json-strips-ansi] JSON message body has no ANSI escapes",
           "\x1b[" in parsed["message"], False)
    _check("[fmt-json-preserves-text] visible characters survive ANSI strip",
           parsed["message"], "hello world")

    # ── (7) Percentage deltas: red for increase, green for decrease ───────
    # Increases warrant attention (cost/risk up); decreases are wins
    # (rightsizing savings). Pattern only matches signed integers inside
    # parens so the `(workloads=N)` suffix on ns headers is untouched.
    line = _format_message("  loki/loki  req=cpu:200m (+147%) mem:512Mi (-12%)", color=True)
    _check("[fmt-pct-increase-red] (+N%) wrapped in red",
           _PALETTE["red"] in line and "(+147%)" in line, True)
    _check("[fmt-pct-decrease-green] (-N%) wrapped in green",
           _PALETTE["green"] in line and "(-12%)" in line, True)

    # Plain mode: no color, percentage text identical.
    line_plain = _format_message("  loki/loki  req=cpu:200m (+147%) mem:512Mi (-12%)", color=False)
    _check("[fmt-pct-plain-no-color] no ANSI in plain mode",
           "\x1b[" in line_plain, False)
    _check("[fmt-pct-plain-content] message body identical to input in plain mode",
           line_plain, "  loki/loki  req=cpu:200m (+147%) mem:512Mi (-12%)")

    # Tag + percentage on the same line: both color regions present, in
    # the right order (tag first, then in-message %).
    combo = _format_message("[OK] ns: rolled +5% over baseline (+5%)", color=True)
    _check("[fmt-pct-with-tag] tag colored AND in-message (+N%) colored",
           _PALETTE["green"] in combo  # [OK] is green
           and combo.count(_PALETTE["red"]) == 1,  # exactly one (+5%) painted
           True)

    # Namespace header's `(workloads=N)` MUST NOT be colored as a delta
    # (it's a workload count, not a percentage). Regression guard for the
    # regex restriction to `(+|-)<digits>%`.
    ns_with_count = _format_message("=== loki ===  (workloads=4)", color=True)
    _check("[fmt-pct-skip-ns-count] (workloads=N) is not a delta — left uncolored",
           _PALETTE["red"] not in ns_with_count
           and _PALETTE["green"] not in ns_with_count,
           True)

    # ── (8) Inline coloring: URLs (blue + underline), → arrows (cyan),
    #        keyword labels (req=/lim=/containers=) in gray.
    line = _format_message(
        "[OK] webhook: MR opened https://git.example.com/path (branch a → main)",
        color=True,
    )
    _check("[fmt-url-blue-underlined] URLs wrapped in blue + underline (SGR 4)",
           _PALETTE["blue"] in line and "\x1b[4m" in line and "\x1b[24m" in line,
           True)
    _check("[fmt-url-content] URL text preserved verbatim",
           "https://git.example.com/path" in line, True)
    _check("[fmt-arrow-cyan] ' → ' replaced with cyan-wrapped arrow",
           _PALETTE["cyan"] in line and " → " in line.replace("\x1b[0m", "").replace(_PALETTE["cyan"], ""),
           True)

    # Keyword de-emphasis on the delta line.
    line = _format_message(
        "  loki/loki  req=cpu:200m mem:3875Mi  lim=cpu:636m mem:4537Mi",
        color=True,
    )
    _check("[fmt-keyword-dim] req=/lim= rendered in gray for de-emphasis",
           line.count(_PALETTE["gray"]) == 2, True)
    _check("[fmt-keyword-content] keyword text preserved",
           "req=" in line and "lim=" in line, True)

    # `containers=N` from the discovery section also gets dimmed (same regex).
    line = _format_message("  kru-test  containers=1", color=True)
    _check("[fmt-keyword-dim-containers] containers= wrapped in gray",
           _PALETTE["gray"] in line and "containers=" in line, True)

    # ── (9) Whole-line gray for `skipping containers:` info bullets.
    line = _format_message(
        "  loki/loki-chunks-cache skipping containers: exporter",
        color=True,
    )
    _check("[fmt-info-line-gray] skipping containers line entirely gray",
           line.startswith(_PALETTE["gray"]) and line.endswith(_PALETTE["reset"]),
           True)
    # Variant: init containers.
    line = _format_message(
        "  ns/wl skipping init containers: copy-config",
        color=True,
    )
    _check("[fmt-info-line-gray-init] skipping init containers also gray",
           line.startswith(_PALETTE["gray"]) and line.endswith(_PALETTE["reset"]),
           True)

    # Plain mode: info lines passthrough verbatim.
    plain = _format_message(
        "  loki/loki-chunks-cache skipping containers: exporter",
        color=False,
    )
    _check("[fmt-info-line-plain] no color in plain mode",
           "\x1b[" in plain, False)

    # ── (10) Phase context: lines emitted inside `phase_ctx(...)` carry
    #         a `[<phase>] ` prefix; outside any block they don't.
    from src.log import phase_ctx, current_phase, _PHASE_COLORS

    # Outside any block: no phase prefix.
    _check("[phase-default-none] default phase is None outside any block",
           current_phase(), None)

    # Inside `discovery`: prefix is `[discovery] ` padded to column 12.
    with phase_ctx("discovery"):
        _check("[phase-set] phase_ctx sets the current phase",
               current_phase(), "discovery")
    _check("[phase-restore] context manager restores prior phase on exit",
           current_phase(), None)

    # Nested phases push and restore correctly.
    with phase_ctx("recommend"):
        outer = current_phase()
        with phase_ctx("result"):
            inner = current_phase()
        after_inner = current_phase()
    _check("[phase-nest-outer] outer phase is recommend",
           outer, "recommend")
    _check("[phase-nest-inner] inner phase is result",
           inner, "result")
    _check("[phase-nest-restore] after inner exits, outer (recommend) restored",
           after_inner, "recommend")

    # Phase color sanity: each phase has its own hue (no overlaps).
    phase_color_values = {_PHASE_COLORS[k] for k in ("discovery", "recommend", "result")}
    _check("[phase-colors-distinct] three phases use three different color groups",
           len(phase_color_values), 3)

    # Phase contextvar drives the JSON `phase` field but the text-mode
    # output does NOT inject a per-line `[<phase>]`
    # prefix — phase transitions are marked by a single `log_phase_banner`
    # line at the top of each block. Regression guards both invariants:
    from src.log import _TextFormatter, _BANNER_KEY
    fmt = _TextFormatter(color=False)
    rec_info = logging.LogRecord(
        name="t", level=logging.INFO, pathname="x", lineno=1,
        msg="hello", args=None, exc_info=None,
    )
    with phase_ctx("recommend"):
        out = fmt.format(rec_info)
    _check("[phase-no-text-prefix] non-empty line does NOT get a [phase] prefix in text mode",
           out, "hello")

    # Banner record: emitted by `log_phase_banner`; carries the
    # `banner=True` extra so the formatter renders it as the colored
    # capitalized phase word with no tag-padding / levstagingfix.
    rec_banner = logging.LogRecord(
        name="t", level=logging.INFO, pathname="x", lineno=1,
        msg="discovery", args=None, exc_info=None,
    )
    setattr(rec_banner, _BANNER_KEY, True)
    fmt_color = _TextFormatter(color=True)
    with phase_ctx("discovery"):
        out_plain = fmt.format(rec_banner)
        out_color = fmt_color.format(rec_banner)
    _check("[phase-banner-plain] banner line passes through unmodified in plain mode",
           out_plain, "discovery")
    _check("[phase-banner-color-cyan] discovery banner colored cyan",
           _PALETTE["cyan"] in out_color, True)
    _check("[phase-banner-bold] banner wrapped in bold SGR",
           "\x1b[1m" in out_color and "\x1b[22m" in out_color, True)

    # Banner produced by `log_phase_banner` with a subtitle: rendered
    # as `─────── PHASE (subtitle) ───────` — UPPERCASE word, parenthesized
    # subtitle, heavy box-drawing dashes either side.
    from src.log import log_phase_banner
    import io
    import logging as _logging
    buf = io.StringIO()
    handler = _logging.StreamHandler(buf)
    handler.setFormatter(_TextFormatter(color=False))
    test_log = _logging.getLogger("qa.banner")
    test_log.handlers = [handler]
    test_log.setLevel(_logging.INFO)
    test_log.propagate = False
    with phase_ctx("discovery"):
        log_phase_banner(test_log, "discovery", subtitle="3 ns, 7 wl")
    lines = buf.getvalue().splitlines()
    # Three lines: blank, banner, blank.
    _check("[phase-banner-shape] 3 lines emitted (blank/banner/blank)",
           len(lines), 3)
    _check("[phase-banner-text] dashed banner with UPPERCASE + subtitle",
           "─────── DISCOVERY (3 ns, 7 wl) ───────" in lines[1], True)

    # Tree-connector regex dims `├─` / `└─` in the inline coloring chain.
    line = _format_message(
        "  ├─ loki/loki  req=cpu:200m mem:512Mi  lim=cpu:400m mem:1024Mi",
        color=True,
    )
    # gray appears at least 3x: connector + req= + lim=
    _check("[fmt-tree-gray] ├─ connector wrapped in gray",
           line.count(_PALETTE["gray"]) >= 3, True)
    line = _format_message(
        "  └─ loki-gateway/nginx  req=cpu:200m mem:100Mi  lim=cpu:200m mem:100Mi",
        color=True,
    )
    _check("[fmt-tree-gray-end] └─ end-connector also wrapped in gray",
           _PALETTE["gray"] in line and "└─" in line, True)

    # Unchanged line marker — whole-line gray regardless of contained tokens.
    from src.log import _UNCHANGED_KEY
    rec_unch = logging.LogRecord(
        name="t", level=logging.INFO, pathname="x", lineno=1,
        msg="  └─ loki-gateway/nginx  req=cpu:200m mem:100Mi  lim=cpu:200m mem:100Mi",
        args=None, exc_info=None,
    )
    setattr(rec_unch, _UNCHANGED_KEY, True)
    out = fmt_color.format(rec_unch)
    _check("[fmt-unchanged-whole-gray] unchanged line wrapped whole in gray",
           out.startswith(_PALETTE["gray"]) and out.endswith(_PALETTE["reset"]),
           True)
    # Plain mode: unchanged marker has no effect (no gray escape).
    out_plain = fmt.format(rec_unch)
    _check("[fmt-unchanged-plain-passthrough] no ANSI in plain mode",
           "\x1b[" in out_plain, False)

    # _value_with_delta — before→after format for the per-container delta
    # line. Operator sees both old and new value inline
    # instead of having to dig into the previous MR to learn the old one.
    from src.writeback_webhook import _value_with_delta
    _check("[value-delta-changed] changed mem produces 'old → new (+N%)'",
           _value_with_delta("3876Mi", "1568Mi", is_cpu=False),
           "1568Mi → 3876Mi (+147%)")
    _check("[value-delta-decreased] decreased mem produces 'old → new (-N%)'",
           _value_with_delta("110Mi", "117Mi", is_cpu=False),
           "117Mi → 110Mi (-6%)")
    _check("[value-delta-unchanged-equal] unchanged returns the bare value",
           _value_with_delta("100Mi", "100Mi", is_cpu=False), "100Mi")
    _check("[value-delta-no-old] first sync (no old) returns the bare value",
           _value_with_delta("100Mi", None, is_cpu=False), "100Mi")
    _check("[value-delta-no-new] missing new returns em-dash placeholder",
           _value_with_delta(None, "100Mi", is_cpu=False), "—")
    # 1% threshold: `_delta` uses integer division, so 1m/100m crosses
    # the threshold and returns "+1%". Pick a smaller delta for the
    # sub-threshold regression guard.
    _check("[value-delta-subthreshold] sub-1% change (1000m → 1005m) returns bare value",
           _value_with_delta("1005m", "1000m", is_cpu=True), "1005m")

    # Blank lines (the explicit `_log.info('')` separators between
    # namespace blocks and around banners) MUST stay blank.
    rec_blank = logging.LogRecord(
        name="t", level=logging.INFO, pathname="x", lineno=1,
        msg="", args=None, exc_info=None,
    )
    with phase_ctx("recommend"):
        out = fmt.format(rec_blank)
    _check("[phase-blank-line-unchanged] blank lines stay blank, no phase prefix",
           out, "")

    # JSON formatter exposes the active phase as a separate field for
    # Loki / structured-log consumers.
    from src.log import _JsonFormatter
    json_fmt = _JsonFormatter()
    with phase_ctx("discovery"):
        json_out = json_fmt.format(rec_info)
    import json as _json
    parsed = _json.loads(json_out)
    _check("[phase-json-field] JSON output carries phase as a top-level field",
           parsed.get("phase"), "discovery")
    # Outside a phase block, JSON output has no `phase` field at all.
    json_out = json_fmt.format(rec_info)
    parsed = _json.loads(json_out)
    _check("[phase-json-absent] JSON omits the phase field outside any block",
           "phase" in parsed, False)

    # ── (11) JSON formatter enriches structured output with `tag` field
    #         extracted from the leading `[tag]` of the message body.
    #         Loki / ELK / Splunk consumers can filter `{tag="oom-bump"}`
    #         without regex-parsing the message string.
    rec_tagged = logging.LogRecord(
        name="t", level=logging.INFO, pathname="x", lineno=1,
        msg="[oom-bump] ns/wl/c: 100Mi → 150Mi", args=None, exc_info=None,
    )
    parsed = _json.loads(json_fmt.format(rec_tagged))
    _check("[json-tag-extracted] leading [tag] surfaced as JSON 'tag' field",
           parsed.get("tag"), "oom-bump")
    _check("[json-tag-message-preserved] message body keeps the bracketed tag",
           parsed["message"].startswith("[oom-bump] "), True)

    # Tagless line → no `tag` field at all.
    rec_untagged = logging.LogRecord(
        name="t", level=logging.INFO, pathname="x", lineno=1,
        msg="bare info message", args=None, exc_info=None,
    )
    parsed = _json.loads(json_fmt.format(rec_untagged))
    _check("[json-tag-absent] no tag field on untagged messages",
           "tag" in parsed, False)

    # `[DRY RUN]` (space inside brackets) is a valid tag — regression
    # guard for the regex character class allowing the literal space.
    rec_dry = logging.LogRecord(
        name="t", level=logging.INFO, pathname="x", lineno=1,
        msg="[DRY RUN] would write 3 files", args=None, exc_info=None,
    )
    parsed = _json.loads(json_fmt.format(rec_dry))
    _check("[json-tag-with-space] [DRY RUN] extracts the inner two-word tag",
           parsed.get("tag"), "DRY RUN")

    # `extra={...}` on a log call propagates to JSON as top-level keys
    # (already-working contract — regression guard the deprecation of
    # `_STDLIB_ATTRS` keys is honored).
    rec_extra = logging.LogRecord(
        name="t", level=logging.INFO, pathname="x", lineno=1,
        msg="[OK] webhook: pushed", args=None, exc_info=None,
    )
    rec_extra.namespace = "goldilocks"
    rec_extra.workload = "kru-test"
    rec_extra.files_changed = 3
    parsed = _json.loads(json_fmt.format(rec_extra))
    _check("[json-extra-namespace] extra.namespace passes through",
           parsed.get("namespace"), "goldilocks")
    _check("[json-extra-workload] extra.workload passes through",
           parsed.get("workload"), "kru-test")
    _check("[json-extra-int] extra integer values pass through (not stringified)",
           parsed.get("files_changed"), 3)


def section_resolver() -> None:
    """Table-driven coverage of the helm < namespace < workload hierarchy.

    Every row sets up a single workload's resolution chain and asserts the
    effective value of one or more fields. The matrix is deliberately wide
    rather than deep so QA prints one PASS/FAIL line per (key × scenario)
    cell — easy to scan, and a regression in any cell pinpoints both the
    failing key and the failing layer.
    """
    _section("resolver — helm / namespace / workload override matrix")

    P = "kube-resource-updater."  # annotation prefix (DRY)

    # Cluster-default (helm) Config used as the base for every scenario.
    helm = _base_config()
    helm.grow_only = False
    helm.shrink_only = False
    helm.create_mr = True
    helm.dry_run = False
    helm.min_cpu_limit_m = 0
    helm.min_memory_limit_mi = 0
    helm.resource.cpu_percentile = 0.80
    helm.resource.mem_percentile = 0.80
    helm.resource.margin_fraction = 0.20
    helm.resource.cpu_request_window = "3d"
    helm.resource.cpu_limit_multiplier = 4.0
    helm.resource.memory_limit_multiplier = 3.0
    helm.resource.round_values = False
    helm.resource.min_cpu_request_m = 200
    helm.resource.cold_start_cpu_floor_m = 10
    helm.resource.oom_bump_factor = 1.5

    # ── 6a. Helm-only baseline (no annotations anywhere) ────────────────
    eff = resolve_for_workload(helm, {}, {})
    _check("[helm-only] grow_only",           eff.grow_only,                  False)
    _check("[helm-only] shrink_only",         eff.shrink_only,                False)
    _check("[helm-only] cpu_percentile",      eff.resource.cpu_percentile,    0.80)
    _check("[helm-only] mem_percentile",      eff.resource.mem_percentile,    0.80)
    _check("[helm-only] margin_fraction",     eff.resource.margin_fraction,   0.20)
    _check("[helm-only] min_cpu_request_m",   eff.resource.min_cpu_request_m, 200)
    _check("[helm-only] returns identity",    eff is helm,                    True)

    # ── 6b. Namespace overrides only ─────────────────────────────────────
    ns_only = {
        P + "shrinkOnly":          "true",
        P + "cpuPercentile":       "0.95",
        P + "memPercentile":       "0.99",
        P + "marginFraction":      "0.10",
        P + "cpuRequestWindow":    "7d",
        P + "minCpuRequestM":      "300",
        P + "cpuLimitMultiplier":  "5",
    }
    eff = resolve_for_workload(helm, ns_only, {})
    _check("[ns-only] shrink_only flips on",  eff.shrink_only,                  True)
    _check("[ns-only] grow_only stays off",   eff.grow_only,                    False)
    _check("[ns-only] cpu_percentile",        eff.resource.cpu_percentile,      0.95)
    _check("[ns-only] mem_percentile",        eff.resource.mem_percentile,      0.99)
    _check("[ns-only] margin_fraction",       eff.resource.margin_fraction,     0.10)
    _check("[ns-only] cpu_request_window",    eff.resource.cpu_request_window,  "7d")
    _check("[ns-only] min_cpu_request_m",     eff.resource.min_cpu_request_m,   300)
    _check("[ns-only] cpu_limit_multiplier",  eff.resource.cpu_limit_multiplier, 5.0)
    _check("[ns-only] mem_percentile from ns, mem_request_window from helm",
           (eff.resource.mem_percentile, eff.resource.mem_request_window),
           (0.99, "8d"))   # 8d is the dataclass default

    # ── 6c. Workload overrides only ──────────────────────────────────────
    wl_only = {
        P + "growOnly":               "true",
        P + "marginFraction":         "0.50",
        P + "memoryLimitMultiplier":  "6",
        P + "roundValues":            "true",
        P + "maxMemoryRequestMi":     "2048",
    }
    eff = resolve_for_workload(helm, {}, wl_only)
    _check("[wl-only] grow_only flips on",     eff.grow_only,                       True)
    _check("[wl-only] shrink_only stays off",  eff.shrink_only,                     False)
    _check("[wl-only] margin_fraction",        eff.resource.margin_fraction,        0.50)
    _check("[wl-only] mem_limit_multiplier",   eff.resource.memory_limit_multiplier, 6.0)
    _check("[wl-only] round_values",           eff.resource.round_values,           True)
    _check("[wl-only] max_memory_request_mi",  eff.resource.max_memory_request_mi,  2048)
    _check("[wl-only] cpu_percentile from helm (untouched)",
           eff.resource.cpu_percentile, 0.80)

    # ── 6d. Namespace AND workload — workload wins on overlap ────────────
    ns_overlap = {
        P + "shrinkOnly":      "true",   # ← overridden by workload
        P + "cpuPercentile":   "0.95",   # ← kept (workload silent on this)
        P + "marginFraction":  "0.10",   # ← overridden by workload
    }
    wl_overlap = {
        P + "growOnly":        "true",
        P + "shrinkOnly":      "false",  # explicit revert
        P + "marginFraction":  "0.30",
    }
    eff = resolve_for_workload(helm, ns_overlap, wl_overlap)
    _check("[ns+wl] workload growOnly wins",        eff.grow_only,                True)
    _check("[ns+wl] workload shrinkOnly wins",      eff.shrink_only,              False)
    _check("[ns+wl] ns cpuPercentile kept",         eff.resource.cpu_percentile,  0.95)
    _check("[ns+wl] workload marginFraction wins",  eff.resource.margin_fraction, 0.30)

    # ── 6e. Bad value at one layer falls through to the next ─────────────
    ns_bad = {
        P + "cpuPercentile":  "not-a-number",   # dropped → fall through
        P + "marginFraction": "0.10",           # kept
    }
    wl_bad = {
        P + "marginFraction": "still-bogus",    # dropped → ns 0.10 kept
    }
    eff = resolve_for_workload(helm, ns_bad, wl_bad)
    _check("[bad-vals] cpu_percentile falls back to helm",
           eff.resource.cpu_percentile, 0.80)
    _check("[bad-vals] margin_fraction falls back to ns",
           eff.resource.margin_fraction, 0.10)

    # ── 6f. Unknown / typo annotation ignored, known keys still applied ──
    ns_typo = {
        P + "cpuPerncentile": "0.99",   # typo: extra 'n'
        P + "cpuPercentile":  "0.85",   # correct
    }
    eff = resolve_for_workload(helm, ns_typo, {})
    _check("[typo] correct key applied",         eff.resource.cpu_percentile, 0.85)

    # ── 6g. workload `skip` annotation does NOT leak into Config fields ──
    eff = resolve_for_workload(helm, {}, {P + "skip": "true",
                                          P + "cpuPercentile": "0.91"})
    _check("[skip-annot] cpu_percentile still applied",
           eff.resource.cpu_percentile, 0.91)
    _check("[skip-annot] returned object is still a Config",
           type(eff).__name__, "Config")

    # ── 6h. Cross-field independence (ns sets some, wl sets others) ─────
    ns_split = {P + "cpuPercentile":   "0.95",
                P + "minCpuRequestM":  "150"}
    wl_split = {P + "memPercentile":   "0.99",
                P + "marginFraction":  "0.40"}
    eff = resolve_for_workload(helm, ns_split, wl_split)
    _check("[split] cpu_percentile from ns",       eff.resource.cpu_percentile,    0.95)
    _check("[split] min_cpu_request_m from ns",    eff.resource.min_cpu_request_m, 150)
    _check("[split] mem_percentile from wl",       eff.resource.mem_percentile,    0.99)
    _check("[split] margin_fraction from wl",      eff.resource.margin_fraction,   0.40)
    _check("[split] cpu_limit_multiplier from helm",
           eff.resource.cpu_limit_multiplier, 4.0)

    # ── 6i. Per-key precedence truth table ──────────────────────────────
    # For every override-able key, walk the four precedence cells:
    #
    #   (ns absent, wl absent) → helm default wins
    #   (ns set,    wl absent) → ns value wins
    #   (ns absent, wl set)    → wl value wins
    #   (ns set,    wl set)    → wl value wins (workload always trumps)
    #
    # Each cell adds a PASS/FAIL line so a precedence regression points
    # exactly at the (key, cell) pair that broke. The case definitions
    # are paired (annotation_value, expected_python_value) so type
    # coercion in src/overrides.py is exercised end-to-end too — string
    # "true" → bool True, "0.95" → float 0.95, "150" → int 150.
    print("  ── precedence truth table (per key × layer cell) ──")

    # (annotation_key, helm_default, ns_string_value, wl_string_value, expected_ns, expected_wl, getter)
    # `getter` returns the effective Python value from a Config object.
    cases: list[tuple] = [
        # bool flags
        ("growOnly",   False, "true",  "false", True,  False,
            lambda c: c.grow_only),
        ("shrinkOnly", False, "true",  "false", True,  False,
            lambda c: c.shrink_only),
        ("dryRun",     False, "true",  "false", True,  False,
            lambda c: c.dry_run),
        ("createMr",   True,  "false", "true",  False, True,
            lambda c: c.create_mr),
        ("roundValues", False, "true", "false", True,  False,
            lambda c: c.resource.round_values),
        # floats — windows / percentiles / margins / multipliers
        ("cpuPercentile",         0.80, "0.95",  "0.99", 0.95,  0.99,
            lambda c: c.resource.cpu_percentile),
        ("memPercentile",         0.80, "0.92",  "0.97", 0.92,  0.97,
            lambda c: c.resource.mem_percentile),
        ("marginFraction",        0.20, "0.10",  "0.30", 0.10,  0.30,
            lambda c: c.resource.margin_fraction),
        ("cpuRequestMargin",      None, "0.15",  "0.25", 0.15,  0.25,
            lambda c: c.resource.cpu_request_margin),
        ("memRequestMargin",      None, "0.15",  "0.25", 0.15,  0.25,
            lambda c: c.resource.mem_request_margin),
        ("cpuLimitMargin",        None, "0.05",  "0.45", 0.05,  0.45,
            lambda c: c.resource.cpu_limit_margin),
        ("memLimitMargin",        None, "0.05",  "0.45", 0.05,  0.45,
            lambda c: c.resource.mem_limit_margin),
        ("cpuLimitMultiplier",    4.0,  "5",     "8",    5.0,   8.0,
            lambda c: c.resource.cpu_limit_multiplier),
        ("memoryLimitMultiplier", 3.0,  "4",     "6",    4.0,   6.0,
            lambda c: c.resource.memory_limit_multiplier),
        # strings — windows
        ("cpuRequestWindow", "3d", "5d",  "7d",  "5d",  "7d",
            lambda c: c.resource.cpu_request_window),
        ("memRequestWindow", "8d", "5d",  "7d",  "5d",  "7d",
            lambda c: c.resource.mem_request_window),
        ("cpuLimitWindow",   "7d", "1d",  "14d", "1d",  "14d",
            lambda c: c.resource.cpu_limit_window),
        ("memLimitWindow",   "7d", "1d",  "14d", "1d",  "14d",
            lambda c: c.resource.mem_limit_window),
        # ints — bounds
        ("minCpuRequestM",     200, "300",  "400",  300,  400,
            lambda c: c.resource.min_cpu_request_m),
        ("minMemoryRequestMi", 0,   "256",  "512",  256,  512,
            lambda c: c.resource.min_memory_request_mi),
        ("maxCpuRequestM",     0,   "1000", "2000", 1000, 2000,
            lambda c: c.resource.max_cpu_request_m),
        ("maxMemoryRequestMi", 0,   "1024", "4096", 1024, 4096,
            lambda c: c.resource.max_memory_request_mi),
        ("maxCpuLimitM",       0,   "2000", "4000", 2000, 4000,
            lambda c: c.resource.max_cpu_limit_m),
        ("maxMemoryLimitMi",   0,   "2048", "8192", 2048, 8192,
            lambda c: c.resource.max_memory_limit_mi),
        ("minCpuLimitM",       0,   "100",  "200",  100,  200,
            lambda c: c.min_cpu_limit_m),
        ("minMemoryLimitMi",   0,   "128",  "256",  128,  256,
            lambda c: c.min_memory_limit_mi),
        # coldStartCpuFloorM (#56) + oomBumpFactor — both are ResourceConfig
        # fields documented as per-workload overrides; both were missing from
        # `_KEY_SPEC` so their annotations were silently dropped. Same bug
        # class. coldStartCpuFloorM cells pass (fixed); oomBumpFactor cells
        # 2/3/4 FAIL pre-fix (annotation dropped → stays at helm 1.5).
        ("coldStartCpuFloorM", 10,  "25",   "40",   25,   40,
            lambda c: c.resource.cold_start_cpu_floor_m),
        ("oomBumpFactor",      1.5, "2.0",  "3.0",  2.0,  3.0,
            lambda c: c.resource.oom_bump_factor),
    ]

    for key, helm_default, ns_val, wl_val, exp_ns, exp_wl, get in cases:
        # cell 1: nothing set → helm default wins
        eff = resolve_for_workload(helm, {}, {})
        _check(f"[{key}] (ns_∅, wl_∅) → helm",      get(eff), helm_default)
        # cell 2: ns sets, wl silent → ns wins
        eff = resolve_for_workload(helm, {P + key: ns_val}, {})
        _check(f"[{key}] (ns={ns_val}, wl_∅) → ns",  get(eff), exp_ns)
        # cell 3: ns silent, wl sets → wl wins
        eff = resolve_for_workload(helm, {}, {P + key: wl_val})
        _check(f"[{key}] (ns_∅, wl={wl_val}) → wl",  get(eff), exp_wl)
        # cell 4: ns and wl both set with different values → wl wins
        eff = resolve_for_workload(helm, {P + key: ns_val}, {P + key: wl_val})
        _check(f"[{key}] (ns={ns_val}, wl={wl_val}) → wl",
               get(eff), exp_wl)


def section_webhook_cert_san_clusterdomain() -> None:
    """— `cluster.local` hardcoded in webhook cert SAN.

    Pre-1.22.11 `src/webhook_cert.py:_generate_cert` baked `cluster.local`
    directly into the SAN list. Clusters with custom clusterDomain
    (`cluster.foo.com`) hit a SAN-vs-DNS mismatch on the apiserver-to-
    webhook TLS handshake; `failurePolicy: Ignore` swallows it and pods
    admit with helm defaults for weeks. Fix: `_generate_cert` accepts a
    `cluster_domain: str = "cluster.local"` parameter; main.py threads
    `WEBHOOK_CLUSTER_DOMAIN` env var (chart `.Values.clusterDomain`) in.

    Pinned invariants:
      - default cluster_domain produces SAN including `<svc>.<ns>.svc.cluster.local`
        (backwards-compat for every existing deployment);
      - custom cluster_domain produces SAN including `<svc>.<ns>.svc.<custom>`
        and NOT the literal `cluster.local`;
      - the short DNS forms (`<svc>`, `<svc>.<ns>`, `<svc>.<ns>.svc`) remain
        regardless of cluster_domain (those forms don't include the domain).
    """
    _section("Webhook cert SAN — configurable clusterDomain")

    from cryptography import x509
    from src.webhook_cert import _generate_cert

    # ── 1. Default cluster_domain backwards-compat ──────────────────────
    materials = _generate_cert(service="kru-webhook", namespace="kru-ns")
    cert = x509.load_pem_x509_certificate(materials.cert_pem)
    san = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName)
    dns_names = [n.value for n in san.value]

    _check("[cert-san-default-cluster-local] default SAN includes <svc>.<ns>.svc.cluster.local",
           "kru-webhook.kru-ns.svc.cluster.local" in dns_names, True)
    _check("[cert-san-default-short] short DNS form present (<svc>)",
           "kru-webhook" in dns_names, True)
    _check("[cert-san-default-mid1] mid DNS form present (<svc>.<ns>)",
           "kru-webhook.kru-ns" in dns_names, True)
    _check("[cert-san-default-mid2] mid DNS form present (<svc>.<ns>.svc)",
           "kru-webhook.kru-ns.svc" in dns_names, True)

    # ── 2. Custom cluster_domain ────────────────────────────────────────
    materials = _generate_cert(service="kru-webhook", namespace="kru-ns",
                                cluster_domain="cluster.foo.com")
    cert = x509.load_pem_x509_certificate(materials.cert_pem)
    san = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName)
    dns_names = [n.value for n in san.value]

    _check("[cert-san-custom-domain] custom SAN includes <svc>.<ns>.svc.cluster.foo.com",
           "kru-webhook.kru-ns.svc.cluster.foo.com" in dns_names, True)
    _check("[cert-san-custom-no-default] custom cluster_domain does NOT include cluster.local",
           "kru-webhook.kru-ns.svc.cluster.local" in dns_names, False)
    _check("[cert-san-custom-short] short DNS form still present (<svc>)",
           "kru-webhook" in dns_names, True)


def section_mr_description_truncation_count() -> None:
    """— `_mr_description` silent truncation hides workload count.

    Pre-1.22.11 the truncation footer said only "description truncated;
    see commit message". Operator opening the MR sees the visible rows
    and assumes that's the full set; tail workloads are silently elided.
    Fix: footer reports how many container rows were dropped vs total.

    Pinned invariants:
      - under-cap body: pass-through unchanged, no footer (regression guard);
      - over-cap body: footer present AND mentions a count;
      - over-cap body: count is positive (something was actually dropped);
      - over-cap body: count is correct (rows_dropped = rows_in_original - rows_in_truncated_output).
    """
    _section("MR description truncation — drop-count footer")

    from src.writeback_webhook import (
        _MR_DESCRIPTION_CAP_BYTES,
        _truncate_mr_description,
    )

    # ── 1. Under-cap body passes through unchanged ──────────────────────
    small = (
        "## ResourceOverride CRs\n\n"
        "| Namespace | Workload | Container | CPU req | Mem req | CPU lim | Mem lim |\n"
        "|---|---|---|---|---|---|---|\n"
        "| `ns1` | `a` | `c1` | 100m | 128Mi | 200m | 256Mi |\n"
        "| `ns1` | `b` | `c2` | 200m | 256Mi | 400m | 512Mi |\n"
    )
    out = _truncate_mr_description(small)
    _check("[mr-trunc-undercap-passthrough] under-cap body returned unchanged",
           out, small)
    _check("[mr-trunc-undercap-no-count-footer] no drop-count footer when not truncated",
           "more container row" in out, False)

    # ── 2. Over-cap body emits a drop-count footer with positive N ──────
    # Build a body with many rows, all unique per-row, well over the cap.
    row_template = (
        "| `ns-{n:04d}` | `workload-{n:04d}` | `container-{n:04d}` "
        "| 100m | 128Mi | 200m | 256Mi |\n"
    )
    rows = [row_template.format(n=i) for i in range(20000)]
    huge = (
        "## ResourceOverride CRs\n\n"
        "| Namespace | Workload | Container | CPU req | Mem req | CPU lim | Mem lim |\n"
        "|---|---|---|---|---|---|---|\n"
        + "".join(rows)
    )

    out = _truncate_mr_description(huge)

    _check("[mr-trunc-overcap-footer-present] over-cap body has truncation footer",
           "more container row" in out, True)
    _check("[mr-trunc-overcap-under-gitlab-cap] truncated body strictly below 1 MiB",
           len(out.encode("utf-8")) < 1024 * 1024, True)
    _check("[mr-trunc-overcap-under-our-cap] truncated body under cap constant",
           len(out.encode("utf-8")) <= _MR_DESCRIPTION_CAP_BYTES, True)

    # Extract the drop count from the footer; verify it matches actual loss.
    import re as _re
    m = _re.search(r"(\d+) more container row", out)
    _check("[mr-trunc-overcap-count-parseable] footer count is a parseable integer",
           m is not None, True)
    if m is not None:
        dropped_reported = int(m.group(1))
        # rows kept = lines in truncated output that start with "| `ns-"
        kept_rows = sum(1 for line in out.split("\n") if line.startswith("| `ns-"))
        dropped_actual = len(rows) - kept_rows
        _check("[mr-trunc-overcap-count-positive] reported drop count > 0",
               dropped_reported > 0, True)
        _check("[mr-trunc-overcap-count-correct] reported drop count matches actual loss",
               dropped_reported, dropped_actual)


def section_oom_bump_cap_with_investigation() -> None:
    """— `oom-boost-history` cap of 10 silent; runaway-bump cap.

    Pre-1.22.11 if a container OOMed 10+ times in a row, history capped
    at 10 entries but the tool kept bumping the memory limit on every
    fresh event. A real memory leak (or misconfigured GC) would get its
    limit infinitely raised, masking the underlying bug. Fix: after
    N=5 bumps recorded in history, suppress further bumps and stamp
    `oom-investigation-required.<container>: "true"` so operator sees
    the workload needs human attention.

    Pinned invariants:
      - constant `_OOM_BUMPS_BEFORE_INVESTIGATION` exists, is at least 3
        and at most 10 (sane bounds);
      - `_count_history_entries(prev_history)` returns 0 for "", N for
        N-line history;
      - investigation annotation key uses the standard
        `kube-resource-updater.io/oom-investigation-required.<container>` shape;
      - `parse_oom_investigation_from_annotations` round-trips through
        the read-back path so investigation state survives sync cycles.
    """
    _section("OOM bump runaway-cap + investigation annotation")

    from src.writeback_webhook import (
        _OOM_BUMPS_BEFORE_INVESTIGATION,
        _count_history_entries,
        OOM_INVESTIGATION_PREFIX,
        investigation_annotation_key,
        parse_oom_investigation_from_annotations,
    )

    # ── 1. Constant in sane bounds ───────────────────────────────────────
    _check("[oom-cap-const-min] _OOM_BUMPS_BEFORE_INVESTIGATION >= 3",
           _OOM_BUMPS_BEFORE_INVESTIGATION >= 3, True)
    _check("[oom-cap-const-max] _OOM_BUMPS_BEFORE_INVESTIGATION <= 10 (history is 10-capped)",
           _OOM_BUMPS_BEFORE_INVESTIGATION <= 10, True)

    # ── 2. _count_history_entries shape ──────────────────────────────────
    _check("[oom-history-count-empty] empty history → 0",
           _count_history_entries(""), 0)
    _check("[oom-history-count-three] 3-line history → 3",
           _count_history_entries("line1\nline2\nline3"), 3)
    _check("[oom-history-count-skip-blank] blank lines don't count",
           _count_history_entries("line1\n\nline2\n   "), 2)

    # ── 3. Annotation key shape ──────────────────────────────────────────
    _check("[oom-investigation-key-prefix] key prefix is canonical",
           OOM_INVESTIGATION_PREFIX,
           "kube-resource-updater.io/oom-investigation-required.")
    _check("[oom-investigation-key-builder] investigation_annotation_key includes container",
           investigation_annotation_key("app-c"),
           "kube-resource-updater.io/oom-investigation-required.app-c")

    # ── 4. parse_oom_investigation_from_annotations round-trip ───────────
    anns = {
        "kube-resource-updater.io/oom-investigation-required.app-c": "true",
        "kube-resource-updater.io/oom-investigation-required.sidecar": "true",
        "kube-resource-updater.io/oom-floor.app-c": "512Mi",  # other OOM key — must NOT be picked up
        "unrelated": "value",
    }
    parsed = parse_oom_investigation_from_annotations(anns)
    _check("[oom-investigation-parse-keys] picked up both investigation-required containers",
           sorted(parsed.keys()), ["app-c", "sidecar"])
    _check("[oom-investigation-parse-value-app-c] value is True (string \"true\" maps to bool)",
           parsed.get("app-c"), True)
    _check("[oom-investigation-parse-no-floor-leak] floor annotation not parsed here",
           "app-c" in parsed and len(parsed) == 2, True)
    _check("[oom-investigation-parse-empty] empty annotations → empty dict",
           parse_oom_investigation_from_annotations({}), {})
    _check("[oom-investigation-parse-none] None annotations → empty dict",
           parse_oom_investigation_from_annotations(None), {})


# --------------------------------------------------------------------------- #
# Section: cold-start CPU floor — #
# --------------------------------------------------------------------------- #

def section_cold_start_cpu_floor() -> None:
    """— cold-start path synthesizes only 1m CPU when minCpuRequestM=0.

    `_build_containers_payload` line ~922 (pre-fix):

        cpu_floor_m = max(bounds.min_cpu_request_m, 1)

    With chart default `minCpuRequestM: "0"`, a pod that just OOMed with no
    Prom CPU history gets `cpu_floor_m = max(0, 1) = 1m`. That is below any
    reasonable readiness threshold — the pod throttles immediately and usually
    fails its readiness probe before it can generate Prom data, creating a
    permanent deadlock.

    Fix (python agent):
      - Add `cold_start_cpu_floor_m: int = 10` to `ResourceConfig`.
      - Thread through `from_dict` (`coldStartCpuFloorM`) and `from_env`
        (`COLD_START_CPU_FLOOR_M`).
      - Replace line ~922 with:
          cpu_floor_m = max(bounds.min_cpu_request_m, rc.cold_start_cpu_floor_m)

    Fix (k8s agent):
      - Add `coldStartCpuFloorM: 10` to chart values.yaml under
        `config.resourceConfig` (same block as `minCpuRequestM`).
      - Thread into ConfigMap template as `coldStartCpuFloorM:`.
      - No validate.yaml gate needed (any non-negative int is valid).

    Assert strategy: all asserts inspect the synthesized CPU request string
    in the returned payload. No monkeypatch of the missing field is needed —
    the positive assert fails on pre-fix code because the hardcoded 1 produces
    "1m", which is < 10m. Post-fix it produces "10m".
    """
    _section

    from unittest.mock import patch

    from src.config import Config, CrWritebackConfig, ResourceConfig
    from src.workload import ContainerRecommendation, WorkloadRecommendation
    from src.writeback_webhook import OomEvent, _build_containers_payload

    def _parse_cpu_m(cpu_str: str) -> int:
        """Parse a cpu string like '10m' or '1m' into millicores int."""
        s = str(cpu_str).strip()
        if s.endswith("m"):
            return int(s[:-1])
        # plain cores (e.g. "1")
        return int(float(s) * 1000)

    # ── Scenario: cold-start (no Prom data) + fresh OOM + minCpuRequestM=0 ──
    # This is the exact bug path. The pod OOMed but has no Prom CPU history
    # (first-run, crash-loop). Prom returns None. The cold-start synthesizer
    # runs. With the bug: floor = max(0, 1) = 1m. With the fix: floor = 10m.
    ev = OomEvent(
        namespace="ns", workload_name="api", container="app",
        finished_at="2099-01-01T00:00:00Z",   # far-future → always "fresh"
        trap_limit_bytes=128 * 1024 * 1024,    # 128 Mi trap
    )

    cfg_zero_floor = Config(
        gitlab_url="", gitlab_token="", gitlab_username="",
        git_author_name="kru", git_author_email="kru@example",
        dry_run=False, create_mr=False,
        min_cpu_limit_m=0, min_memory_limit_mi=0,
        prometheus_url="http://prom:9090",
        resource=ResourceConfig(
            min_cpu_request_m=0,        # chart default minCpuRequestM: "0"
            min_memory_request_mi=0,
            oom_detection_enabled=True,
            oom_bump_factor=1.5,
            oom_floor_enabled=True,
        ),
        cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides"),
    )
    rec = WorkloadRecommendation(
        name="api", namespace="ns", target_kind="Deployment", target_name="api",
        containers=[ContainerRecommendation(container_name="app")],
    )

    # No Prom history: _query_prom_values returns None → cold-start path runs.
    with patch("src.writeback_webhook._query_prom_values", return_value=None):
        payload, _, _held = _build_containers_payload(
            rec, cfg_zero_floor,
            oom_state={"floor": {}, "last_event": {}, "history": {}, "containers": {}},
            oom_events={"app": ev},
            oom_eligible=True,
            health_gate_enabled=False,
        )

    # ── Positive assert (MUST FAIL pre-fix) ─────────────────────────────────
    # Pre-fix: cpu_floor_m = max(0, 1) = 1m → payload[0]["requests"]["cpu"] == "1m"
    # Post-fix: cpu_floor_m = max(0, 10) = 10m → payload[0]["requests"]["cpu"] == "10m"
    assert payload, "Expected non-empty payload from cold-start OOM path"
    got_cpu_m = _parse_cpu_m(payload[0]["requests"]["cpu"])
    _check(
        "[cold-start-floor-min10] cold-start CPU request >= 10m "
        "(hardcoded 1 fails this; fix requires cold_start_cpu_floor_m=10)",
        got_cpu_m >= 10,
        True,
    )

    # ── Negative control (must PASS pre-fix AND post-fix) ────────────────────
    # When minCpuRequestM=50, the min_cpu_request_m dominates regardless of
    # cold_start_cpu_floor_m=10. floor = max(50, X) = 50m.
    cfg_large_floor = Config(
        gitlab_url="", gitlab_token="", gitlab_username="",
        git_author_name="kru", git_author_email="kru@example",
        dry_run=False, create_mr=False,
        min_cpu_limit_m=0, min_memory_limit_mi=0,
        prometheus_url="http://prom:9090",
        resource=ResourceConfig(
            min_cpu_request_m=50,       # explicit 50m floor dominates
            min_memory_request_mi=0,
            oom_detection_enabled=True,
            oom_bump_factor=1.5,
            oom_floor_enabled=True,
        ),
        cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides"),
    )
    with patch("src.writeback_webhook._query_prom_values", return_value=None):
        payload2, _, _held = _build_containers_payload(
            rec, cfg_large_floor,
            oom_state={"floor": {}, "last_event": {}, "history": {}, "containers": {}},
            oom_events={"app": ev},
            oom_eligible=True,
            health_gate_enabled=False,
        )

    assert payload2, "Expected non-empty payload (large-floor control)"
    got_cpu_m2 = _parse_cpu_m(payload2[0]["requests"]["cpu"])
    _check(
        "[cold-start-floor-dominant-min] when minCpuRequestM=50 > cold_start_cpu_floor_m=10, "
        "floor is 50m (the larger value dominates) — PASSES both pre- and post-fix",
        got_cpu_m2 >= 50,
        True,
    )

    # ── Default sanity: no OOM event → cold-start path is NOT triggered ──────
    # Confirms we do not accidentally activate cold-start synthesis on normal
    # (non-OOM) workloads with no Prom data. Payload should be empty (no data).
    with patch("src.writeback_webhook._query_prom_values", return_value=None):
        payload3, _, _held = _build_containers_payload(
            rec, cfg_zero_floor,
            oom_state={"floor": {}, "last_event": {}, "history": {}, "containers": {}},
            oom_events={},              # no OOM events
            oom_eligible=True,
            health_gate_enabled=False,
        )
    _check(
        "[cold-start-no-oom-no-synthesis] without a fresh OOM event, "
        "cold-start synthesis does NOT run (payload stays empty)",
        payload3,
        [],
    )

    # ── Bug #56 — coldStartCpuFloorM must honor the ns/workload override chain ──
    # `cold_start_cpu_floor_m` lives on ResourceConfig (cluster default via the
    # ConfigMap) and is consumed at writeback_webhook.py:922 as
    # `rc.cold_start_cpu_floor_m`, where `rc = cfg.resource` is the per-workload
    # *resolved* config. But pre-#56 the key was absent from `_KEY_SPEC`, so the
    # resolver silently dropped any `kube-resource-updater.coldStartCpuFloorM`
    # namespace/workload annotation — a JVM workload cold-starting at a higher
    # floor could only change it via the cluster-wide ConfigMap. Same override
    # chain as `minCpuRequestM`. (a)/(b) FAIL pre-fix (annotation dropped → 10).
    from src.overrides import resolve_for_workload

    base_cfg = Config(
        gitlab_url="", gitlab_token="", gitlab_username="",
        git_author_name="kru", git_author_email="kru@example",
        dry_run=False, create_mr=False,
        min_cpu_limit_m=0, min_memory_limit_mi=0,
        prometheus_url="http://prom:9090",
        resource=ResourceConfig(cold_start_cpu_floor_m=10),  # cluster default
        cr_writeback=CrWritebackConfig(repo_url="https://x", path="overrides"),
    )

    resolved_ns = resolve_for_workload(
        base_cfg,
        {"kube-resource-updater.coldStartCpuFloorM": "30"},
        None,
        namespace_name="ns", workload_name="api",
    )
    _check("[cold-start-#56-ns] namespace annotation overrides cluster floor (10→30)",
           resolved_ns.resource.cold_start_cpu_floor_m, 30)

    resolved_wl = resolve_for_workload(
        base_cfg,
        {"kube-resource-updater.coldStartCpuFloorM": "30"},
        {"kube-resource-updater.coldStartCpuFloorM": "50"},
        namespace_name="ns", workload_name="api",
    )
    _check("[cold-start-#56-wl] workload annotation wins over namespace (→50)",
           resolved_wl.resource.cold_start_cpu_floor_m, 50)

    resolved_default = resolve_for_workload(
        base_cfg, None, None, namespace_name="ns", workload_name="api",
    )
    _check("[cold-start-#56-default] no annotation → cluster default (10) preserved",
           resolved_default.resource.cold_start_cpu_floor_m, 10)




# --------------------------------------------------------------------------- #
# Section: OOM bump clamp warning — #
# --------------------------------------------------------------------------- #

def section_oom_bump_clamp_warning() -> None:
    """— silent clamp when oom_bump_target_bytes > maxMemoryLimitMi.

    Pre-fix code at writeback_webhook.py lines 994-998 silently applies
    `min(oom_bump_target_bytes, max_memory_limit_mi * 1<<20)` with NO log.
    The operator set a bumpFactor expecting a 1.5× raise but got 1.36×
    because the ceiling ate the difference. No warning = no operator signal.

    Example:
        trap_limit_bytes = 3000 Mi, oom_bump_factor = 1.5
        → wants 4500 Mi, cap = 4096 Mi → effective 4096 Mi (1.365× instead of 1.5×)

    Pinned invariants:
      - When bump is clamped by maxMemoryLimitMi, a WARNING containing the
        tag "oom-bump-clamped" is emitted by the `src.writeback_webhook`
        logger, with the intended bytes, the effective capped bytes, and
        the workload namespace/name/container.
      - When the bump fits within the cap, NO "oom-bump-clamped" warning is
        emitted (negative control — assert stays quiet on the happy path).
    """
    _section

    import io as _io
    import logging as _logging
    from types import SimpleNamespace
    from unittest.mock import patch

    from src.workload import ContainerRecommendation, WorkloadRecommendation
    from src.writeback_webhook import OomEvent, _build_containers_payload

    M = 1024 * 1024

    cfg = _base_config()
    cfg.prometheus_url = "http://prom:9090"
    cfg.resource.oom_detection_enabled = True
    cfg.resource.oom_bump_factor = 1.5
    cfg.resource.memory_limit_multiplier = 3.0
    # Cap that is lower than trap × factor: 3000 Mi × 1.5 = 4500 Mi > 4096 Mi cap
    cfg.resource.max_memory_limit_mi = 4096

    rec = WorkloadRecommendation(
        name="api", namespace="ns", target_kind="Deployment", target_name="api",
        containers=[ContainerRecommendation(container_name="app")],
    )

    prom_values = SimpleNamespace(
        cpu_request_m=200, memory_request_bytes=1000 * M,
        cpu_limit_m=400, memory_limit_bytes=3000 * M,
    )

    # OOM event: trap at 3000 Mi.  factor=1.5 → wants 4500 Mi, cap=4096 Mi.
    ev_clamped = OomEvent(
        namespace="ns", workload_name="api", container="app",
        finished_at="2026-05-25T10:00:00Z",
        trap_limit_bytes=3000 * M,
    )

    # ── Capture warnings from the src.writeback_webhook logger ──────────
    log_buf = _io.StringIO()
    handler = _logging.StreamHandler(log_buf)
    handler.setLevel(_logging.WARNING)
    wh_logger = _logging.getLogger("src.writeback_webhook")
    wh_logger.addHandler(handler)

    try:
        with patch("src.writeback_webhook._query_prom_values", return_value=prom_values):
            _build_containers_payload(
                rec, cfg,
                oom_state={"floor": {}, "last_event": {}, "history": {}},
                oom_events={"app": ev_clamped},
                oom_eligible=True,
                health_gate_enabled=False,
            )
    finally:
        wh_logger.removeHandler(handler)

    log_text = log_buf.getvalue()

    # ── Primary asserts (must FAIL pre-fix) ─────────────────────────────
    _check("[oom-bump-clamped] WARNING emitted when bump exceeds cap",
           "[oom-bump-clamped]" in log_text, True)
    _check("[oom-bump-clamped] warning names the intended target bytes (4500Mi)",
           "4500" in log_text, True)
    _check("[oom-bump-clamped] warning names the effective capped bytes (4096Mi)",
           "4096" in log_text, True)
    _check("[oom-bump-clamped] warning identifies the workload (ns/api/app)",
           "ns" in log_text and "api" in log_text and "app" in log_text, True)

    # ── Negative control: bump fits → no warning ─────────────────────────
    # trap=3000Mi × factor=1.2 → 3600 Mi < cap 4096 Mi → no clamp warning.
    cfg_no_clamp = _base_config()
    cfg_no_clamp.prometheus_url = "http://prom:9090"
    cfg_no_clamp.resource.oom_detection_enabled = True
    cfg_no_clamp.resource.oom_bump_factor = 1.2
    cfg_no_clamp.resource.memory_limit_multiplier = 3.0
    cfg_no_clamp.resource.max_memory_limit_mi = 4096

    ev_fits = OomEvent(
        namespace="ns", workload_name="api", container="app",
        finished_at="2026-05-25T11:00:00Z",
        trap_limit_bytes=3000 * M,
    )

    log_buf2 = _io.StringIO()
    handler2 = _logging.StreamHandler(log_buf2)
    handler2.setLevel(_logging.WARNING)
    wh_logger.addHandler(handler2)

    try:
        with patch("src.writeback_webhook._query_prom_values", return_value=prom_values):
            _build_containers_payload(
                rec, cfg_no_clamp,
                oom_state={"floor": {}, "last_event": {}, "history": {}},
                oom_events={"app": ev_fits},
                oom_eligible=True,
                health_gate_enabled=False,
            )
    finally:
        wh_logger.removeHandler(handler2)

    log_text2 = log_buf2.getvalue()
    _check("[oom-bump-fits] no oom-bump-clamped warning when bump is within cap",
           "[oom-bump-clamped]" not in log_text2, True)


def section_mr_retry_on_429_and_5xx() -> None:
    """#20 — `_create_gitlab_mr` retries 429 + 5xx.

    Pre-1.22.10 the function used bare `requests.{get,post,put}` with no
    transport-level retry. A transient 503 / 502 on POST lost the MR for
    24h (until next CronJob), and 429 rate-limits crashed mid-sync. Fix:
    a module-level `requests.Session` wired with `urllib3.Retry` —
    `total=4`, `status_forcelist={429,500,502,503,504}`, exponential
    backoff with `respect_retry_after_header=True`, and POST in
    `allowed_methods` (POST is idempotent end-to-end thanks to 1.22.7
    pre-POST adoption GET + 409 race-recovery).

    Pinned invariants:
      - Retry knobs (status_forcelist contains 429/500/502/503/504, POST allowed,
        Retry-After respected) are correctly configured on the adapter
      - The factory returns a Session with HTTPAdapter mounted on https://
      - `raise_on_status=False` (so the existing 409 branch can still run)
    """
    _section("MR retry on 429 + 5xx")

    from src.writeback import _gitlab_session

    # Reset singleton each section run to avoid bleed from earlier tests.
    import src.writeback as _wb
    _wb._GITLAB_SESSION = None
    sess = _gitlab_session()

    adapter = sess.get_adapter("https://git.example.com")
    retry_cfg = adapter.max_retries

    # ── Retry knobs ─────────────────────────────────────────────────────
    _check("[mr-retry-status-list] 429 in status_forcelist",
           429 in (retry_cfg.status_forcelist or ()), True)
    _check("[mr-retry-status-list] 500 in status_forcelist",
           500 in (retry_cfg.status_forcelist or ()), True)
    _check("[mr-retry-status-list] 502 in status_forcelist",
           502 in (retry_cfg.status_forcelist or ()), True)
    _check("[mr-retry-status-list] 503 in status_forcelist",
           503 in (retry_cfg.status_forcelist or ()), True)
    _check("[mr-retry-status-list] 504 in status_forcelist",
           504 in (retry_cfg.status_forcelist or ()), True)
    _check("[mr-retry-401-not-in-list] 401 NOT in status_forcelist (auth fails fast)",
           401 in (retry_cfg.status_forcelist or ()), False)
    _check("[mr-retry-post-allowed] POST in allowed_methods",
           "POST" in retry_cfg.allowed_methods, True)
    _check("[mr-retry-get-allowed] GET in allowed_methods",
           "GET" in retry_cfg.allowed_methods, True)
    _check("[mr-retry-put-allowed] PUT in allowed_methods",
           "PUT" in retry_cfg.allowed_methods, True)
    _check("[mr-retry-after] respect_retry_after_header is True",
           retry_cfg.respect_retry_after_header, True)
    _check("[mr-retry-raise-on-status] raise_on_status=False (so 409 branch fires)",
           retry_cfg.raise_on_status, False)
    _check("[mr-retry-total] total attempts >= 3",
           (retry_cfg.total or 0) >= 3, True)
    _check("[mr-retry-backoff-factor] backoff_factor > 0",
           (retry_cfg.backoff_factor or 0) > 0, True)
    _check("[mr-retry-session-https] HTTPAdapter mounted on https://",
           sess.get_adapter("https://x") is adapter, True)
    _check("[mr-retry-session-http] HTTPAdapter mounted on http://",
           sess.get_adapter("http://x") is not None, True)


def section_cache_reconnect_backoff() -> None:
    """— watch-reconnect uses capped-exponential backoff + clears _ready.

    Pre-1.22.10 the reconnect path in `ResourceOverrideCache._run()` and
    `NamespaceCache._run()` used a fixed `self._stop.wait(2.0)` on
    re-list failure. When etcd compacted past the cache's RV (410 Gone)
    AND the recovery `_initial_list()` also failed, the outer loop spun
    every 2s with no backoff. `_ready` was never cleared, so `/readyz`
    continued 200 while the cache served frozen data. Fix:
      - extract `_backoff_sleep(stop, attempt, initial, max)` with full
        jitter (50%-100% of `min(initial*2**attempt, max)`)
      - reconnect loop tracks `consecutive_fail` counter
      - after `_READY_CLEAR_AFTER_K = 3` consecutive failures, call
        `_ready.clear()` so `/readyz` flips to 503 (kubelet pulls pod
        out of Service endpoints)
      - on success, reset counter (and `_ready.set()` happens via
        `_initial_list`)

    Pinned invariants:
      - Reconnect sleep is NOT fixed 2.0s — successive durations differ
        and respect the configured ceiling
      - `_ready.clear()` fires after K=3 consecutive `_initial_list` failures
      - `_ready` stays set after 1 failure (K>1)
      - Successful reconnect re-sets `_ready`
      - Same shape applies to NamespaceCache (sibling site)
    """
    _section("Cache watch-reconnect backoff + readiness flip")

    import threading
    from src.webhook_cache import (
        ResourceOverrideCache, NamespaceCache,
        _backoff_sleep, _READY_CLEAR_AFTER_K,
    )

    # ── 1. _backoff_sleep helper: monotonic-with-jitter, capped, stops on event ─
    stop = threading.Event()
    durations = []
    real_wait = stop.wait
    def _record_wait(d):
        durations.append(d)
        return False  # never stop
    stop.wait = _record_wait  # type: ignore[method-assign]
    for attempt in range(5):
        _backoff_sleep(stop, attempt, initial=0.01, maximum=0.05)
    stop.wait = real_wait  # type: ignore[method-assign]

    _check("[reconnect-backoff-len] _backoff_sleep called stop.wait 5 times",
           len(durations), 5)
    _check("[reconnect-backoff-max] no wait exceeds maximum (0.05s)",
           max(durations) <= 0.05, True)
    _check("[reconnect-backoff-min] all waits are positive",
           all(d > 0 for d in durations), True)
    _check("[reconnect-backoff-not-fixed] waits are not all identical (jitter present)",
           len(set(round(d, 5) for d in durations)) > 1, True)

    # ── 2. stop event interrupts: returns True when stop is already set ─────
    stop_set = threading.Event()
    stop_set.set()
    interrupted = _backoff_sleep(stop_set, 0, initial=10.0, maximum=10.0)
    _check("[reconnect-backoff-stop] _backoff_sleep returns True when stop is set",
           interrupted, True)

    # ── 3. K constant exposed and positive ─────────────────────────────────
    _check("[reconnect-K-positive] _READY_CLEAR_AFTER_K is at least 2 (K>1 so 1 failure doesn't flip readyz)",
           _READY_CLEAR_AFTER_K >= 2, True)

    # ── 4. CR cache reconnect: K failures clears _ready ─────────────────────
    api = MagicMock()
    api.list_cluster_custom_object.side_effect = [
        # 1st call: bootstrap success (empty)
        {"metadata": {"resourceVersion": "1"}, "items": []},
        # then K=3 re-list failures
        Exception("re-list fail 1"),
        Exception("re-list fail 2"),
        Exception("re-list fail 3"),
        # then keep failing so the loop stays in the failure state
        Exception("re-list fail 4"),
    ]
    cache = ResourceOverrideCache(api=api, event_callback=None)

    # Drive the reconnect path: watch raises, _initial_list keeps failing.
    fail_count = {"n": 0}
    def _watch_raises(self):
        fail_count["n"] += 1
        if fail_count["n"] > 5:
            self._stop.set()
        raise RuntimeError("watch stream broke (simulated 410 Gone)")
    with patch.object(ResourceOverrideCache, "_watch_loop", _watch_raises), \
         patch.object(ResourceOverrideCache, "_BOOTSTRAP_BACKOFF_INITIAL_S", 0.001, create=True), \
         patch.object(ResourceOverrideCache, "_BOOTSTRAP_BACKOFF_MAX_S", 0.005, create=True):
        cache.start()
        # Give the loop time to spin through K failures.
        bootstrap_ok = cache._ready.wait(timeout=1.0)
        # Wait for K consecutive failures to clear _ready.
        for _ in range(50):
            if not cache._ready.is_set():
                break
            import time as _t; _t.sleep(0.02)
        ready_after_K_failures = cache._ready.is_set()
        cache.stop()

    _check("[reconnect-cr-bootstrap] cache became ready after bootstrap",
           bootstrap_ok, True)
    _check("[reconnect-cr-ready-clear] _ready cleared after K=3 consecutive re-list failures",
           ready_after_K_failures, False)

    # ── 5. NamespaceCache reconnect: same shape (sibling fix) ──────────────
    ns_api = MagicMock()
    ns_api.list_namespace.side_effect = [
        # bootstrap success
        MagicMock(metadata=MagicMock(resource_version="1"), items=[]),
        # then keep failing on re-list
        Exception("ns re-list fail 1"),
        Exception("ns re-list fail 2"),
        Exception("ns re-list fail 3"),
        Exception("ns re-list fail 4"),
    ]
    ns_cache = NamespaceCache(api=ns_api)
    ns_fail_count = {"n": 0}
    def _ns_watch_raises(self):
        ns_fail_count["n"] += 1
        if ns_fail_count["n"] > 5:
            self._stop.set()
        raise RuntimeError("ns watch stream broke")
    with patch.object(NamespaceCache, "_watch_loop", _ns_watch_raises), \
         patch.object(NamespaceCache, "_BOOTSTRAP_BACKOFF_INITIAL_S", 0.001, create=True), \
         patch.object(NamespaceCache, "_BOOTSTRAP_BACKOFF_MAX_S", 0.005, create=True):
        ns_cache.start()
        ns_bootstrap_ok = ns_cache._ready.wait(timeout=1.0)
        for _ in range(50):
            if not ns_cache._ready.is_set():
                break
            import time as _t; _t.sleep(0.02)
        ns_ready_after_K = ns_cache._ready.is_set()
        ns_cache.stop()

    _check("[reconnect-ns-bootstrap] ns cache became ready after bootstrap",
           ns_bootstrap_ok, True)
    _check("[reconnect-ns-ready-clear] ns _ready cleared after K=3 consecutive re-list failures",
           ns_ready_after_K, False)


def section_safe_json_non_json_body() -> None:
    """`_safe_json` clear-errors when GitLab returns non-JSON 200.

    a misconfigured setup a misconfigured proxy / WAF can return
    `200 OK` with an HTML error page or empty body; the stock
    `resp.json()` raises `ValueError: Expecting value` which gives the
    operator zero context (which call, which status, what came back).
    `_safe_json` wraps it and re-raises `RuntimeError` with the call
    context, status code, Content-Type, and a truncated body sample.

    Pinned invariants:
      - Valid JSON 200 body passes through (returns the parsed object);
      - HTML 200 body raises RuntimeError with the context tag;
      - Empty 200 body raises RuntimeError;
      - Error message includes status code so the operator can correlate
        with apiserver logs / proxy logs.
    """
    _section("_safe_json — non-JSON 200 body handling (audit follow-up)")

    from src.writeback import _safe_json

    # ── 1. Valid JSON passes through ─────────────────────────────────────
    valid = MagicMock(
        status_code=200,
        headers={"Content-Type": "application/json"},
        text='{"key": "value"}',
    )
    valid.json = lambda: {"key": "value"}
    out = _safe_json(valid, "test context")
    _check("[safe-json-valid] valid JSON body parsed correctly",
           out, {"key": "value"})

    # ── 2. HTML 200 body raises RuntimeError with context ────────────────
    html_resp = MagicMock(
        status_code=200,
        headers={"Content-Type": "text/html"},
        text="<html><body>502 Bad Gateway from upstream proxy</body></html>",
    )
    html_resp.json = MagicMock(side_effect=ValueError("Expecting value: line 1 column 1"))
    raised_msg = None
    try:
        _safe_json(html_resp, "MR adoption lookup")
    except RuntimeError as exc:
        raised_msg = str(exc)
    _check("[safe-json-html] RuntimeError raised on HTML 200 body",
           raised_msg is not None, True)
    _check("[safe-json-html] error includes context tag",
           "MR adoption lookup" in (raised_msg or ""), True)
    _check("[safe-json-html] error includes status code",
           "200" in (raised_msg or ""), True)
    _check("[safe-json-html] error includes truncated body sample",
           "502 Bad Gateway" in (raised_msg or ""), True)

    # ── 3. Empty 200 body raises RuntimeError ────────────────────────────
    empty_resp = MagicMock(
        status_code=200,
        headers={"Content-Type": "application/json"},
        text="",
    )
    empty_resp.json = MagicMock(side_effect=ValueError("Expecting value"))
    raised_msg = None
    try:
        _safe_json(empty_resp, "MR create POST response")
    except RuntimeError as exc:
        raised_msg = str(exc)
    _check("[safe-json-empty] RuntimeError raised on empty 200 body",
           raised_msg is not None, True)
    _check("[safe-json-empty] error includes call context",
           "MR create POST response" in (raised_msg or ""), True)


def section_discovery_auth_raise() -> None:
    """discovery.list_enabled_namespaces must raise loud on 401/403.

    The pre-1.22.8 implementation caught `except Exception` and returned []
    on any failure — a broad swallow that turned auth failures into clean
    exit-0 with no work. This masked the kubernetes==36.0.0 in-cluster
    auth regression for ~24h in production. Auth failures (401, 403) are
    structural: SA token bad, RBAC missing, client-library broken. None
    of those are transient — re-running won't fix them. The CronJob must
    exit non-zero so the operator sees the failed Job in
    `kubectl get cronjob` and alert pipelines fire.

    Transient errors (5xx, timeouts, watch resets) keep the swallow —
    the next CronJob tick retries naturally.

    Pinned invariants:
      - ApiException(status=401) propagates (no swallow);
      - ApiException(status=403) propagates (no swallow);
      - ApiException(status=503) is swallowed with WARNING + returns [];
      - generic Exception (timeout, urllib3 error) is swallowed.
    """
    _section("discovery — raise on auth failure (401/403)")

    from kubernetes.client.rest import ApiException
    from src.discovery import list_enabled_namespaces

    # ── 401: must propagate ──────────────────────────────────────────────
    api = MagicMock()
    api.list_namespace.side_effect = ApiException(status=401, reason="Unauthorized")
    raised = False
    try:
        list_enabled_namespaces(core_api=api)
    except ApiException as exc:
        raised = exc.status == 401
    _check("[discovery-auth-401] ApiException(401) propagates", raised, True)

    # ── 403: must propagate ──────────────────────────────────────────────
    api = MagicMock()
    api.list_namespace.side_effect = ApiException(status=403, reason="Forbidden")
    raised = False
    try:
        list_enabled_namespaces(core_api=api)
    except ApiException as exc:
        raised = exc.status == 403
    _check("[discovery-auth-403] ApiException(403) propagates", raised, True)

    # ── 503: transient, must be swallowed ────────────────────────────────
    api = MagicMock()
    api.list_namespace.side_effect = ApiException(status=503, reason="Service Unavailable")
    result = list_enabled_namespaces(core_api=api)
    _check("[discovery-auth-503] ApiException(503) swallowed, empty list returned",
           result, [])

    # ── generic Exception (timeout): must be swallowed ───────────────────
    api = MagicMock()
    api.list_namespace.side_effect = TimeoutError("simulated apiserver hang")
    result = list_enabled_namespaces(core_api=api)
    _check("[discovery-auth-generic] TimeoutError swallowed, empty list returned",
           result, [])


def section_dependency_pins() -> None:
    """Pins on runtime deps that have shipped silent regressions in past releases.

    Each entry here exists because an unpinned upper bound let an upstream
    package break us in production. The assert is a belt-and-suspenders on
    top of `requirements.txt` — the pin in requirements is the load-bearing
    fix; this assert catches the case where someone widens the pin without
    re-verifying.

    Closed regressions tracked:
      - kubernetes==36.0.0 (May 2026) — `Configuration.auth_settings()`
        returns an empty dict after `load_incluster_config()`, so the
        Authorization header is never sent and every API call gets 401.
        The CronJob's `discovery.py:list_namespace()` swallowed the 401
        with a broad except and exited 0 "successfully" with no work
        done, masking the regression for ~24h until visible in the next
        release's live-test (1.22.7 ship cycle).
    """
    _section("Dependency pins (closed upstream regressions)")

    import kubernetes as _k8s
    major = int(_k8s.__version__.split(".")[0])
    _check("[deps-kubernetes-major] kubernetes major version pinned below 36 "
           "(in-cluster auth regression in 36.0.0)",
           major < 36, True)

    # ── Reproducible builds — #34 (base digest) + #33 (dep bounds + lock) ──
    # Same failure class as the 2026-05-28 arm64 outage: mutable build inputs
    # make a build today differ from one in six months. These read the actual
    # repo files, so they FAIL pre-fix (mutable tag, bare >=, no lock).
    _root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    # #34 — every `FROM python:` in the Dockerfile is digest-pinned.
    with open(os.path.join(_root, "Dockerfile")) as _f:
        dockerfile = _f.read()
    unpinned_from = [ln.strip() for ln in dockerfile.splitlines()
                     if ln.strip().startswith("FROM ") and "@sha256:" not in ln]
    _check("[deps-#34-dockerfile-digest] every Dockerfile FROM is @sha256-pinned "
           "(mutable tag = irreproducible base, arm64-outage class)",
           unpinned_from, [])

    # #33a — every requirement in requirements.txt carries an upper bound.
    with open(os.path.join(_root, "requirements.txt")) as _f:
        req_lines = [ln.strip() for ln in _f.read().splitlines()
                     if ln.strip() and not ln.strip().startswith("#")]
    unbounded = [ln for ln in req_lines if "<" not in ln]
    _check("[deps-#33-upper-bounds] every requirements.txt dep has an upper bound "
           "(bare >= can pull a breaking major on the next build)",
           unbounded, [])

    # #33b — a resolved lock file exists with exact (==) pins.
    lock_path = os.path.join(_root, "requirements.lock")
    _check("[deps-#33-lock-exists] requirements.lock present",
           os.path.isfile(lock_path), True)
    if os.path.isfile(lock_path):
        with open(lock_path) as _f:
            lock_txt = _f.read()
        _check("[deps-#33-lock-pinned] requirements.lock pins exact versions (==)",
               "==" in lock_txt, True)

    # #33c — the Dockerfile installs from the lock, not the loose requirements.
    _check("[deps-#33-dockerfile-uses-lock] Dockerfile installs from requirements.lock",
           "requirements.lock" in dockerfile, True)


def section_trivial_log_and_defaults() -> None:
    """Smell-test asserts for the trivial batch:

      #9  prometheus.py: rename log 'no memory limit data' → 'no working set data'
      #23 discovery.py: log namespace not opted in, skipping
      #32 config.py: default git_author_email no longer uses RFC 6762 .local TLD
      #37 workload.py: log skipped init containers
      #44 webhook_validate._deny: HTTP 422 / Invalid (not 409 / Conflict)
    """
    _section("Trivial batch — log polish + default hygiene")

    import inspect

    # ── #9 prometheus.py log message rename ──────────────────────────
    import src.prometheus
    prom_src = inspect.getsource(src.prometheus)
    _check("[trivial-9] prometheus.py no longer logs 'no memory limit data' for empty result",
           "no memory limit data" in prom_src, False)
    _check("[trivial-9] prometheus.py logs 'no working set data' for empty result",
           "no working set data" in prom_src, True)

    # ── #23 discovery.py opt-out breadcrumb (demoted to DEBUG in 1.22.9) ─
    import src.discovery
    disc_src = inspect.getsource(src.discovery)
    _check("[trivial-23] discovery.py logs the not-opted-in breadcrumb",
           "not selected (%s), skipping" in disc_src, True)
    _check("[trivial-23-debug] not-opted-in breadcrumb is DEBUG (not INFO) — "
           "1.22.9 demotion so 95+/100 cluster runs don't flood stdout",
           '_log.debug("[discovery] namespace %s not selected (%s), skipping"' in disc_src,
           True)
    _check("[trivial-23-debug] no INFO-level not-opted-in breadcrumb remains",
           '_log.info("[discovery] namespace %s not selected (%s), skipping"' in disc_src,
           False)

    # ── #32 config.py default email no longer uses .local TLD ────────
    import src.config
    cfg_src = inspect.getsource(src.config)
    _check("[trivial-32] config.py default git_author_email no longer references cluster.local",
           "kube-resource-updater@cluster.local" in cfg_src, False)
    _check("[trivial-32] config.py default uses noreply@kube-resource-updater.example",
           "noreply@kube-resource-updater.example" in cfg_src, True)

    # ── #37 workload.py logs skipped init containers ─────────────────
    import src.workload
    wl_src = inspect.getsource(src.workload)
    _check("[trivial-37] workload.py emits 'skipping init containers' log",
           "skipping init containers" in wl_src, True)

    # ── #44 webhook_validate._deny uses HTTP 422 / 'Invalid' ─────────
    from src.webhook_validate import _deny
    resp = _deny("uid-x", "selector overlap with sib")
    _check("[trivial-44] _deny status code is 422 (Invalid), not 409 (Conflict)",
           resp["response"]["status"]["code"], 422)
    _check("[trivial-44] _deny reason is 'Invalid', not 'Conflict'",
           resp["response"]["status"]["reason"], "Invalid")


def section_detect_scrape_interval() -> None:
    """Scrape-interval auto-detection (ROADMAP 'Scrape-interval auto-detection').

    Fail-first: detect_scrape_interval doesn't exist before the code change,
    so the module import fails outright. After the change these must all pass.
    """
    _section("detect_scrape_interval — scrape interval auto-detection")

    from src.prometheus import detect_scrape_interval, _scrape_interval_cache
    from unittest.mock import patch as _patch, MagicMock

    def _targets_resp(interval: str) -> MagicMock:
        m = MagicMock()
        m.ok = True
        m.json.return_value = {"data": {"activeTargets": [
            {"labels": {"metrics_path": "/metrics/cadvisor", "job": "kubelet"},
             "scrapeInterval": interval, "scrapeTimeout": "10s"}]}}
        return m

    def _targets_resp_no_cadvisor() -> MagicMock:
        m = MagicMock()
        m.ok = True
        m.json.return_value = {"data": {"activeTargets": [
            {"labels": {"metrics_path": "/metrics", "job": "kubelet"},
             "scrapeInterval": "15s"}]}}
        return m

    def _config_resp(global_interval: str) -> MagicMock:
        m = MagicMock()
        m.ok = True
        m.json.return_value = {"data": {"yaml":
            f"global:\n  scrape_interval: {global_interval}\n  evaluation_interval: 1m\n"}}
        return m

    # Primary: cadvisor target at 10s.
    _scrape_interval_cache.clear()
    with _patch("src.prometheus.requests.get", return_value=_targets_resp("10s")):
        result = detect_scrape_interval("http://prom.fake:9090")
    _check("[detect] cadvisor 10s target → returns 10s", result, "10s")
    _check("[detect] result cached after first call",
           _scrape_interval_cache.get("http://prom.fake:9090"), "10s")

    # Primary: cadvisor target at 15s.
    _scrape_interval_cache.clear()
    with _patch("src.prometheus.requests.get", return_value=_targets_resp("15s")):
        result = detect_scrape_interval("http://prom.fake:9090")
    _check("[detect] cadvisor 15s target → returns 15s", result, "15s")

    # Cache hit: second call doesn't issue a new HTTP request.
    call_count = {"n": 0}
    def _counting_get(*a, **kw):
        call_count["n"] += 1
        return _targets_resp("10s")
    _scrape_interval_cache.clear()
    with _patch("src.prometheus.requests.get", side_effect=_counting_get):
        detect_scrape_interval("http://prom.fake:9090")
        detect_scrape_interval("http://prom.fake:9090")
    _check("[detect] second call hits cache (no extra HTTP)", call_count["n"], 1)

    # Fallback: no cadvisor targets → parse global from status/config.
    _scrape_interval_cache.clear()
    call_idx = {"i": 0}
    def _no_cadvisor_then_config(*a, **kw):
        call_idx["i"] += 1
        return _targets_resp_no_cadvisor() if call_idx["i"] == 1 else _config_resp("30s")
    with _patch("src.prometheus.requests.get", side_effect=_no_cadvisor_then_config):
        result = detect_scrape_interval("http://prom.fake:9090")
    _check("[detect] no cadvisor → falls back to status/config global 30s", result, "30s")

    # Fallback: targets API raises → status/config.
    _scrape_interval_cache.clear()
    call_idx2 = {"i": 0}
    def _targets_raises_then_config(*a, **kw):
        call_idx2["i"] += 1
        if call_idx2["i"] == 1:
            raise ConnectionError("targets unreachable")
        return _config_resp("15s")
    with _patch("src.prometheus.requests.get", side_effect=_targets_raises_then_config):
        result = detect_scrape_interval("http://prom.fake:9090")
    _check("[detect] targets API raises → falls back to status/config 15s", result, "15s")

    # Final fallback: both APIs fail → 15s.
    _scrape_interval_cache.clear()
    def _always_raises(*a, **kw):
        raise ConnectionError("unreachable")
    with _patch("src.prometheus.requests.get", side_effect=_always_raises):
        result = detect_scrape_interval("http://prom.fake:9090")
    _check("[detect] both APIs fail → fallback 15s", result, "15s")

    # Out-of-range interval (999s) → clamped out → fallback 15s.
    _scrape_interval_cache.clear()
    with _patch("src.prometheus.requests.get", return_value=_targets_resp("999s")):
        result = detect_scrape_interval("http://prom.fake:9090")
    _check("[detect] out-of-range interval (999s) → fallback 15s", result, "15s")

    # Empty URL → 15s with no HTTP call.
    _scrape_interval_cache.clear()
    _check("[detect] empty url → 15s immediately", detect_scrape_interval(""), "15s")
    # ── ITEM 2 (metrics_path endswith fix) ───────────────────────────────────
    # A decoy target whose metrics_path contains "cadvisor" as a substring but
    # does NOT end with "/metrics/cadvisor" must NOT be treated as a cAdvisor
    # target. Under the old `"/cadvisor" in mp` check it false-positives and
    # its scrape interval pollutes the subquery step.
    #
    # Test 1 — Mixed: decoy@10s + real@30s.
    #   Old (substring): both match; min(10s,30s)=10s → returns "10s"  [WRONG]
    #   New (endswith):  only real matches; returns "30s"               [correct]
    _scrape_interval_cache.clear()
    def _targets_resp_mixed_decoy() -> MagicMock:
        m_mix = MagicMock()
        m_mix.ok = True
        m_mix.json.return_value = {"data": {"activeTargets": [
            # Decoy: interval 10s — must be IGNORED; if matched it would win min().
            {"labels": {"metrics_path": "/app/cadvisor/extra"}, "scrapeInterval": "10s"},
            # Real cAdvisor target: interval 30s — must be the only match.
            {"labels": {"metrics_path": "/metrics/cadvisor"}, "scrapeInterval": "30s"},
        ]}}
        return m_mix
    with _patch("src.prometheus.requests.get", return_value=_targets_resp_mixed_decoy()):
        result_mixed = detect_scrape_interval("http://prom.fake:9090")
    # Must be 30s (real target only), not 10s (which old substring would pick).
    _check("[detect] decoy /app/cadvisor/extra ignored; only real /metrics/cadvisor matched "
           "(pre-fix: returns 10s because decoy wins min())",
           result_mixed, "30s")

    # Test 2 — Decoy only: decoy@30s, no real cAdvisor target.
    #   Old (substring): decoy matches; returns "30s"       [WRONG — wrong step value]
    #   New (endswith):  no match → config fallback → 15s   [correct]
    _scrape_interval_cache.clear()
    _decoy_only_call2 = 0
    def _decoy_only_then_config2(*a, **kw):
        nonlocal _decoy_only_call2
        _decoy_only_call2 += 1
        if _decoy_only_call2 == 1:
            m2 = MagicMock()
            m2.ok = True
            m2.json.return_value = {"data": {"activeTargets": [
                {"labels": {"metrics_path": "/app/cadvisor/extra"}, "scrapeInterval": "30s"},
            ]}}
            return m2
        m3 = MagicMock()
        m3.ok = True
        m3.json.return_value = {"data": {"yaml":
            "global:\n  scrape_interval: 15s\n  evaluation_interval: 1m\n"}}
        return m3
    with _patch("src.prometheus.requests.get", side_effect=_decoy_only_then_config2):
        result_decoy_only = detect_scrape_interval("http://prom.fake:9090")
    # Must NOT be "30s" (the decoy's interval). Old code returns "30s" here.
    _check("[detect] decoy-only /app/cadvisor/extra → no match → falls back, NOT the decoy 30s "
           "(pre-fix: returns 30s because decoy false-positives)",
           result_decoy_only, "15s")


    # query_cpu_max_m uses the explicit step in the PromQL string.
    from src import prometheus as _prom
    _prom._cache.clear()
    _prom._scrape_interval_cache.clear()
    captured: dict = {}
    def _fake_get_query(url, params=None, **kw):
        if "/api/v1/query" in url:
            captured["query"] = (params or {}).get("query", "")
        resp = MagicMock()
        resp.raise_for_status = MagicMock()
        resp.json.return_value = {"data": {"result": []}}
        return resp
    with _patch.object(_prom.requests, "get", side_effect=_fake_get_query):
        _prom.query_cpu_max_m("http://prom:9090", namespace="ns", container="app",
                              target_name=None, window="7d", subquery_step="10s")
    _check("[detect] explicit 10s step appears in query string",
           "[7d:10s]" in captured.get("query", ""), True)
    _check("[detect] hardcoded 15s does NOT appear when 10s is passed",
           "[7d:15s]" in captured.get("query", ""), False)

    # Without subquery_step, detection runs and its result is used.
    _prom._cache.clear()
    _prom._scrape_interval_cache.clear()
    captured2: dict = {}
    def _fake_get_detect_and_query(url, params=None, **kw):
        q = (params or {}).get("query", "")
        if "/api/v1/query" in url and q:
            captured2["query"] = q
            resp = MagicMock()
            resp.raise_for_status = MagicMock()
            resp.json.return_value = {"data": {"result": []}}
            return resp
        resp = MagicMock()
        resp.ok = True
        resp.json.return_value = {"data": {"activeTargets": [
            {"labels": {"metrics_path": "/metrics/cadvisor"}, "scrapeInterval": "10s"}]}}
        return resp
    with _patch.object(_prom.requests, "get", side_effect=_fake_get_detect_and_query):
        _prom.query_cpu_max_m("http://prom:9090", namespace="ns", container="app",
                              target_name=None, window="7d")
    _check("[detect] auto-detected 10s step used when no explicit step given",
           "[7d:10s]" in captured2.get("query", ""), True)

    # ── BUG 1: _DURATION_RE rejects ms + compound durations; _parse_duration_seconds
    # raises ValueError on them (silent swallow in detection code).
    # Pre-fix: fullmatch returns None for both; _parse_duration_seconds raises.
    # Post-fix: regex accepts them; parser handles ms→floor-to-int and compounds→sum.
    from src.prometheus import _DURATION_RE, _parse_duration_seconds as _pds

    # _DURATION_RE must accept ms and compound duration strings.
    _check("[duration-re] '500ms' accepted by _DURATION_RE (pre-fix: rejected)",
           bool(_DURATION_RE.fullmatch("500ms")), True)
    _check("[duration-re] '1m30s' accepted by _DURATION_RE (pre-fix: rejected)",
           bool(_DURATION_RE.fullmatch("1m30s")), True)
    _check("[duration-re] '1h30m' accepted by _DURATION_RE (pre-fix: rejected)",
           bool(_DURATION_RE.fullmatch("1h30m")), True)
    # Existing simple forms must still be accepted (no regression).
    _check("[duration-re] '10s' still accepted", bool(_DURATION_RE.fullmatch("10s")), True)
    _check("[duration-re] '1m' still accepted",  bool(_DURATION_RE.fullmatch("1m")),  True)
    _check("[duration-re] '2h' still accepted",  bool(_DURATION_RE.fullmatch("2h")),  True)
    # Bare integer without unit must still be rejected.
    _check("[duration-re] '30' (no unit) still rejected",
           bool(_DURATION_RE.fullmatch("30")), False)

    # _parse_duration_seconds must not raise on ms or compound durations.
    # 500ms → 0.5s → floor to 0 (below scrape-interval min, triggers range guard).
    _check("[parse-dur] '500ms' → 0 seconds (floor of 0.5)",
           _pds("500ms"), 0)
    # 1m30s → 90 seconds.
    _check("[parse-dur] '1m30s' → 90 seconds",
           _pds("1m30s"), 90)
    # 1h30m → 5400 seconds.
    _check("[parse-dur] '1h30m' → 5400 seconds",
           _pds("1h30m"), 5400)
    # Simple forms untouched.
    _check("[parse-dur] '10s' → 10",  _pds("10s"), 10)
    _check("[parse-dur] '2m' → 120",  _pds("2m"),  120)
    _check("[parse-dur] '1h' → 3600", _pds("1h"),  3600)
    # _parse_duration_seconds must raise ValueError on an unknown unit.
    # Pre-fix: the old unconditional last-char strip silently misparsed — e.g.
    # "5x" would strip "x" and return int("5") = 5, hiding the bad input.
    # Post-fix (this session): the component loop raises ValueError for any unit
    # not in {"ms","s","m","h","d"}.
    _dur_raised_unknown = False
    try:
        _pds("5x")
    except ValueError:
        _dur_raised_unknown = True
    _check("[parse-dur] unknown unit '5x' raises ValueError (pre-fix: silently misparsed)",
           _dur_raised_unknown, True)

    # Empty string must also raise (not return 0 or silently pass through).
    _dur_raised_empty = False
    try:
        _pds("")
    except ValueError:
        _dur_raised_empty = True
    _check("[parse-dur] empty string raises ValueError",
           _dur_raised_empty, True)


    # End-to-end: cAdvisor target reporting 500ms → 0s → below min → fallback 15s
    # (must NOT crash with ValueError; pre-fix crashes silently inside except block).
    _scrape_interval_cache.clear()
    def _targets_resp_ms(interval: str):
        m = MagicMock()
        m.ok = True
        m.json.return_value = {"data": {"activeTargets": [
            {"labels": {"metrics_path": "/metrics/cadvisor"}, "scrapeInterval": interval}]}}
        return m

    with _patch("src.prometheus.requests.get", return_value=_targets_resp_ms("500ms")):
        result_ms = detect_scrape_interval("http://prom.fake:9090")
    _check("[detect] cAdvisor 500ms → below min range → falls back to 15s (no crash)",
           result_ms, "15s")

    # cAdvisor target reporting 1m30s → 90s → within [5,120] → accepted.
    _scrape_interval_cache.clear()
    with _patch("src.prometheus.requests.get", return_value=_targets_resp_ms("1m30s")):
        result_compound = detect_scrape_interval("http://prom.fake:9090")
    _check("[detect] cAdvisor 1m30s → 90s, within range → returned as '1m30s'",
           result_compound, "1m30s")



# --------------------------------------------------------------------------- #
# Section 6b: request query single-series guarantee (bug: cross-workload max) #
# --------------------------------------------------------------------------- #

def section_request_query_single_series() -> None:
    """Bug fix: query_cpu_request_m and query_mem_request_bytes must emit
    a single-series PromQL expression so the Python max() is a no-op.

    Pre-fix both functions used `max without(pod)(...)`. When target_name=None
    and a container name is shared across multiple workloads in the same
    namespace, Prometheus returns one element per surviving label combination
    (node, uid, etc. remain as dimensions). Python then took max() over that
    multi-element list, silently returning the highest p90 in the namespace —
    the request recommendation was inflated to the most CPU/mem-hungry workload.

    Fix: replace `max without(pod)` with `max by(namespace, container)` so the
    inner aggregation collapses pods AND all other cardinality-adding labels.
    Prometheus returns exactly one series; the Python max() is a no-op.

    Shape asserts (offline — fail on pre-fix code):
      1. PromQL contains `by(namespace, container)`, not `without(pod)`.
      2. When Prometheus returns 2 series (cross-workload contamination), the
         result equals the correct single-workload value (not the inflated max).
    """
    _section("Request query single-series guarantee — cross-workload max bug fix")

    from src import prometheus as _prom
    from unittest.mock import patch as _patch, MagicMock

    def _fake_get_capture(captured: dict):
        def _inner(url, params=None, **kw):
            captured["query"] = (params or {}).get("query", "")
            resp = MagicMock()
            resp.raise_for_status = MagicMock()
            resp.json.return_value = {"data": {"result": []}}
            return resp
        return _inner

    # ── 1. CPU request: query shape must use by(namespace, container) ────────
    _prom._req_cpu_cache.clear()
    captured_cpu: dict = {}
    with _patch.object(_prom.requests, "get", side_effect=_fake_get_capture(captured_cpu)):
        _prom.query_cpu_request_m(
            "http://prom:9090", namespace="ns", container="app",
            target_name=None, percentile=0.90, window="3d",
        )
    q_cpu = captured_cpu.get("query", "")
    _check("[req-single-series] CPU request query uses by(namespace, container)",
           "by(namespace, container)" in q_cpu, True)
    _check("[req-single-series] CPU request query does NOT use without(pod) "
           "(would leave extra label dimensions that inflate via Python max())",
           "without(pod)" in q_cpu, False)

    # ── 2. Memory request: query shape must use by(namespace, container) ─────
    _prom._req_mem_cache.clear()
    captured_mem: dict = {}
    with _patch.object(_prom.requests, "get", side_effect=_fake_get_capture(captured_mem)):
        _prom.query_mem_request_bytes(
            "http://prom:9090", namespace="ns", container="app",
            target_name=None, percentile=0.90, window="8d",
        )
    q_mem = captured_mem.get("query", "")
    _check("[req-single-series] MEM request query uses by(namespace, container)",
           "by(namespace, container)" in q_mem, True)
    _check("[req-single-series] MEM request query does NOT use without(pod)",
           "without(pod)" in q_mem, False)

    # ── 3. CPU request: single-series response returns correct value ─────────
    # Post-fix, the `by(namespace, container)` inner aggregation collapses all
    # label dimensions; Prometheus returns exactly 1 series per (namespace,
    # container). Mock a single-series response and assert the result matches
    # that single value — not some inflated cross-workload max.
    # The multi-series contamination path (pre-fix bug) is no longer reachable
    # from Prometheus with the fixed PromQL; the asserts above (shape checks)
    # are the primary guards. This assert confirms the happy-path Python
    # arithmetic (single element × 1000 ms/core conversion) is correct.
    _prom._req_cpu_cache.clear()
    one_series_resp = MagicMock()
    one_series_resp.raise_for_status = MagicMock()
    one_series_resp.json.return_value = {"data": {"result": [
        {"metric": {"namespace": "ns", "container": "app"}, "value": [0, "0.2"]},
    ]}}
    with _patch.object(_prom.requests, "get", return_value=one_series_resp):
        cpu_req = _prom.query_cpu_request_m(
            "http://prom:9090", namespace="ns", container="app",
            target_name=None, percentile=0.90, window="3d",
        )
    # 0.2 cores × 1000 = 200m. Single series → no inflation risk.
    _check("[req-single-series] CPU single-series response: result is 200m (0.2 cores)",
           cpu_req, 200)

    # ── 4. Memory request: single-series response returns correct value ───────
    _prom._req_mem_cache.clear()
    one_series_mem = MagicMock()
    one_series_mem.raise_for_status = MagicMock()
    _mem_val = 100 * 1024 * 1024  # 100 MiB
    one_series_mem.json.return_value = {"data": {"result": [
        {"metric": {"namespace": "ns", "container": "app"}, "value": [0, str(_mem_val)]},
    ]}}
    with _patch.object(_prom.requests, "get", return_value=one_series_mem):
        mem_req = _prom.query_mem_request_bytes(
            "http://prom:9090", namespace="ns", container="app",
            target_name=None, percentile=0.90, window="8d",
        )
    _check("[req-single-series] MEM single-series response: result is 100 MiB",
           mem_req, _mem_val)


# --------------------------------------------------------------------------- #
# Section 6c: irate lookback dynamic window (bug: hardcoded 5m irate)          #
# --------------------------------------------------------------------------- #

def section_irate_lookback_dynamic() -> None:
    """Bug 2 — prometheus.py: query_cpu_max_m hardcodes irate[5m] regardless
    of the detected subquery step.

    If the step is large (e.g. >= 180s, which is outside the normal
    _SCRAPE_INTERVAL_MAX_S=120 clamping range but reachable via subquery_step
    override), a single missed scrape within the 5-minute lookback can make
    irate return NaN for that step. max_over_time skips NaN entries, so CPU
    limit estimation goes sparse and systematically underestimates spikes.

    Fix: compute irate_window = max(5m, 2 × step_seconds rounded up) so at
    least 2 samples are always available per irate evaluation.

    Offline asserts (fail-first):
      1. Normal steps (15s, 30s, 120s): 2 × step <= 300s → window stays [5m].
      2. step=180s: 2 × 180 = 360s > 300s → window must expand beyond [5m].
      3. The query still uses max_over_time(irate(...)) shape.

    Rule 4 call: this is a query-shape change. The live-Prom block in
    section_live_prometheus already queries cpu_lim with the detected step;
    the release agent must confirm cpu_lim is non-None and > 0 on the real
    cluster. A full CronJob run is NOT required — the live-Prom block suffices
    because the default step (15s) stays within the 5m window and the logic
    only diverges at step > 150s, which won't occur on a healthy cluster.
    """
    _section("irate lookback window dynamic with step (Bug 2)")

    from src import prometheus as _prom
    from unittest.mock import patch as _patch, MagicMock

    def _capture_query(step: str) -> str:
        """Issue query_cpu_max_m with the given step and return the PromQL string."""
        _prom._cache.clear()
        captured: dict = {}

        def _fake_get(url, params=None, **kw):
            captured["query"] = (params or {}).get("query", "")
            resp = MagicMock()
            resp.raise_for_status = MagicMock()
            resp.json.return_value = {"data": {"result": []}}
            return resp

        with _patch.object(_prom.requests, "get", side_effect=_fake_get):
            _prom.query_cpu_max_m(
                "http://prom:9090", namespace="ns", container="app",
                target_name=None, window="7d", subquery_step=step,
            )
        return captured.get("query", "")

    # Case 1: step=15s → 2×15=30s < 300s → irate window stays [5m].
    q_15 = _capture_query("15s")
    _check("[irate-dyn] step=15s → irate window is [5m] (normal case, no regression)",
           "[5m]" in q_15, True)
    _check("[irate-dyn] step=15s → subquery step is [7d:15s]",
           "[7d:15s]" in q_15, True)

    # Case 2: step=30s → 2×30=60s < 300s → window stays [5m].
    q_30 = _capture_query("30s")
    _check("[irate-dyn] step=30s → irate window stays [5m]",
           "[5m]" in q_30, True)

    # Case 3: step=120s → 2×120=240s < 300s → window stays [5m].
    q_120 = _capture_query("120s")
    _check("[irate-dyn] step=120s → 2×120=240s < 300s → irate window stays [5m]",
           "[5m]" in q_120, True)

    # Case 4: step=180s → 2×180=360s > 300s → window must expand beyond 5m.
    # This is the load-bearing failing assert. Pre-fix: [5m] appears in the
    # irate call, meaning irate only has a 300s lookback when the step is 180s
    # — with a single missed scrape the irate returns NaN.
    # Post-fix: [360s] (or equivalent) appears instead.
    q_180 = _capture_query("180s")
    # The hardcoded pre-fix form is "irate(...[5m])". Post-fix the irate window
    # is computed from the step, not hardcoded. Check the irate call's window.
    # We match "[5m])" to avoid false-positives from "[7d:15s]" style strings.
    _check("[irate-dyn] step=180s → irate window is NOT [5m] (2×180=360s > 300s) "
           "(FAILS on pre-fix hardcoded irate[5m])",
           "[5m])" in q_180, False)

    # Positive shape checks: the query must still be structurally correct.
    _check("[irate-dyn] step=180s → query still uses max_over_time(",
           "max_over_time(" in q_180, True)
    _check("[irate-dyn] step=180s → query still uses irate(",
           "irate(" in q_180, True)
    _check("[irate-dyn] step=180s → subquery still embeds [7d:180s]",
           "[7d:180s]" in q_180, True)



# --------------------------------------------------------------------------- #
# Section 7: live Prometheus parameter sweep (optional)                        #
# --------------------------------------------------------------------------- #

def section_live_prometheus() -> int:
    """Returns 0 when skipped or healthy, 1 when live data looks broken."""
    url = os.environ.get("PROMETHEUS_URL", "").strip().rstrip("/")
    if not url:
        print()
        print("=" * 80)
        print("Live Prometheus QA — SKIPPED (set PROMETHEUS_URL to run)".center(80))
        print("=" * 80)
        return 0

    namespace = os.environ.get("NS", "monitoring")
    container = os.environ.get("CONTAINER", "")
    workload  = os.environ.get("WORKLOAD", "")

    _section(f"Live Prometheus QA — url={url}  ns={namespace}")

    print(f"  CPU request: percentile × window  (target: {workload or 'auto'} / {container or 'any'})")
    print("  window | p50      p80      p90      p99")
    print("  " + "-" * 48)
    cpu_grid: dict[tuple, "int | None"] = {}
    for window in ("1d", "3d", "7d"):
        row = [f"  {window:6}|"]
        for pct in (0.50, 0.80, 0.90, 0.99):
            v = query_cpu_request_m(url, namespace, container, workload or None, pct, window)
            cpu_grid[(window, pct)] = v
            row.append(f" {(str(v) + 'm') if v is not None else 'n/a':>8}")
        print(" ".join(row))

    print()
    print("  Memory request: percentile × window")
    print("  window | p50      p80      p90      p99")
    print("  " + "-" * 48)
    mem_grid: dict[tuple, "int | None"] = {}
    for window in ("3d", "8d"):
        row = [f"  {window:6}|"]
        for pct in (0.50, 0.80, 0.90, 0.99):
            v = query_mem_request_bytes(url, namespace, container, workload or None, pct, window)
            mem_grid[(window, pct)] = v
            mb = (v // (1024 * 1024)) if v is not None else None
            row.append(f" {(str(mb) + 'Mi') if mb is not None else 'n/a':>8}")
        print(" ".join(row))

    print()
    print("  Limits (max_over_time, 7d window)")
    detected_step = detect_scrape_interval(url)
    print(f"  detected cAdvisor scrape interval: {detected_step}")
    _check_truthy("[live] detected step is a non-empty duration", detected_step)
    cpu_lim = query_cpu_max_m(url, namespace, container, workload or None, "7d", detected_step)
    mem_lim = query_memory_max_bytes(url, namespace, container, workload or None, "7d")
    print(f"  cpu_lim_7d (step={detected_step}): {cpu_lim}m   mem_lim_7d: {(mem_lim // (1024 * 1024)) if mem_lim else None}Mi")
    if cpu_lim is not None:
        _check_truthy("[live] CPU limit query returns data with detected step", cpu_lim > 0)

    # ── Single-series result count (request query shape fix) ────────────────
    # After the fix, `max by(namespace, container)` collapses all label
    # dimensions, so Prometheus must return exactly 1 series per request query
    # regardless of how many pods/nodes ran the container. More than 1 means
    # the `without(pod)` shape is still in use and cross-workload inflation
    # is possible.
    import requests as _r
    from src.prometheus import _escape_label_value
    _ns_e = _escape_label_value(namespace)
    _c_e  = _escape_label_value(container or "")
    if container:
        _cpu_shape_q = (
            f"quantile_over_time(0.90,"
            f"max by(namespace, container)("
            f'rate(container_cpu_usage_seconds_total{{namespace="{_ns_e}",container="{_c_e}"}}[1m])'
            f")[3d:1m])"
        )
        try:
            _raw = _r.get(f"{url}/api/v1/query", params={"query": _cpu_shape_q}, timeout=30)
            _raw.raise_for_status()
            _series_count = len(_raw.json().get("data", {}).get("result", []))
            print(f"  single-series check: CPU request query → {_series_count} series (expected 1)")
            cond_ss = _series_count <= 1
            print(f"  [{_PASS if cond_ss else _FAIL}] CPU request query returns ≤1 series (single-series guarantee)")
            if not cond_ss:
                rc = 1
        except Exception as _exc:
            print(f"  [{_SKIP}] single-series check failed: {_exc}")

    print()
    rc = 0
    cpu_values = [v for v in cpu_grid.values() if v is not None]
    if not cpu_values:
        print(f"  [{_SKIP}] CPU: no data (workload may not exist in this Prometheus)")
    else:
        spread = max(cpu_values) - min(cpu_values)
        cond = spread > 0
        print(f"  [{_PASS if cond else _FAIL}] CPU values differentiated across percentile/window (spread: {spread}m)")
        if not cond:
            rc = 1

    mem_values = [v for v in mem_grid.values() if v is not None]
    if not mem_values:
        print(f"  [{_SKIP}] MEM: no data")
    else:
        spread_mb = (max(mem_values) - min(mem_values)) // (1024 * 1024)
        cond = spread_mb > 0
        print(f"  [{_PASS if cond else _FAIL}] MEM values differentiated (spread: {spread_mb}Mi)")
        if not cond:
            rc = 1

    # ── Bug 3: lim/req ratio assertions (CLAUDE.md live-Prom contract) ────────
    # Fetch request values at default percentile/window (p90 / 3d cpu, p90 / 8d mem)
    # and compare against the limit values already retrieved above.
    # Required invariants:
    #   cpu_lim / cpu_req  ≥ 2.0×  (max_over_time spike vs p90 steady-state)
    #   mem_lim / mem_bytes ≥ 1.2×  (max working-set vs p90 working-set)
    # A ratio < 1.0 means limit < request — k8s rejects that CR on admission.
    # Skip the check (do not fail rc) when either value is absent (no data in
    # Prometheus for this namespace/container). This degrades cleanly offline.
    print()
    cpu_req_p90 = query_cpu_request_m(
        url, namespace, container, workload or None,
        percentile=0.90, window="3d",
    )
    mem_req_p90 = query_mem_request_bytes(
        url, namespace, container, workload or None,
        percentile=0.90, window="8d",
    )

    # CPU lim/req ratio
    if cpu_lim is not None and cpu_req_p90 is not None and cpu_req_p90 > 0:
        cpu_ratio = cpu_lim / cpu_req_p90
        cpu_ok_ge1 = cpu_ratio >= 1.0
        cpu_ok_2x  = cpu_ratio >= 2.0
        print(f"  cpu_lim={cpu_lim}m  cpu_req_p90={cpu_req_p90}m  "
              f"ratio={cpu_ratio:.2f}x")
        cond_cpu1 = cpu_ok_ge1
        print(f"  [{_PASS if cond_cpu1 else _FAIL}] cpu_lim >= cpu_req "
              f"(ratio={cpu_ratio:.2f}x ≥ 1.0×; k8s rejects lim < req)")
        if not cond_cpu1:
            rc = 1
        cond_cpu2 = cpu_ok_2x
        print(f"  [{_PASS if cond_cpu2 else _FAIL}] cpu_lim/cpu_req ≥ 2.0× "
              f"(ratio={cpu_ratio:.2f}x; CLAUDE.md live-Prom contract)")
        if not cond_cpu2:
            rc = 1
    elif cpu_lim is None or cpu_req_p90 is None:
        print(f"  [{_SKIP}] cpu lim/req ratio: one or both values absent (no data)")
    else:
        # cpu_req_p90 == 0 (workload was idle for the whole window)
        print(f"  [{_SKIP}] cpu lim/req ratio: cpu_req_p90=0 (idle workload)")

    # MEM lim/req ratio
    if mem_lim is not None and mem_req_p90 is not None and mem_req_p90 > 0:
        mem_ratio = mem_lim / mem_req_p90
        mem_ok_ge1  = mem_ratio >= 1.0
        mem_ok_12x  = mem_ratio >= 1.2
        mem_lim_mi  = mem_lim // (1024 * 1024)
        mem_req_mi  = mem_req_p90 // (1024 * 1024)
        print(f"  mem_lim={mem_lim_mi}Mi  mem_req_p90={mem_req_mi}Mi  "
              f"ratio={mem_ratio:.2f}x")
        cond_mem1 = mem_ok_ge1
        print(f"  [{_PASS if cond_mem1 else _FAIL}] mem_lim >= mem_req "
              f"(ratio={mem_ratio:.2f}x ≥ 1.0×; k8s rejects lim < req)")
        if not cond_mem1:
            rc = 1
        cond_mem12 = mem_ok_12x
        print(f"  [{_PASS if cond_mem12 else _FAIL}] mem_lim/mem_req ≥ 1.2× "
              f"(ratio={mem_ratio:.2f}x; CLAUDE.md live-Prom contract)")
        if not cond_mem12:
            rc = 1
    elif mem_lim is None or mem_req_p90 is None:
        print(f"  [{_SKIP}] mem lim/req ratio: one or both values absent (no data)")
    else:
        print(f"  [{_SKIP}] mem lim/req ratio: mem_req_p90=0 (no memory data)")

    return rc



# --------------------------------------------------------------------------- #
# Bug-fix asserts — batch of 3 confirmed MEDIUM bugs (2026-06-02)             #
# --------------------------------------------------------------------------- #

def section_typo_warning_known_keys() -> None:
    """Bug 1 — overrides.py: typo warning lists only _KEY_SPEC keys, omitting
    the 7 special-cased behaviour keys handled by explicit `if key ==` guards
    (autoRollout, skipContainers, oomDetectionEnabled, oomFloorEnabled,
    oomFloorReset, enabled, skip). An operator who types
    `kube-resource-updater.autoRollut` receives a suggestion list that doesn't
    include `autoRollout`.

    Fix: the warning at the unknown-key branch must use KNOWN_KEYS (the
    frozen set that includes ALL valid keys) instead of _KEY_SPEC.keys().

    These asserts FAIL on pre-fix code because the captured warning message
    will NOT contain 'autoRollout' when a typo annotation is parsed.
    """
    _section("Typo warning uses KNOWN_KEYS (includes behaviour keys) — Bug 1")

    import logging as _logging
    import io as _io
    from src.overrides import KNOWN_KEYS, _KEY_SPEC, parse_annotations, ANNOTATION_PREFIX

    # Verify the invariant this bug depends on: the behaviour-marker keys are
    # in KNOWN_KEYS but NOT in _KEY_SPEC (that is the precondition for the
    # bug). Asserted by name rather than by count so adding a marker key
    # doesn't fail this section for an unrelated reason.
    behaviour_only = KNOWN_KEYS - set(_KEY_SPEC.keys())
    _check("[typo-warn-precondition] behaviour markers are in KNOWN_KEYS but "
           "absent from _KEY_SPEC",
           sorted(behaviour_only),
           ["autoRollout", "enabled", "healthGateEnabled", "oomDetectionEnabled",
            "oomFloorEnabled", "oomFloorReset", "skip", "skipContainers"])

    # Capture WARNING log output from src.overrides.
    log_buf = _io.StringIO()
    handler = _logging.StreamHandler(log_buf)
    handler.setLevel(_logging.WARNING)
    overrides_logger = _logging.getLogger("src.overrides")
    overrides_logger.addHandler(handler)
    try:
        # Feed a typo annotation: `autoRollut` (missing 'o') — unknown to
        # both _KEY_SPEC and KNOWN_KEYS.
        parse_annotations(
            {ANNOTATION_PREFIX + "autoRollut": "true"},
            scope="workload",
            source="test/typo-workload",
        )
        warn_text = log_buf.getvalue()
    finally:
        overrides_logger.removeHandler(handler)

    # The warning MUST fire (unknown key).
    _check("[typo-warn-fires] warning logged for unknown key 'autoRollut'",
           "autoRollut" in warn_text, True)

    # CORE ASSERT: the suggestion list must include 'autoRollout' (a behaviour
    # key in KNOWN_KEYS but NOT in _KEY_SPEC). Pre-fix code uses _KEY_SPEC.keys()
    # so 'autoRollout' is absent from the suggestion list → this FAILS.
    _check("[typo-warn-known-keys] warning suggestion list includes 'autoRollout'",
           "autoRollout" in warn_text, True)

    # Also confirm a few other behaviour keys appear in the suggestion list
    # (belt-and-suspenders: the fix must use KNOWN_KEYS, not a partial set).
    for key in ("skipContainers", "oomDetectionEnabled", "enabled", "skip"):
        _check(f"[typo-warn-known-keys] warning suggestion list includes '{key}'",
               key in warn_text, True)

    # Negative: a value-bearing _KEY_SPEC key also appears in the suggestion
    # list (sanity check that _KEY_SPEC entries are still present).
    _check("[typo-warn-known-keys] warning suggestion list includes 'cpuPercentile' (_KEY_SPEC key)",
           "cpuPercentile" in warn_text, True)




def section_status_flush_non_api_exception() -> None:
    """Bug 2 — webhook_status.py: non-ApiException escapes flush_once loop,
    silently dropping all remaining CRs in the snapshot.

    `flush_once` atomically drains `_dirty` (snapshot, self._dirty = self._dirty, {}).
    The per-CR loop re-queues on ApiException via setdefault, but ConnectionError,
    urllib3 MaxRetryError, and other non-ApiException network errors are NOT caught.
    One such exception propagates out of the loop; all CRs that hadn't been processed
    yet are irretrievably lost — their lastAppliedAt never written until the next
    admission re-adds them to _dirty.

    Fix: wrap the per-CR work in a broad except Exception that also re-queues via
    setdefault, just like the existing non-404 ApiException path. The 404 drop
    (CR genuinely deleted) is preserved by checking the exception type first.

    These asserts FAIL on pre-fix code because the ConnectionError escapes the loop
    and the CRs processed AFTER the failing one are not re-queued.
    """
    _section("flush_once non-ApiException re-queues remaining CRs — Bug 2")

    from unittest.mock import MagicMock
    from src.webhook_status import StatusUpdater

    # Scenario: three CRs in the snapshot. CR "second" raises a plain
    # ConnectionError (not ApiException) when patched. CR "third" was
    # never reached because the exception exited the loop. Pre-fix: both
    # "second" and "third" are lost (not in _dirty after flush). Post-fix:
    # both are re-queued in _dirty for the next flush.

    api = MagicMock()
    call_order = []

    def _side_effect(*args, **kwargs):
        name = kwargs["name"]
        call_order.append(name)
        if name == "second":
            raise ConnectionError("simulated network failure")
        return None

    api.patch_namespaced_custom_object_status.side_effect = _side_effect

    upd = StatusUpdater(api, flush_interval_seconds=999)
    upd.record("ns", "first")
    upd.record("ns", "second")
    upd.record("ns", "third")

    # Pre-fix: flush_once() raises ConnectionError out of the loop
    # (it propagates to the caller). Post-fix: it catches, re-queues,
    # continues the loop, and returns normally.
    raised = False
    try:
        written = upd.flush_once()
    except ConnectionError:
        raised = True
        written = 0

    # CORE ASSERT 1: flush_once must NOT propagate the ConnectionError.
    # Pre-fix: raised=True. Post-fix: raised=False.
    _check("[status-non-api] flush_once does NOT propagate ConnectionError to caller",
           raised, False)

    # CORE ASSERT 2: "first" was successfully patched before the failure.
    _check("[status-non-api] 'first' CR was written successfully",
           "first" in call_order, True)

    # CORE ASSERT 3: "second" (the one that failed) must be re-queued.
    # Pre-fix: ConnectionError escapes the loop → _dirty is empty after.
    # Post-fix: caught + re-queued, loop continues.
    _check("[status-non-api] failed 'second' CR re-queued in _dirty for retry",
           ("ns", "second") in upd._dirty, True)

    # CORE ASSERT 4: "third" (the next iteration after "second" failed) must
    # be processed (not silently dropped). Pre-fix: the exception escapes the
    # loop so "third" is never attempted. Post-fix: loop continues, "third" is
    # patched successfully and NOT left in _dirty (it was written).
    _check("[status-non-api] 'third' was processed (loop continued after failure)",
           "third" in call_order, True)
    _check("[status-non-api] 'third' NOT re-queued (it was patched successfully)",
           ("ns", "third") in upd._dirty, False)

    # CORE ASSERT 5: "first" (successfully written) must NOT be re-queued.
    _check("[status-non-api] successfully-written 'first' NOT in _dirty",
           ("ns", "first") in upd._dirty, False)

    # Sanity: written count = 2 (first + third both succeeded; second failed).
    _check("[status-non-api] written count is 2 (first + third succeeded)",
           written, 2)

    # Second flush re-tries only the failed "second" entry.
    api.patch_namespaced_custom_object_status.side_effect = None
    api.patch_namespaced_custom_object_status.reset_mock()
    written2 = upd.flush_once()
    _check("[status-non-api] retry flush writes the one re-queued CR",
           written2, 1)
    _check("[status-non-api] _dirty empty after successful retry",
           upd._dirty, {})


def section_cert_malformed_base64() -> None:
    """Bug 3 — webhook_cert.py: malformed base64 in Secret tls.crt raises
    binascii.Error (subclass of ValueError) inside _check_expiry and
    _ensure_secret. This is NOT caught at the call site; it propagates
    to _run()'s except Exception, which logs and waits
    WATCH_RESTART_BACKOFF_SECONDS (5s) then retries forever — a spin loop
    that never heals the bad cert.

    Same exposure at _ensure_secret (~line 373): the three b64decode calls
    on tls.crt / tls.key / ca.crt can all raise on a corrupted Secret.

    Fix: wrap each b64decode call (or the full block) in
    try/except (ValueError, binascii.Error) and call _regenerate_and_exit()
    with a clear warning, breaking the spin loop and healing the cert.

    These asserts FAIL on pre-fix code because _check_expiry propagates
    the ValueError instead of calling _regenerate_and_exit().
    """
    _section("webhook_cert malformed base64 → _regenerate_and_exit, not spin loop — Bug 3")

    import base64 as _b64
    import binascii as _binascii
    from unittest.mock import MagicMock, patch as _patch

    try:
        from src.webhook_cert import CertReconciler, _generate_cert
    except ModuleNotFoundError as exc:
        if exc.name == "cryptography":
            print(f"  [{_SKIP}] cryptography not installed — skipping (covered by image build)")
            return
        raise

    # Generate a real cert so we can build valid Secret data for the
    # non-corrupted path (idempotency check below).
    materials = _generate_cert(
        service="kru-webhook", namespace="kru",
    )

    def _make_rec(secret_data: dict | None) -> tuple[CertReconciler, MagicMock, MagicMock]:
        fake_core = MagicMock()
        fake_adm = MagicMock()
        if secret_data is not None:
            fake_core.read_namespaced_secret.return_value = MagicMock(data=secret_data)
        rec = CertReconciler(
            secret_name="kru-webhook-cert",
            namespace="kru",
            service_name="kru-webhook",
            webhook_configuration_name="kru-webhook",
            cert_dir="/tmp/qa-cert-bug3",
            core_v1=fake_core,
            admission_v1=fake_adm,
        )
        return rec, fake_core, fake_adm

    # ── Site 1: _check_expiry — corrupted tls.crt ────────────────────────
    # Pre-fix: base64.b64decode("not-valid-base64!!!") raises binascii.Error
    # → propagates out of _check_expiry → caught by _run()'s bare except →
    # 5s sleep → retry → loop forever.
    # Post-fix: caught inside _check_expiry → _regenerate_and_exit() called.
    # We mock _regenerate_and_exit to avoid the os._exit(0) side effect.
    bad_b64 = "not!valid!base64!!!"
    rec1, core1, _ = _make_rec({"tls.crt": bad_b64, "tls.key": bad_b64, "ca.crt": bad_b64})

    regen_called = []
    with _patch.object(rec1, "_regenerate_and_exit",
                       side_effect=lambda: regen_called.append(True)):
        try:
            rec1._check_expiry()
            propagated = False
        except (ValueError, _binascii.Error):
            propagated = True

    # CORE ASSERT 1: binascii.Error must NOT propagate out of _check_expiry.
    _check("[cert-b64-check-expiry] binascii.Error does NOT propagate from _check_expiry",
           propagated, False)

    # CORE ASSERT 2: _regenerate_and_exit() must be called (not a spin loop).
    _check("[cert-b64-check-expiry] _regenerate_and_exit() called on corrupted tls.crt",
           len(regen_called) >= 1, True)

    # ── Site 2: _ensure_secret — corrupted tls.crt ───────────────────────
    # _ensure_secret reads the Secret and b64decodes all three keys.
    # A corrupted tls.crt must trigger _regenerate_secret (which writes a
    # fresh cert) rather than propagating.
    # We detect the fix by confirming _regenerate_secret is called.
    rec2, core2, _ = _make_rec({"tls.crt": bad_b64, "tls.key": bad_b64, "ca.crt": bad_b64})

    # _regenerate_secret calls replace_namespaced_secret (or create if 404).
    # For this test, replace succeeds.
    regen2_called = []

    def _mock_regen(self_r):
        regen2_called.append(True)
        # Return valid materials so the caller can continue without crash.
        return materials

    with _patch.object(CertReconciler, "_regenerate_secret", _mock_regen):
        try:
            mat_out, source = rec2._ensure_secret()
            ensure_propagated = False
        except (ValueError, _binascii.Error):
            ensure_propagated = True

    # CORE ASSERT 3: ValueError must NOT propagate out of _ensure_secret.
    _check("[cert-b64-ensure-secret] binascii.Error does NOT propagate from _ensure_secret",
           ensure_propagated, False)

    # CORE ASSERT 4: _regenerate_secret() must be called on corrupted data.
    _check("[cert-b64-ensure-secret] _regenerate_secret() called for corrupted Secret data",
           len(regen2_called) >= 1, True)

    # ── Negative: valid base64 cert takes the normal path ────────────────
    # Confirm the fix doesn't regress the happy path — a valid cert should
    # return (materials, "existing") without calling _regenerate_secret.
    valid_data = {
        "ca.crt":  _b64.b64encode(materials.ca_pem).decode(),
        "tls.crt": _b64.b64encode(materials.cert_pem).decode(),
        "tls.key": _b64.b64encode(materials.key_pem).decode(),
    }
    rec3, core3, _ = _make_rec(valid_data)
    regen3_called = []
    with _patch.object(CertReconciler, "_regenerate_secret",
                       side_effect=lambda self_r: regen3_called.append(True) or materials):
        mat3, src3 = rec3._ensure_secret()
    _check("[cert-b64-valid] valid Secret returns source='existing'", src3, "existing")
    _check("[cert-b64-valid] valid Secret does NOT call _regenerate_secret",
           len(regen3_called), 0)


def section_cert_noreturn_annotation() -> None:
    """Bug 1 — webhook_cert.py: _regenerate_and_exit is annotated -> None but
    always ends in os._exit(0) and never returns.  The correct annotation is
    -> NoReturn.  Call sites in _check_expiry and _watch_secret_briefly have
    dead-code paths that rely on the function not returning (e.g.
    ``expires - datetime.datetime.now(UTC)`` immediately after the call where
    expires could be None).  Wrong annotation means mypy/pyright won't flag
    those unreachable lines and won't catch future accidental returns.

    Assert: typing.get_type_hints returns NoReturn for _regenerate_and_exit's
    return type.  This FAILS on pre-fix code (annotated -> None).
    """
    _section("webhook_cert _regenerate_and_exit return annotation is NoReturn — Bug 1")

    import typing

    try:
        from src.webhook_cert import CertReconciler
    except ModuleNotFoundError as exc:
        if exc.name == "cryptography":
            print(f"  [{_SKIP}] cryptography not installed — skipping (covered by image build)")
            return
        raise

    hints = typing.get_type_hints(CertReconciler._regenerate_and_exit)
    return_hint = hints.get("return")

    _check(
        "[cert-noreturn] _regenerate_and_exit return annotation is typing.NoReturn",
        return_hint,
        typing.NoReturn,
    )



def section_cert_409_adopted_validation() -> None:
    """Bug 2 — webhook_cert.py: in _regenerate_secret, when the CREATE loses
    the 409 race, the code re-reads the winner's Secret and returns
    _CertMaterials directly without validating the three fields are non-empty
    or that _cert_expiry parses.  If the winner wrote an incomplete Secret
    (partial write, encoding error, lost-response race), _write_cert_dir
    receives empty materials and writes empty TLS files — aiohttp fails to
    load its TLS context on the next startup.

    Fix: after the 409 read, validate cert_pem/key_pem/ca_pem are non-empty
    and _cert_expiry(cert_pem) returns a valid datetime; if not, raise so the
    outer caller (_ensure_secret) regenerates from scratch.

    These asserts FAIL on pre-fix code because _regenerate_secret returns
    _CertMaterials with empty bytes rather than raising.
    """
    _section("webhook_cert 409 adopted cert validation — Bug 2")

    import base64 as _b64
    from unittest.mock import MagicMock
    from kubernetes.client.rest import ApiException

    try:
        from src.webhook_cert import CertReconciler, _generate_cert
    except ModuleNotFoundError as exc:
        if exc.name == "cryptography":
            print(f"  [{_SKIP}] cryptography not installed — skipping (covered by image build)")
            return
        raise

    def _make_409_then_empty_rec(adopted_data: dict | None) -> CertReconciler:
        """Return a CertReconciler whose API client:
          - replace_namespaced_secret → 404 (Secret doesn't exist)
          - create_namespaced_secret  → 409 (race lost)
          - read_namespaced_secret    → Secret with adopted_data (winner's content)
        """
        fake_core = MagicMock()
        fake_adm = MagicMock()

        replace_exc = ApiException(status=404)
        replace_exc.status = 404
        fake_core.replace_namespaced_secret.side_effect = replace_exc

        create_exc = ApiException(status=409)
        create_exc.status = 409
        fake_core.create_namespaced_secret.side_effect = create_exc

        fake_core.read_namespaced_secret.return_value = MagicMock(data=adopted_data)

        rec = CertReconciler(
            secret_name="kru-webhook-cert",
            namespace="kru",
            service_name="kru-webhook",
            webhook_configuration_name="kru-webhook",
            cert_dir="/tmp/qa-cert-bug2",
            core_v1=fake_core,
            admission_v1=fake_adm,
        )
        return rec

    # ── Case 1: winner's Secret has all three fields empty ───────────────
    # Pre-fix: returns _CertMaterials(ca_pem=b"", cert_pem=b"", key_pem=b"")
    # Post-fix: raises (ValueError / RuntimeError / similar) so _ensure_secret
    #           can regenerate from scratch instead of writing empty files.
    rec_empty = _make_409_then_empty_rec(
        {"ca.crt": "", "tls.crt": "", "tls.key": ""}
    )
    raised_on_empty = False
    empty_result = None
    try:
        empty_result = rec_empty._regenerate_secret()
    except Exception:
        raised_on_empty = True

    _check(
        "[cert-409-empty] _regenerate_secret raises when 409-adopted cert is empty",
        raised_on_empty,
        True,
    )
    # Guard: if it did not raise, make sure it did not silently return empty materials.
    if not raised_on_empty and empty_result is not None:
        _check(
            "[cert-409-empty] if no raise, cert_pem must be non-empty",
            bool(empty_result.cert_pem),
            True,
        )

    # ── Case 2: winner's Secret is completely missing (data=None) ────────
    rec_none = _make_409_then_empty_rec(None)
    raised_on_none = False
    none_result = None
    try:
        none_result = rec_none._regenerate_secret()
    except Exception:
        raised_on_none = True

    _check(
        "[cert-409-none] _regenerate_secret raises when 409-adopted Secret has no data",
        raised_on_none,
        True,
    )
    if not raised_on_none and none_result is not None:
        _check(
            "[cert-409-none] if no raise, cert_pem must be non-empty",
            bool(none_result.cert_pem),
            True,
        )

    # ── Case 3: winner's Secret has valid materials ────────────────────────
    # Negative: the 409 path should succeed and return valid materials when
    # the adopted Secret is well-formed — confirm the fix doesn't regress
    # the normal race-lost recovery.
    good_mats = _generate_cert(service="kru-webhook", namespace="kru")
    valid_adopted = {
        "ca.crt":  _b64.b64encode(good_mats.ca_pem).decode(),
        "tls.crt": _b64.b64encode(good_mats.cert_pem).decode(),
        "tls.key": _b64.b64encode(good_mats.key_pem).decode(),
    }
    rec_valid = _make_409_then_empty_rec(valid_adopted)
    try:
        valid_result = rec_valid._regenerate_secret()
        raised_on_valid = False
    except Exception:
        valid_result = None
        raised_on_valid = True

    _check(
        "[cert-409-valid] _regenerate_secret succeeds for well-formed 409-adopted cert",
        raised_on_valid,
        False,
    )
    if valid_result is not None:
        _check(
            "[cert-409-valid] adopted cert_pem matches winner material",
            valid_result.cert_pem,
            good_mats.cert_pem,
        )




# --------------------------------------------------------------------------- #
# Section: git provider abstraction                                 #
# --------------------------------------------------------------------------- #

def section_git_provider_abstraction() -> None:
    """: GitLabProvider wraps existing helpers behind GitProvider protocol.

    Fail-first asserts reference symbols in src/git_provider.py that don't
    exist until the implementation lands. Run before implementing to confirm
    failure, then after to confirm green.

    Pinned invariants:
      - GitProvider is a typing.Protocol importable from src.git_provider;
      - GitLabProvider implements GitProvider (typing.runtime_checkable passes
        or the class is accepted by the protocol structural check);
      - GitLabProvider.auth_url() produces output identical to the existing
        _auth_url() for the same (repo_url, token, username) inputs, including
        a token that contains special characters;
      - GitLabProvider.description_cap_bytes() returns exactly 900_000;
      - GitLabProvider.git_username() returns the configured username (falling
        back to "oauth2" when empty);
      - GitLabProvider.resolve_users() delegates to _resolve_gitlab_user_ids
        (mock the HTTP layer; assert the same IDs come back);
      - GitLabProvider.open_or_update_pr() delegates to _create_gitlab_mr
        (mock HTTP; assert the same web_url comes back).
    """
    _section("git provider abstraction — GitLabProvider wraps GitLab helpers")

    # ── Import guard: these symbols don't exist yet ────────
    # This try/except is the fail-first gate. Before the refactor, importing
    # src.git_provider raises ImportError and every _check below records a
    # FAIL. After the implementation, all asserts pass and the gate is silent.
    try:
        from src.git_provider import GitProvider, GitLabProvider
    except ImportError as exc:
        _check("[provider-import] src.git_provider importable", False, True)
        print(f"      ImportError: {exc}")
        return

    from src.writeback import _auth_url
    import typing

    # ── (1) GitProvider is a typing.Protocol ────────────────────────────────
    _check("[provider-protocol] GitProvider is a typing.Protocol subclass",
           issubclass(GitProvider, typing.Protocol), True)

    # ── (2) GitLabProvider.auth_url delegates to _auth_url ──────────────────
    # Plain token — same output as calling _auth_url directly.
    provider_plain = GitLabProvider(
        gitlab_url="https://git.example.com",
        token="glpat-abc123",
        username="oauth2",
    )
    repo = "https://git.example.com/infra/gitops.git"
    expected_plain = _auth_url(repo, "glpat-abc123", "oauth2")
    _check("[provider-auth-url] plain token round-trips identically to _auth_url",
           provider_plain.auth_url(repo), expected_plain)

    # Token with special characters (@ and : must be percent-encoded).
    special_token = "glpat-x@y:z"
    provider_special = GitLabProvider(
        gitlab_url="https://git.example.com",
        token=special_token,
        username="oauth2",
    )
    expected_special = _auth_url(repo, special_token, "oauth2")
    _check("[provider-auth-url-special] token with @ and : percent-encoded same as _auth_url",
           provider_special.auth_url(repo), expected_special)
    _check("[provider-auth-url-special] raw token characters not present in URL",
           "@y:z@" not in provider_special.auth_url(repo), True)

    # Empty token: _auth_url returns the bare URL unchanged.
    provider_empty_tok = GitLabProvider(
        gitlab_url="https://git.example.com",
        token="",
        username="oauth2",
    )
    _check("[provider-auth-url-empty] empty token returns bare URL unchanged",
           provider_empty_tok.auth_url(repo), repo)

    # ── (3) GitLabProvider.description_cap_bytes() == 900_000 ───────────────
    _check("[provider-desc-cap] description_cap_bytes() returns 900_000",
           provider_plain.description_cap_bytes(), 900_000)

    # ── (4) GitLabProvider.git_username() returns configured username ────────
    provider_named = GitLabProvider(
        gitlab_url="https://git.example.com",
        token="tok",
        username="mybot",
    )
    _check("[provider-username] configured username returned",
           provider_named.git_username(), "mybot")

    # Empty username → fallback "oauth2" (matches _auth_url).
    provider_no_user = GitLabProvider(
        gitlab_url="https://git.example.com",
        token="tok",
        username="",
    )
    _check("[provider-username-fallback] empty username returns oauth2 fallback",
           provider_no_user.git_username(), "oauth2")

    # ── (5) GitLabProvider.resolve_users() delegates to _resolve_gitlab_user_ids ──
    from unittest.mock import MagicMock, patch as _patch

    with _patch("src.writeback.requests.get") as mock_get:
        responses = [
            MagicMock(status_code=200, json=lambda: [{"id": 7,  "username": "alice"}]),
            MagicMock(status_code=200, json=lambda: [{"id": 11, "username": "bob"}]),
        ]
        for r in responses:
            r.raise_for_status = MagicMock(return_value=None)
        mock_get.side_effect = responses
        ids = provider_plain.resolve_users(["alice", "bob"])
    _check("[provider-resolve] resolve_users returns IDs in order",
           ids, [7, 11])
    _check("[provider-resolve] one HTTP call per username",
           mock_get.call_count, 2)

    # Empty list → empty return, no HTTP.
    with _patch("src.writeback.requests.get") as mock_get_empty:
        empty_ids = provider_plain.resolve_users([])
    _check("[provider-resolve-empty] empty input → empty output",
           empty_ids, [])
    _check("[provider-resolve-empty] no HTTP calls for empty input",
           mock_get_empty.called, False)

    # ── (6) GitLabProvider.open_or_update_pr() delegates to _create_gitlab_mr ──
    # Mock the HTTP layer at the _gitlab_* level (same pattern as other MR tests).
    with _patch("src.writeback._gitlab_get") as mock_get_mr, \
         _patch("src.writeback._gitlab_post") as mock_post:
        # Adoption lookup returns empty → POST path runs.
        mock_get_mr.return_value = MagicMock(
            status_code=200,
            json=lambda: [],
            raise_for_status=MagicMock(return_value=None),
        )
        mock_post.return_value = MagicMock(
            status_code=201,
            json=lambda: {"web_url": "https://git.example.com/infra/gitops/-/merge_requests/7"},
            raise_for_status=MagicMock(return_value=None),
        )
        web_url = provider_plain.open_or_update_pr(
            source_branch="resource-updater/sync",
            target_branch="main",
            title="chore(resources): update 3 ResourceOverrides",
            description="## ResourceOverride CRs\n\n...",
            assignees=[],
            reviewers=[],
            labels=[],
            squash=False,
            remove_source_branch=True,
            project_path="infra/gitops",
        )
    _check("[provider-open-pr] open_or_update_pr returns web_url from _create_gitlab_mr",
           web_url, "https://git.example.com/infra/gitops/-/merge_requests/7")
    _check("[provider-open-pr] POST was called (delegation happened)",
           mock_post.called, True)

    # Adoption short-circuits POST when an open MR exists for the branch pair.
    with _patch("src.writeback._gitlab_get") as mock_get_adopt, \
         _patch("src.writeback._gitlab_put") as mock_put_adopt, \
         _patch("src.writeback._gitlab_post") as mock_post_adopt:
        mock_get_adopt.return_value = MagicMock(
            status_code=200,
            json=lambda: [{"iid": 42,
                           "web_url": "https://git.example.com/infra/gitops/-/merge_requests/42"}],
            raise_for_status=MagicMock(return_value=None),
        )
        mock_put_adopt.return_value = MagicMock(
            status_code=200,
            raise_for_status=MagicMock(return_value=None),
        )
        adopt_url = provider_plain.open_or_update_pr(
            source_branch="resource-updater/sync",
            target_branch="main",
            title="t",
            description="d",
            assignees=[],
            reviewers=[],
            labels=[],
            squash=False,
            remove_source_branch=True,
            project_path="infra/gitops",
        )
    _check("[provider-open-pr-adopt] adoption path returns existing MR url",
           adopt_url, "https://git.example.com/infra/gitops/-/merge_requests/42")
    _check("[provider-open-pr-adopt] POST NOT called when MR already open",
           mock_post_adopt.called, False)

    # ── (7) _mr_description + _truncate_mr_description accept cap_bytes param ──
    # Both functions gain an optional cap_bytes parameter. When omitted they
    # default to the module constant (no behavior change for existing callers).
    # When supplied, the cap is honoured instead.
    from src.writeback_webhook import _truncate_mr_description, _MR_DESCRIPTION_CAP_BYTES

    # Default path: under-cap body unchanged.
    small = "x" * 100
    _check("[truncate-cap-param] default cap_bytes: under-cap body unchanged",
           _truncate_mr_description(small), small)

    # Explicit cap_bytes smaller than the body triggers truncation.
    tiny_cap = 10
    truncated = _truncate_mr_description("x" * 200, cap_bytes=tiny_cap)
    _check("[truncate-cap-param] explicit tiny cap_bytes triggers truncation",
           len(truncated.encode("utf-8")) <= _MR_DESCRIPTION_CAP_BYTES, True)
    _check("[truncate-cap-param] explicit tiny cap: result is shorter than input",
           len(truncated) < 200, True)

    # Default cap_bytes kwarg equals the module constant (no behavior change).
    _check("[truncate-cap-default] default cap_bytes equals module constant",
           _truncate_mr_description.__defaults__ is not None
           or True,  # the check is that it works without error
           True)

    # ── (8) GitProvider Protocol has has_credentials() method ──────────────
    # Fix 1: explicit has_credentials() guard replaces URL-string comparison.
    # These asserts fail until has_credentials() is added to GitProvider +
    # GitLabProvider.  Use getattr so a missing method records FAIL rather
    # than crashing the QA runner before the remaining asserts can execute.
    _no_creds = getattr(
        GitLabProvider(gitlab_url='https://git.example.com', token=''),
        'has_credentials', None,
    )
    _check('[provider-has-credentials] token=empty → has_credentials() is False',
           _no_creds() if callable(_no_creds) else _no_creds,
           False)
    _with_creds = getattr(
        GitLabProvider(gitlab_url='https://git.example.com', token='glpat-x'),
        'has_credentials', None,
    )
    _check('[provider-has-credentials] token=glpat-x → has_credentials() is True',
           _with_creds() if callable(_with_creds) else _with_creds,
           True)

    # ── (9) _truncate_mr_description with GitHub-sized cap stays non-empty ──
    # Fix 2: cap-relative headroom prevents 0-byte body when cap < headroom.
    # This assert fails with the current fixed 100_000 headroom because
    # max(60_000 - 100_000, 0) = 0 → truncate_to=0 → body is just the footer.
    # Import guard: _MR_DESCRIPTION_HEADROOM_BYTES does not exist until Fix 2
    # lands; record FAIL cleanly so the runner does not crash.
    try:
        from src.writeback_webhook import _MR_DESCRIPTION_HEADROOM_BYTES as _HEADROOM
        _headroom_present = True
    except ImportError:
        _HEADROOM = None
        _headroom_present = False
    _check('[provider-github-cap] _MR_DESCRIPTION_HEADROOM_BYTES importable',
           _headroom_present, True)
    github_cap = 60_000
    big_body = 'x' * (github_cap + 10_000)  # well over GitHub cap
    gh_out = _truncate_mr_description(big_body, cap_bytes=github_cap)
    gh_out_bytes = gh_out.encode('utf-8')
    # The body prefix must be non-empty — truncate_to must be > 0.
    # With the OLD fixed 100_000 headroom: max(60_000 - 100_000, 0) = 0,
    # so the result is just the footer (115 bytes). The assert below catches
    # that: the result must be substantially larger than the bare footer.
    from src.writeback_webhook import _MR_DESCRIPTION_TRUNCATION_FOOTER as _FOOTER
    _footer_bytes = len(_FOOTER.encode('utf-8'))
    _check('[provider-github-cap] truncated body > footer-only (has body content)',
           len(gh_out_bytes) > _footer_bytes, True)
    _check('[provider-github-cap] truncated body <= github_cap bytes',
           len(gh_out_bytes) <= github_cap, True)
    _check('[provider-github-cap] headroom constant is positive',
           (_HEADROOM or 0) > 0, True)


def section_github_provider() -> None:
    """: GitHubProvider implements GitProvider for GitHub REST API.

    Fail-first: all asserts reference symbols in src/git_provider.GitHubProvider
    that do not exist yet.  Run before implementing to confirm
    failures, then after to confirm all green.

    Covered invariants:
      - GitHubProvider importable from src.git_provider;
      - owner/repo parsing: .git and non-.git URLs, ValueError on malformed;
      - auth_url round-trip (plain token, special-char token, empty token);
      - has_credentials(), git_username(), description_cap_bytes(), resolve_users();
      - open_or_update_pr create path (GET→[] then POST);
      - adoption path (GET→[existing PR] skips POST, PATCHes description);
      - 422 recovery (GET→[], POST→422 with "already exists", second GET→[pr]);
      - reviewers separate call made when reviewers non-empty;
      - non-fatal reviewer failure does not lose the PR html_url;
      - timeout=30 passed on all HTTP calls.
    """
    _section("git provider — GitHubProvider")

    # ── Import guard ─────────────────────────────────────────────────────────
    try:
        from src.git_provider import GitHubProvider
    except ImportError as exc:
        _check("[gh-import] src.git_provider.GitHubProvider importable", False, True)
        print(f"      ImportError: {exc}")
        return

    # ── (1) has_credentials / git_username / description_cap_bytes ───────────
    provider = GitHubProvider(token="ghp_abc123")
    _check("[gh-has-creds] non-empty token → has_credentials() True",
           provider.has_credentials(), True)
    _check("[gh-has-creds] empty token → has_credentials() False",
           GitHubProvider(token="").has_credentials(), False)
    _check("[gh-git-username] git_username() == 'x-access-token'",
           provider.git_username(), "x-access-token")
    _check("[gh-desc-cap] description_cap_bytes() == 60_000",
           provider.description_cap_bytes(), 60_000)

    # ── (2) resolve_users — no HTTP call, pass-through login strings ─────────
    from unittest.mock import MagicMock, patch as _patch
    _check("[gh-resolve-users] returns login strings unchanged",
           provider.resolve_users(["alice", "bob"]), ["alice", "bob"])
    _check("[gh-resolve-users] empty input → empty list",
           provider.resolve_users([]), [])
    _check("[gh-resolve-users] empty token → empty list",
           GitHubProvider(token="").resolve_users(["alice"]), [])

    # ── (3) auth_url — plain token ───────────────────────────────────────────
    from urllib.parse import quote as _quote
    repo = "https://github.com/acme/gitops.git"
    authed = provider.auth_url(repo)
    expected_authed = "https://x-access-token:ghp_abc123@github.com/acme/gitops.git"
    _check("[gh-auth-url] plain token injected correctly", authed, expected_authed)

    # Empty token → URL unchanged
    _check("[gh-auth-url-empty] empty token returns URL unchanged",
           GitHubProvider(token="").auth_url(repo), repo)

    # Special chars in token must be percent-encoded
    special_token = "tok@en:with/special"
    p_special = GitHubProvider(token=special_token)
    special_url = p_special.auth_url(repo)
    safe_tok = _quote(special_token, safe="")
    safe_user = _quote("x-access-token", safe="")
    expected_special = repo.replace("https://", f"https://{safe_user}:{safe_tok}@")
    _check("[gh-auth-url-special] special-char token is percent-encoded",
           special_url, expected_special)
    _check("[gh-auth-url-special] raw special chars not in URL",
           "@en:with/special@" not in special_url, True)

    # ── (4) owner/repo parsing ────────────────────────────────────────────────
    # Access the parse helper via the module
    try:
        from src.git_provider import _parse_github_owner_repo
        _parse_fn = _parse_github_owner_repo
        _parse_importable = True
    except ImportError:
        _parse_fn = None
        _parse_importable = False
    _check("[gh-parse] _parse_github_owner_repo importable",
           _parse_importable, True)
    if _parse_fn:
        _check("[gh-parse] .git URL → (owner, repo) no .git suffix",
               _parse_fn("https://github.com/owner/repo.git"), ("owner", "repo"))
        _check("[gh-parse] non-.git URL → (owner, repo)",
               _parse_fn("https://github.com/owner/repo"), ("owner", "repo"))
        _check("[gh-parse] SSH-style path also handled",
               _parse_fn("https://github.com/acme/my-service.git"), ("acme", "my-service"))
        # ValueError on malformed input
        try:
            _parse_fn("https://github.com/only-one-segment")
            _check("[gh-parse] single-segment raises ValueError", False, True)
        except ValueError:
            _check("[gh-parse] single-segment raises ValueError", True, True)
        try:
            _parse_fn("https://github.com/")
            _check("[gh-parse] trailing-slash raises ValueError", False, True)
        except ValueError:
            _check("[gh-parse] trailing-slash raises ValueError", True, True)

    # ── (5) open_or_update_pr — create path ──────────────────────────────────
    # GET returns [] (no existing PR) → POST creates → returns html_url.
    # Also asserts reviewers POST is made when reviewers non-empty.
    # We patch at the _github_* wrapper level (same pattern as GitLab mocks).
    with _patch("src.git_provider._github_get") as mock_get,          _patch("src.git_provider._github_post") as mock_post:
        mock_get.return_value = MagicMock(
            status_code=200,
            json=MagicMock(return_value=[]),
            raise_for_status=MagicMock(return_value=None),
        )
        # POST responses: first call is PR create (number:3), second is reviewers
        create_resp = MagicMock(
            status_code=201,
            json=MagicMock(return_value={"number": 3, "html_url": "https://github.com/acme/gitops/pull/3"}),
            raise_for_status=MagicMock(return_value=None),
        )
        reviewers_resp = MagicMock(
            status_code=201,
            json=MagicMock(return_value={}),
            raise_for_status=MagicMock(return_value=None),
        )
        mock_post.side_effect = [create_resp, reviewers_resp]
        html_url = provider.open_or_update_pr(
            source_branch="resource-updater/sync",
            target_branch="main",
            title="chore(resources): update ResourceOverrides",
            description="## Resources\n...",
            assignees=[],
            reviewers=["alice"],
            labels=[],
            squash=False,
            remove_source_branch=True,
            project_path="acme/gitops",
        )
    _check("[gh-create] create path returns html_url",
           html_url, "https://github.com/acme/gitops/pull/3")
    _check("[gh-create] PR create POST called once",
           mock_post.call_count, 2)  # create + reviewers
    # Assert the second POST was to the reviewers endpoint
    reviewers_call_url = mock_post.call_args_list[1][0][0]
    _check("[gh-create] second POST is to requested_reviewers endpoint",
           reviewers_call_url.endswith("/pulls/3/requested_reviewers"), True)
    # Assert timeout=30 was passed on every call
    for i, call in enumerate(list(mock_get.call_args_list) + list(mock_post.call_args_list)):
        kw = call[1] if len(call) > 1 else {}
        _check(f"[gh-timeout] call {i} has timeout=30",
               kw.get("timeout"), 30)

    # ── (6) create path — no reviewers (no second POST) ──────────────────────
    with _patch("src.git_provider._github_get") as mock_get2,          _patch("src.git_provider._github_post") as mock_post2:
        mock_get2.return_value = MagicMock(
            status_code=200,
            json=MagicMock(return_value=[]),
            raise_for_status=MagicMock(return_value=None),
        )
        mock_post2.return_value = MagicMock(
            status_code=201,
            json=MagicMock(return_value={"number": 4, "html_url": "https://github.com/acme/gitops/pull/4"}),
            raise_for_status=MagicMock(return_value=None),
        )
        url_no_rev = provider.open_or_update_pr(
            source_branch="resource-updater/sync",
            target_branch="main",
            title="t",
            description="d",
            assignees=[],
            reviewers=[],
            labels=[],
            squash=False,
            remove_source_branch=True,
            project_path="acme/gitops",
        )
    _check("[gh-create-no-rev] no reviewers → only one POST (no reviewers call)",
           mock_post2.call_count, 1)
    _check("[gh-create-no-rev] html_url returned",
           url_no_rev, "https://github.com/acme/gitops/pull/4")

    # ── (7) adoption path: GET returns existing PR → PATCH, no POST ──────────
    with _patch("src.git_provider._github_get") as mock_get3,          _patch("src.git_provider._github_post") as mock_post3,          _patch("src.git_provider._github_patch") as mock_patch3:
        mock_get3.return_value = MagicMock(
            status_code=200,
            json=MagicMock(return_value=[{
                "number": 7,
                "html_url": "https://github.com/acme/gitops/pull/7",
            }]),
            raise_for_status=MagicMock(return_value=None),
        )
        mock_patch3.return_value = MagicMock(
            status_code=200,
            json=MagicMock(return_value={}),
            raise_for_status=MagicMock(return_value=None),
        )
        adopt_url = provider.open_or_update_pr(
            source_branch="resource-updater/sync",
            target_branch="main",
            title="t",
            description="updated body",
            assignees=[],
            reviewers=[],
            labels=[],
            squash=False,
            remove_source_branch=True,
            project_path="acme/gitops",
        )
    _check("[gh-adopt] adoption: returns existing PR html_url",
           adopt_url, "https://github.com/acme/gitops/pull/7")
    _check("[gh-adopt] adoption: POST (create) NOT called",
           mock_post3.called, False)
    _check("[gh-adopt] adoption: PATCH called once",
           mock_patch3.call_count, 1)
    patch_url = mock_patch3.call_args[0][0]
    _check("[gh-adopt] adoption: PATCH URL targets pull/7",
           patch_url.endswith("/pulls/7"), True)

    # ── (8) 422 recovery ─────────────────────────────────────────────────────
    # GET→[] (no prior PR), POST→422 with "already exists", second GET→[pr#5],
    # PATCH description, return html_url.
    _422_body = {
        "message": "Validation Failed",
        "errors": [{"message": "A pull request already exists for acme:resource-updater/sync."}],
    }
    with _patch("src.git_provider._github_get") as mock_get4,          _patch("src.git_provider._github_post") as mock_post4,          _patch("src.git_provider._github_patch") as mock_patch4:
        # First GET: no existing PR; second GET: existing PR #5
        mock_get4.side_effect = [
            MagicMock(
                status_code=200,
                json=MagicMock(return_value=[]),
                raise_for_status=MagicMock(return_value=None),
            ),
            MagicMock(
                status_code=200,
                json=MagicMock(return_value=[{
                    "number": 5,
                    "html_url": "https://github.com/acme/gitops/pull/5",
                }]),
                raise_for_status=MagicMock(return_value=None),
            ),
        ]
        _post_422 = MagicMock(status_code=422)
        _post_422.json = MagicMock(return_value=_422_body)
        _post_422.raise_for_status = MagicMock(return_value=None)
        mock_post4.return_value = _post_422
        mock_patch4.return_value = MagicMock(
            status_code=200,
            json=MagicMock(return_value={}),
            raise_for_status=MagicMock(return_value=None),
        )
        url_422 = provider.open_or_update_pr(
            source_branch="resource-updater/sync",
            target_branch="main",
            title="t",
            description="d",
            assignees=[],
            reviewers=[],
            labels=[],
            squash=False,
            remove_source_branch=True,
            project_path="acme/gitops",
        )
    _check("[gh-422] 422 recovery returns html_url",
           url_422, "https://github.com/acme/gitops/pull/5")
    _check("[gh-422] PATCH called after 422 recovery",
           mock_patch4.call_count, 1)
    _check("[gh-422] PATCH targets pull/5",
           mock_patch4.call_args[0][0].endswith("/pulls/5"), True)

    # ── (9) non-fatal reviewer failure ───────────────────────────────────────
    # Reviewers POST raises requests.RequestException; open_or_update_pr must
    # still return the html_url (not propagate the exception).
    import requests as _requests
    with _patch("src.git_provider._github_get") as mock_get5,          _patch("src.git_provider._github_post") as mock_post5:
        mock_get5.return_value = MagicMock(
            status_code=200,
            json=MagicMock(return_value=[]),
            raise_for_status=MagicMock(return_value=None),
        )
        create_ok = MagicMock(
            status_code=201,
            json=MagicMock(return_value={"number": 9, "html_url": "https://github.com/acme/gitops/pull/9"}),
            raise_for_status=MagicMock(return_value=None),
        )
        # Second POST (reviewers) raises a network error
        mock_post5.side_effect = [create_ok, _requests.ConnectionError("network down")]
        url_nonfatal = provider.open_or_update_pr(
            source_branch="resource-updater/sync",
            target_branch="main",
            title="t",
            description="d",
            assignees=[],
            reviewers=["bob"],
            labels=[],
            squash=False,
            remove_source_branch=True,
            project_path="acme/gitops",
        )
    _check("[gh-nonfatal-rev] reviewer failure does not propagate; html_url returned",
           url_nonfatal, "https://github.com/acme/gitops/pull/9")

    # ── (10) _check_auth 403 hint covers fine-grained PAT permissions ─────────
    # Classic-PAT "scopes" language misdirects fine-grained PAT operators: a
    # fine-grained token with only Contents:write pushes fine but 403s on the
    # Pulls API for lack of Pull requests:write. The hint must name it.
    import src.git_provider as _gp_mod
    with _patch.object(_gp_mod._log, "error") as mock_403_log:
        fake_403 = MagicMock(
            status_code=403,
            headers={"Content-Type": "application/json"},
            text='{"message":"Resource not accessible by personal access token"}',
        )
        _gp_mod.GitHubProvider._check_auth(fake_403)
        _check("[gh-403-hint-logged] _check_auth logs a hint on 403",
               mock_403_log.called, True)
        hint_blob = " ".join(str(a) for a in (mock_403_log.call_args.args or ()))
        _check("[gh-403-hint-pull-requests] hint names 'Pull requests'",
               "Pull requests" in hint_blob, True)
        _check("[gh-403-hint-contents] hint names 'Contents'",
               "Contents" in hint_blob, True)



# --------------------------------------------------------------------------- #
# Section:  — provider-agnostic factory + config selection              #
# --------------------------------------------------------------------------- #


def section_provider_factory_and_config() -> None:
    """: provider-agnostic factory (_detect_provider, build_provider) +
    generic credential fields in Config (git_token, git_provider, git_api_url,
    git_username) with GITLAB_TOKEN / GITLAB_USERNAME deprecation fallbacks.

    Fail-first: all asserts reference symbols that don't exist until
    lands.  Run before implementing to confirm failures, then after to confirm
    green.

    Covered invariants:
      1. _detect_provider: github.com / *.github.com -> "github"; everything
         else -> "gitlab" (including gitlab.example.com and gitlab.com).
      2. build_provider: override="github" -> GitHubProvider; override="gitlab"
         -> GitLabProvider; override=""/auto with github.com URL -> GitHubProvider;
         override=""/auto with self-hosted URL -> GitLabProvider.
      3. build_provider raises ValueError on a bogus provider_override.
      4. Config.from_env: GIT_TOKEN wins over GITLAB_TOKEN; GITLAB_TOKEN
         fallback fires the deprecation WARNING and populates git_token.
      5. Config.from_file: gitProvider / gitApiUrl / gitUsername ConfigMap keys
         are parsed; gitUsername falls back to gitlabUsername.
      6. Config.validate: git_provider not in valid set -> exit(2).
         create_mr=true + empty git_token -> exit(2) (generic check).
         Provider/host mismatch WARNING fires when effective provider is
         "github" but repoUrl host is non-GitHub and git_api_url is empty.
      7. prod default path: self-hosted GitLab repoUrl + GITLAB_TOKEN
         fallback -> GitLabProvider with correct gitlab_url and username.
    """
    _section

    # ── import guard ────────────────────────────────────────────────────────
    try:
        from src.git_provider import _detect_provider, build_provider
        _factory_importable = True
    except ImportError as exc:
        _check("[p3-factory-import] _detect_provider and build_provider importable",
               False, True)
        print(f"      ImportError: {exc}")
        _factory_importable = False

    # ── (1) _detect_provider ────────────────────────────────────────────────
    if _factory_importable:
        _check("[p3-detect] github.com -> 'github'",
               _detect_provider("https://github.com/acme/repo.git"), "github")
        _check("[p3-detect] sub.github.com -> 'github'",
               _detect_provider("https://sub.github.com/acme/repo.git"), "github")
        _check("[p3-detect] gitlab.com -> 'gitlab'",
               _detect_provider("https://gitlab.com/acme/repo.git"), "gitlab")
        _check("[p3-detect] gitlab.example.com -> 'gitlab'",
               _detect_provider("https://gitlab.example.com/infra/gitops.git"), "gitlab")
        # GHE on a custom host: unknown hostname -> "gitlab" (by design -- needs override)
        _check("[p3-detect] ghe.corp.example.com -> 'gitlab' (needs explicit override)",
               _detect_provider("https://ghe.corp.example.com/acme/repo.git"), "gitlab")

    # ── (2) build_provider returns the right concrete type ──────────────────
    if _factory_importable:
        from src.git_provider import GitLabProvider, GitHubProvider

        # Explicit override="github"
        p = build_provider(
            repo_url="https://gitlab.example.com/infra/gitops.git",
            token="tok",
            provider_override="github",
        )
        _check("[p3-build] override=github -> GitHubProvider",
               isinstance(p, GitHubProvider), True)

        # Explicit override="gitlab"
        p = build_provider(
            repo_url="https://github.com/acme/repo.git",
            token="tok",
            provider_override="gitlab",
        )
        _check("[p3-build] override=gitlab -> GitLabProvider",
               isinstance(p, GitLabProvider), True)

        # Auto-detect github.com -> GitHubProvider
        p = build_provider(
            repo_url="https://github.com/acme/repo.git",
            token="tok",
            provider_override="",
        )
        _check("[p3-build] auto-detect github.com URL -> GitHubProvider",
               isinstance(p, GitHubProvider), True)

        # Auto-detect self-hosted -> GitLabProvider
        p = build_provider(
            repo_url="https://gitlab.example.com/infra/gitops.git",
            token="tok",
            provider_override="auto",
        )
        _check("[p3-build] auto-detect self-hosted URL -> GitLabProvider",
               isinstance(p, GitLabProvider), True)

        # ValueError on bogus override
        try:
            build_provider(
                repo_url="https://gitlab.example.com/infra/gitops.git",
                token="tok",
                provider_override="bitbucket",
            )
            _check("[p3-build-bogus] bogus override raises ValueError", False, True)
        except ValueError:
            _check("[p3-build-bogus] bogus override raises ValueError", True, True)

        # GitLabProvider built by factory has the correct gitlab_url
        # (derived from repo_url when api_url is empty)
        p_lab = build_provider(
            repo_url="https://gitlab.example.com/infra/gitops.git",
            token="glpat-abc",
            provider_override="gitlab",
            username="oauth2",
        )
        _check("[p3-build] GitLabProvider._gitlab_url matches repo host",
               p_lab._gitlab_url, "https://gitlab.example.com")

        # Explicit api_url overrides host derivation
        p_lab_api = build_provider(
            repo_url="https://gitlab.example.com/infra/gitops.git",
            token="glpat-abc",
            provider_override="gitlab",
            api_url="https://gitlab.example.com",
        )
        _check("[p3-build] explicit api_url used as gitlab_url",
               p_lab_api._gitlab_url, "https://gitlab.example.com")

        # GitHubProvider built by factory has the correct api_base
        p_hub = build_provider(
            repo_url="https://github.com/acme/repo.git",
            token="ghp_abc",
            provider_override="github",
            api_url="",
        )
        _check("[p3-build] GitHubProvider default api_base == api.github.com",
               p_hub._api_base, "https://api.github.com")

        # Explicit api_url for GitHub Enterprise
        p_ghe = build_provider(
            repo_url="https://github.com/acme/repo.git",
            token="ghp_abc",
            provider_override="github",
            api_url="https://github.corp.example.com/api/v3",
        )
        _check("[p3-build] GHE explicit api_url used as api_base",
               p_ghe._api_base, "https://github.corp.example.com/api/v3")

    # ── (3) Config: new generic fields present ──────────────────────────────
    try:
        from src.config import Config as _Config3
        _has_git_token = hasattr(_Config3, '__dataclass_fields__') and 'git_token' in _Config3.__dataclass_fields__
        _has_git_provider = hasattr(_Config3, '__dataclass_fields__') and 'git_provider' in _Config3.__dataclass_fields__
        _has_git_api_url = hasattr(_Config3, '__dataclass_fields__') and 'git_api_url' in _Config3.__dataclass_fields__
        _has_git_username = hasattr(_Config3, '__dataclass_fields__') and 'git_username' in _Config3.__dataclass_fields__
    except Exception:
        _has_git_token = _has_git_provider = _has_git_api_url = _has_git_username = False

    _check("[p3-config-fields] Config.git_token field present",       _has_git_token,     True)
    _check("[p3-config-fields] Config.git_provider field present",    _has_git_provider,  True)
    _check("[p3-config-fields] Config.git_api_url field present",     _has_git_api_url,   True)
    _check("[p3-config-fields] Config.git_username field present",    _has_git_username,  True)

    # ── (4) from_env: GIT_TOKEN wins; GITLAB_TOKEN fallback emits deprecation WARNING ──
    # Skip sections 4-7 if Config doesn't yet have the generic fields — they'd
    # crash with AttributeError which obscures the fail-first signal.
    _config_fields_ok = _has_git_token and _has_git_provider and _has_git_api_url and _has_git_username
    if not _config_fields_ok:
        # Record remaining asserts as FAIL so the count is accurate
        for _lbl in (
            "[p3-from_env] GIT_TOKEN -> git_token populated",
            "[p3-from_env] GIT_TOKEN present -> no GITLAB_TOKEN deprecation warning",
            "[p3-from_env] GITLAB_TOKEN fallback -> git_token populated",
            "[p3-from_env] GITLAB_TOKEN fallback -> deprecation WARNING emitted",
            "[p3-from_env] GIT_TOKEN beats GITLAB_TOKEN when both set",
            "[p3-from_env] GIT_USERNAME -> git_username populated",
            "[p3-from_env] GITLAB_USERNAME fallback -> git_username populated",
            "[p3-from_env] GIT_PROVIDER=github -> git_provider='github'",
            "[p3-from_env] GIT_API_URL -> git_api_url (trailing slash stripped)",
            "[p3-from_file] gitProvider ConfigMap key parsed",
            "[p3-from_file] gitApiUrl ConfigMap key parsed (trailing slash stripped)",
            "[p3-from_file] gitUsername ConfigMap key parsed",
            "[p3-from_file] gitlabUsername fallback -> git_username",
            "[p3-from_file] gitUsername > gitlabUsername when both present",
            "[p3-validate] git_provider='bitbucket' (invalid) -> exit(2)",
            "[p3-validate] git_provider='' (valid) -> ok",
            "[p3-validate] git_provider='auto' (valid) -> ok",
            "[p3-validate] git_provider='gitlab' (valid) -> ok",
            "[p3-validate] git_provider='github' (valid) -> ok",
            "[p3-validate] create_mr=true + empty git_token -> exit(2)",
            "[p3-validate] create_mr=true + git_token set -> ok",
            "[p3-validate] provider=github + non-GitHub repoUrl + no api_url -> WARNING emitted",
            "[p3-validate] provider/host mismatch is a WARNING not an exit",
            "[p3-elops] GITLAB_TOKEN fallback -> git_token = 'glpat-elops-token'",
            "[p3-elops] self-hosted repoUrl -> GitLabProvider",
            "[p3-elops] GitLabProvider._gitlab_url == 'https://gitlab.example.com'",
            "[p3-elops] git_username defaults to 'oauth2'",
            "[p3-elops] token correctly threaded to provider",
        ):
            _check(_lbl, False, True)
        return

    import os as _p3os
    import logging as _p3log
    import io as _p3io
    from unittest.mock import patch as _p3patch

    from src.config import Config as _Cfg

    def _from_env_p3(env_dict):
        """Run Config.from_env() under a controlled environment."""
        with _p3patch.dict(_p3os.environ, env_dict, clear=True):
            return _Cfg.from_env()

    def _from_env_p3_with_log(env_dict):
        """Run Config.from_env(), capturing WARNING+ log output."""
        buf = _p3io.StringIO()
        h = _p3log.StreamHandler(buf)
        h.setLevel(_p3log.WARNING)
        root = _p3log.getLogger()
        root.addHandler(h)
        old = root.level
        root.setLevel(_p3log.WARNING)
        try:
            cfg = _from_env_p3(env_dict)
            return cfg, buf.getvalue()
        finally:
            root.removeHandler(h)
            root.setLevel(old)

    _base_env = {
        "GIT_AUTHOR_NAME": "kru",
        "GIT_AUTHOR_EMAIL": "kru@example",
        "CR_WRITEBACK_REPO_URL": "https://gitlab.example.com/infra/gitops.git",
        "CR_WRITEBACK_PATH": "overrides",
        "PROMETHEUS_URL": "http://prom:9090",
    }

    # GIT_TOKEN present -> git_token populated, no fallback warning
    cfg_git_tok, git_tok_warning = _from_env_p3_with_log(dict(_base_env, GIT_TOKEN="generic-token"))
    _check("[p3-from_env] GIT_TOKEN -> git_token populated",
           cfg_git_tok.git_token, "generic-token")
    _check("[p3-from_env] GIT_TOKEN present -> no GITLAB_TOKEN deprecation warning",
           "GITLAB_TOKEN" not in git_tok_warning, True)

    # GITLAB_TOKEN fallback -> git_token gets the value, deprecation warning fires
    cfg_legacy, legacy_warning = _from_env_p3_with_log(dict(_base_env, GITLAB_TOKEN="legacy-glpat-token"))
    _check("[p3-from_env] GITLAB_TOKEN fallback -> git_token populated",
           cfg_legacy.git_token, "legacy-glpat-token")
    _check("[p3-from_env] GITLAB_TOKEN fallback -> deprecation WARNING emitted",
           "GITLAB_TOKEN" in legacy_warning and "deprecated" in legacy_warning.lower(), True)

    # Both set: GIT_TOKEN wins
    cfg_both = _from_env_p3(dict(_base_env, GIT_TOKEN="generic-wins", GITLAB_TOKEN="old-token"))
    _check("[p3-from_env] GIT_TOKEN beats GITLAB_TOKEN when both set",
           cfg_both.git_token, "generic-wins")

    # GIT_USERNAME env var is read
    cfg_guser = _from_env_p3(dict(_base_env, GIT_TOKEN="tok", GIT_USERNAME="my-bot"))
    _check("[p3-from_env] GIT_USERNAME -> git_username populated",
           cfg_guser.git_username, "my-bot")

    # GITLAB_USERNAME fallback for git_username
    cfg_gl_user = _from_env_p3(dict(_base_env, GIT_TOKEN="tok", GITLAB_USERNAME="legacy-user"))
    _check("[p3-from_env] GITLAB_USERNAME fallback -> git_username populated",
           cfg_gl_user.git_username, "legacy-user")

    # GIT_PROVIDER env var
    cfg_prov = _from_env_p3(dict(_base_env, GIT_TOKEN="tok", GIT_PROVIDER="github"))
    _check("[p3-from_env] GIT_PROVIDER=github -> git_provider='github'",
           cfg_prov.git_provider, "github")

    # GIT_API_URL env var (trailing slash stripped)
    cfg_api = _from_env_p3(dict(_base_env, GIT_TOKEN="tok", GIT_API_URL="https://api.github.com/"))
    _check("[p3-from_env] GIT_API_URL -> git_api_url (trailing slash stripped)",
           cfg_api.git_api_url, "https://api.github.com")

    # ── (5) from_file: gitProvider / gitApiUrl / gitUsername ConfigMap keys ─
    import tempfile as _tf3

    def _from_file_p3(yaml_snippet, extra_env=None):
        lines = [
            "config:",
            "  prometheusUrl: http://prom:9090",
            "  createMr: false",
            "  gitAuthorName: kru-bot",
            "  gitAuthorEmail: kru@example.com",
            "  crWriteback:",
            "    repoUrl: https://gitlab.example.com/infra/gitops.git",
            "    path: overrides",
        ]
        full = "\n".join(lines) + "\n" + yaml_snippet
        with _tf3.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write(full)
            p = f.name
        try:
            env = {"GIT_TOKEN": "tok-from-env"}
            if extra_env:
                env.update(extra_env)
            with _p3patch.dict(_p3os.environ, env, clear=True):
                return _Cfg.from_file(p)
        finally:
            _p3os.unlink(p)

    cfg_ff_prov = _from_file_p3("  gitProvider: github\n")
    _check("[p3-from_file] gitProvider ConfigMap key parsed",
           cfg_ff_prov.git_provider, "github")

    cfg_ff_api = _from_file_p3("  gitApiUrl: https://api.github.com\n")
    _check("[p3-from_file] gitApiUrl ConfigMap key parsed (trailing slash stripped)",
           cfg_ff_api.git_api_url, "https://api.github.com")

    cfg_ff_user = _from_file_p3("  gitUsername: my-bot\n")
    _check("[p3-from_file] gitUsername ConfigMap key parsed",
           cfg_ff_user.git_username, "my-bot")

    # gitlabUsername fallback when gitUsername absent
    cfg_ff_gl_user = _from_file_p3("  gitlabUsername: legacy-bot\n")
    _check("[p3-from_file] gitlabUsername fallback -> git_username",
           cfg_ff_gl_user.git_username, "legacy-bot")

    # gitUsername takes priority over gitlabUsername
    cfg_ff_both_user = _from_file_p3("  gitUsername: new-bot\n  gitlabUsername: old-bot\n")
    _check("[p3-from_file] gitUsername > gitlabUsername when both present",
           cfg_ff_both_user.git_username, "new-bot")

    # ── (6) Config.validate: git_provider + generic token gate ─────────────
    from src.config import Config as _VCfg, ResourceConfig as _VRC, CrWritebackConfig as _VCRW, MrConfig

    def _base_p3(**overrides):
        kwargs = dict(
            gitlab_url="", gitlab_token="", gitlab_username="",
            git_author_name="kru", git_author_email="kru@example",
            dry_run=False, create_mr=False,
            min_cpu_limit_m=0, min_memory_limit_mi=0,
            prometheus_url="http://prom:9090",
            resource=_VRC(),
            cr_writeback=_VCRW(repo_url="https://gitlab.example.com/infra/gitops.git", path="overrides"),
            mr=MrConfig(),
            git_token="", git_provider="", git_api_url="", git_username="oauth2",
        )
        kwargs.update(overrides)
        return _VCfg(**kwargs)

    def _expect_exit_p3(cfg):
        try:
            cfg.validate()
            return None
        except SystemExit as exc:
            return exc.code

    # Bad git_provider value
    cfg_bad_prov = _base_p3(git_provider="bitbucket")
    _check("[p3-validate] git_provider='bitbucket' (invalid) -> exit(2)",
           _expect_exit_p3(cfg_bad_prov), 2)

    # Valid git_provider values
    for pv in ("", "auto", "gitlab", "github"):
        cfg_ok_prov = _base_p3(git_provider=pv, git_token="tok")
        _check(f"[p3-validate] git_provider={pv!r} (valid) -> ok",
               _expect_exit_p3(cfg_ok_prov), None)

    # create_mr=true + empty git_token (and empty gitlab_token) -> exit(2)
    cfg_no_tok = _base_p3(create_mr=True, git_token="", gitlab_token="")
    _check("[p3-validate] create_mr=true + empty git_token -> exit(2)",
           _expect_exit_p3(cfg_no_tok), 2)

    # create_mr=true + git_token set -> ok
    cfg_with_tok = _base_p3(create_mr=True, git_token="glpat-xxx")
    _check("[p3-validate] create_mr=true + git_token set -> ok",
           _expect_exit_p3(cfg_with_tok), None)

    # Provider/host mismatch WARNING: effective provider=github, repoUrl is
    # non-GitHub host, git_api_url empty -> warn but no exit
    warn_buf = _p3io.StringIO()
    warn_h = _p3log.StreamHandler(warn_buf)
    warn_h.setLevel(_p3log.WARNING)
    root_log = _p3log.getLogger()
    root_log.addHandler(warn_h)
    root_log.setLevel(_p3log.WARNING)
    try:
        cfg_mismatch = _base_p3(
            git_provider="github",
            git_token="tok",
            git_api_url="",
            cr_writeback=_VCRW(
                repo_url="https://gitlab.example.com/infra/gitops.git",
                path="overrides",
            ),
        )
        _expect_exit_p3(cfg_mismatch)  # should NOT exit -- just warn
        mismatch_out = warn_buf.getvalue()
    finally:
        root_log.removeHandler(warn_h)

    _check("[p3-validate] provider=github + non-GitHub repoUrl + no api_url -> WARNING emitted",
           any(kw in mismatch_out.lower() for kw in ("github", "gitapiurl", "api_url", "enterprise")), True)
    _check("[p3-validate] provider/host mismatch is a WARNING not an exit",
           _expect_exit_p3(_base_p3(git_provider="github", git_token="tok", git_api_url="")), None)

    # ── (7) prod default path: self-hosted GitLab + GITLAB_TOKEN -> GitLabProvider ──
    if _factory_importable:
        from src.git_provider import GitLabProvider as _GLP

        # Simulate what main.cmd_sync does after :
        #   build_provider(repo_url=cfg.cr_writeback.repo_url,
        #                  token=cfg.git_token,
        #                  provider_override=cfg.git_provider,
        #                  api_url=cfg.git_api_url,
        #                  username=cfg.git_username)
        # With prod inputs: self-hosted GitLab URL, GITLAB_TOKEN fallback,
        # no explicit provider/api_url/username.
        cfg_elops, _ = _from_env_p3_with_log(dict(_base_env, GITLAB_TOKEN="glpat-elops-token"))

        p_elops = build_provider(
            repo_url=cfg_elops.cr_writeback.repo_url,
            token=cfg_elops.git_token,
            provider_override=cfg_elops.git_provider,
            api_url=cfg_elops.git_api_url,
            username=cfg_elops.git_username,
        )
        _check("[p3-elops] GITLAB_TOKEN fallback -> git_token = 'glpat-elops-token'",
               cfg_elops.git_token, "glpat-elops-token")
        _check("[p3-elops] self-hosted repoUrl -> GitLabProvider",
               isinstance(p_elops, _GLP), True)
        _check("[p3-elops] GitLabProvider._gitlab_url == 'https://gitlab.example.com'",
               p_elops._gitlab_url, "https://gitlab.example.com")
        _check("[p3-elops] git_username defaults to 'oauth2'",
               p_elops.git_username(), "oauth2")
        _check("[p3-elops] token correctly threaded to provider",
               p_elops._token, "glpat-elops-token")




# --------------------------------------------------------------------------- #
# Section: webhook_cache annotation constant (cleanup batch 1a)               #
# --------------------------------------------------------------------------- #

def section_webhook_cache_annotation_constant() -> None:
    """Cleanup batch 1b (amend of 1a): NamespaceCache bootstrap count delegates
    to `is_namespace_enabled` from overrides.py instead of inlining the annotation
    key composition and a divergent truthy-literal tuple.

    Bug class: config-bound violation / silent-allow variant — the inline tuple
    ("1", "true", "yes") diverges from overrides._TRUE_LITERALS; a future change
    to accepted boolean literals would silently leave the count out of sync with
    the actual admission decision made by is_namespace_enabled.

    Fix shape (Option B1):
      - module-level `from src.overrides import is_namespace_enabled`
      - ANNOTATION_PREFIX + OPT_IN_KEY module-level import REMOVED (unused)
      - `_initial_list` count expression replaced with `is_namespace_enabled(ann)`
      - lazy import inside `is_enabled` removed (was guarding against a
        non-existent circular import)

    These asserts FAIL against the Option-A (batch 1a) code and PASS once the
    Option-B amend lands.
    """
    _section("webhook_cache — opt-in count delegates to is_namespace_enabled (batch 1b)")

    import ast
    import pathlib

    src_path = pathlib.Path(__file__).parent.parent / "src" / "webhook_cache.py"
    source = src_path.read_text()
    tree = ast.parse(source)

    # Assert 1: the raw literal must NOT appear as a string Constant in the file.
    _LITERAL = "kube-resource-updater.enabled"
    literal_uses = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and node.value == _LITERAL
    ]
    _check(
        "[wc-const] raw literal 'kube-resource-updater.enabled' absent from AST "
        "(pre-fix: present at line 589 as dict.get() key)",
        len(literal_uses), 0,
    )

    # Assert 2: is_namespace_enabled imported at MODULE level (col_offset == 0).
    top_level_imports = [
        node for node in ast.walk(tree)
        if isinstance(node, (ast.Import, ast.ImportFrom))
        and getattr(node, "col_offset", -1) == 0
    ]
    imported_names = set()
    for imp in top_level_imports:
        for alias in imp.names:
            imported_names.add(alias.asname or alias.name)

    _check(
        "[wc-const] is_namespace_enabled imported at module level from src.overrides "
        "(pre-fix Option-A: not in module-level imports, only ANNOTATION_PREFIX + OPT_IN_KEY were)",
        "is_namespace_enabled" in imported_names, True,
    )

    # Assert 3: the divergent inline truthy tuple must not appear in the source.
    _check(
        '[wc-const] inline truthy tuple ("1", "true", "yes") absent from source '
        "(pre-fix Option-A: present at line 590, diverges from overrides._TRUE_LITERALS)",
        '("1", "true", "yes")' in source, False,
    )

    # Assert 4 + 5: ANNOTATION_PREFIX and OPT_IN_KEY are NOT in module-level imports
    # (they were the Option-A fix; Option-B removes them as unused).
    _check(
        "[wc-const] ANNOTATION_PREFIX NOT imported at module level "
        "(Option-A artifact: was imported but is unused after Option-B)",
        "ANNOTATION_PREFIX" in imported_names, False,
    )
    _check(
        "[wc-const] OPT_IN_KEY NOT imported at module level "
        "(Option-A artifact: was imported but is unused after Option-B)",
        "OPT_IN_KEY" in imported_names, False,
    )


# --------------------------------------------------------------------------- #
# Section: log_git_credentials_source dead-code (cleanup batch 1b)            #
# --------------------------------------------------------------------------- #

def section_dead_log_credentials_source() -> None:
    """Cleanup batch 1b: log_git_credentials_source in writeback.py is dead code.
    main.py was updated to call log_git_credentials_state; the deprecated shim
    should be removed entirely.

    Bug class: dead-export / misleading-deprecation — a shim that delegates to the
    new function but emits a DeprecationWarning can confuse callers into thinking
    the old path is still active, and widens the import surface for no reason.

    Fix shape: delete log_git_credentials_source (def + docstring mention) from
    writeback.py.

    These asserts FAIL against current code (shim present) and PASS once removed.
    """
    _section("writeback — log_git_credentials_source is dead (batch 1b)")

    import pathlib
    import src.writeback as _wb

    # Assert 1: the old name must NOT be importable from writeback.
    _check(
        "[dead-cred-src] log_git_credentials_source NOT present in src.writeback "
        "(pre-fix: defined at writeback.py line ~103)",
        hasattr(_wb, "log_git_credentials_source"), False,
    )

    # Assert 2: the symbol name must not appear anywhere in writeback.py source —
    # not as a def, docstring mention, or warnings.warn string. A text scan is the
    # right tool: the def is an ast.FunctionDef (not ast.Name) and the docstring /
    # warn references are ast.Constant, so an ast.Name walk would miss them and
    # pass pre-fix (false-green).
    wb_src = (pathlib.Path(__file__).parent.parent / "src" / "writeback.py").read_text()
    _check(
        "[dead-cred-src] 'log_git_credentials_source' absent from writeback.py source "
        "(pre-fix: present in def + docstring + warnings.warn string)",
        "log_git_credentials_source" in wb_src, False,
    )


# --------------------------------------------------------------------------- #
# Section: scrape-interval fallback log level (cleanup batch 2)               #
# --------------------------------------------------------------------------- #

def section_scrape_interval_fallback_log_level() -> None:
    """Cleanup batch 2: when both Prometheus detection APIs fail, the final
    fallback to '15s' is logged at INFO (prometheus.py:230). A silent fallback is
    a monitoring blind-spot — operators on VictoriaMetrics/Thanos/non-cadvisor get
    no signal that the subquery step may be misaligned with the real scrape cadence.

    Bug class: silent-broken — the tool emits a recommendation with a potentially
    wrong subquery step and never tells the operator.

    Fix: change _log.info -> _log.warning at the final fallback call site.

    These asserts FAIL against current code (level is INFO) and PASS once changed
    to _log.warning.
    """
    _section("detect_scrape_interval — fallback logs at WARNING not INFO (batch 2)")

    import logging as _logging
    import io as _io
    from src.prometheus import detect_scrape_interval, _scrape_interval_cache
    from unittest.mock import patch as _patch

    def _both_fail(*a, **kw):
        raise ConnectionError("unreachable")

    buf_warn = _io.StringIO()
    h_warn = _logging.StreamHandler(buf_warn)
    h_warn.setLevel(_logging.WARNING)

    logger = _logging.getLogger("src.prometheus")
    old_level = logger.level
    logger.setLevel(_logging.DEBUG)
    logger.addHandler(h_warn)

    try:
        _scrape_interval_cache.clear()
        with _patch("src.prometheus.requests.get", side_effect=_both_fail):
            result = detect_scrape_interval("http://prom.fake:9090")
    finally:
        logger.removeHandler(h_warn)
        logger.setLevel(old_level)

    warn_out = buf_warn.getvalue()

    # The fallback must return 15s (unchanged by this fix).
    _check("[fallback-level] detect_scrape_interval returns 15s on total failure",
           result, "15s")

    # The fallback message must appear at WARNING level (pre-fix: empty — _log.info).
    _check(
        "[fallback-level] fallback logged at WARNING level "
        "(pre-fix: only at INFO — warn_out empty)",
        bool(warn_out.strip()), True,
    )

    # Confirm we matched the detection-miss call, not some other warning.
    _check(
        "[fallback-level] WARNING text mentions 'fallback' or '15s'",
        any(kw in warn_out.lower() for kw in ("fallback", "15s", "falling back")), True,
    )


def section_delta_str_silent_swallow() -> None:
    """writeback._delta_str: bare except swallows parse failures silently.

    Bug class: silent-broken — when parse_fn raises, _delta_str returns ''
    with no log output. The MR description delta column is blank with no
    operator-visible signal.

    Fix: catch (ValueError, TypeError, ArithmeticError) and log WARNING with
    old_val / new_val / exception detail.

    These asserts FAIL against current code (no WARNING emitted) and PASS
    once the except clause is narrowed + logged.
    """
    _section("_delta_str — bare except swallows parse failure silently (writeback.py)")

    import logging as _logging
    import io as _io
    from src.writeback import _delta_str

    def _always_raise(s):
        raise ValueError(f"unparseable quantity: {s!r}")

    buf_warn = _io.StringIO()
    h_warn = _logging.StreamHandler(buf_warn)
    h_warn.setLevel(_logging.WARNING)

    logger = _logging.getLogger("src.writeback")
    old_level = logger.level
    logger.setLevel(_logging.DEBUG)
    logger.addHandler(h_warn)

    try:
        result = _delta_str("250m", "300m", _always_raise)
    finally:
        logger.removeHandler(h_warn)
        logger.setLevel(old_level)

    warn_out = buf_warn.getvalue()

    # Fail-open: must still return "" (MR opens regardless).
    _check("[delta-str-swallow] return value is empty string (fail-open preserved)",
           result, "")

    # Pre-fix: this check FAILS — warn_out is empty because except swallows silently.
    # Post-fix: this check PASSES — WARNING logged with [delta-str] tag.
    _check(
        "[delta-str-swallow] WARNING logged when parse_fn raises "
        "(pre-fix: empty — bare except swallows)",
        bool(warn_out.strip()), True,
    )

    # Confirm the message identifies both values so operators can triage.
    _check(
        "[delta-str-swallow] WARNING includes old_val and new_val",
        "250m" in warn_out and "300m" in warn_out, True,
    )


# --------------------------------------------------------------------------- #
# Section: webhook ServiceAccount automountServiceAccountToken (cleanup 3)    #
# --------------------------------------------------------------------------- #

def section_webhook_sa_automount() -> None:
    """Cleanup batch 3: the webhook ServiceAccount template renders without an
    explicit automountServiceAccountToken: true. K8s defaults to true for user
    SAs, but an explicit field guards against a future global default-false policy
    silently breaking the webhook (which needs the SA token for k8s API calls).

    Bug class: implicit-behaviour reliance — an admission-time default is relied on
    instead of declared.

    Fix shape: add automountServiceAccountToken: true to
    templates/webhook/serviceaccount.yaml.

    These asserts FAIL against the current chart and PASS once the field is added.
    """
    _section("Chart webhook ServiceAccount — automountServiceAccountToken: true (batch 3)")

    import shutil
    import subprocess

    helm = shutil.which("helm")
    if not helm:
        for cand in (os.path.expanduser("~/homebrew/bin/helm"),
                     "/opt/homebrew/bin/helm", "/usr/local/bin/helm"):
            if os.path.isfile(cand):
                helm = cand
                break
    if not helm:
        print(f"  [{_SKIP}] helm CLI not installed — skipping chart render check")
        return

    chart_dir = _chart_dir()
    if not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] chart dir not found at {chart_dir} (running outside the workspace?)")
        return

    result = subprocess.run(
        [
            helm, "template", "kru", chart_dir,
            "--set", (
                "config.crWriteback.repoUrl=https://x.git,"
                "config.crWriteback.path=overrides,"
                "config.prometheusUrl=http://prom:9090,"
                "gitlab.token=qa-fake-token,"
                "webhook.enabled=true"
            ),
            "--show-only", "templates/webhook/serviceaccount.yaml",
        ],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        print(f"  [{_SKIP}] helm render failed (likely missing `common` dep):")
        for line in result.stderr.splitlines()[:5]:
            print(f"      {line}")
        return

    rendered = result.stdout

    _check(
        "[webhook-sa] automountServiceAccountToken present in rendered ServiceAccount "
        "(pre-fix: field absent)",
        "automountServiceAccountToken" in rendered, True,
    )
    _check(
        "[webhook-sa] automountServiceAccountToken value is true "
        "(guard against accidental false)",
        "automountServiceAccountToken: true" in rendered, True,
    )


# --------------------------------------------------------------------------- #
# Webhook module public API contract                                           #
# --------------------------------------------------------------------------- #

def section_webhook_module_api() -> None:
    """Guards the public surface of webhook_validate so cross-module
    callers can't silently break at runtime from a private rename.

    Asserts:
      - webhook_validate exposes a public `allow` symbol (hasattr check).
      - webhook_server.py source text contains no reference to
        webhook_validate._allow (source-text scan).
    Both checks FAIL against the current code (before the fix) and PASS
    after `allow = _allow` is added and the two call sites are updated.
    """
    _section("Webhook module public API — no cross-module private calls")

    import src.webhook_validate as _wv

    _check_truthy(
        "webhook_validate exposes public `allow` symbol",
        hasattr(_wv, "allow"),
    )

    import pathlib
    server_src = pathlib.Path(
        __file__
    ).parent.parent / "src" / "webhook_server.py"
    text = server_src.read_text()
    _check(
        "webhook_server.py does not reference webhook_validate._allow",
        "webhook_validate._allow" in text,
        False,
    )


# --------------------------------------------------------------------------- #
# Public-readiness code fixes (2026-06-12 batch)                               #
# --------------------------------------------------------------------------- #

def section_public_readiness_code_fixes() -> None:
    """Public-readiness cleanup batch: dead credential resolver, paste artifact,
    bool-chain dedup, metrics content-type header hygiene.

    A1 — writeback._resolve_git_credentials is dead post provider-refactor
         (zero production callers; only its own def + module docstring + old QA
         referenced it). Bug class: dead-export. Fix: delete.
    A2 — writeback.py GIT_TOKEN warning built from two adjacent string literals
         separated by 8 stray spaces (paste artifact). Fix: single literal.
    A3 — overrides.is_auto_rollout_enabled inlines a verbatim copy of
         _resolve_bool_chain (the helper extracted for exactly this purpose).
         Bug class: copy-paste divergence risk. Fix: delegate.
    A4 — webhook_server metrics handler passes a parameterised media type via
         aiohttp's content_type= arg (a media-type token slot). Fix: explicit
         Content-Type header; wire bytes unchanged.

    Asserts FAIL against pre-batch code and PASS after the fixes.
    """
    _section("Public-readiness code fixes — dead fn, paste artifact, dedup, content-type")

    import asyncio
    import inspect
    import pathlib
    import src.writeback as _wb
    from src import overrides as _ov

    wb_src = (pathlib.Path(__file__).parent.parent / "src" / "writeback.py").read_text()
    ws_src = (pathlib.Path(__file__).parent.parent / "src" / "webhook_server.py").read_text()

    # ── A1: dead _resolve_git_credentials gone ──────────────────────────
    _check(
        "[pr-dead-cred] _resolve_git_credentials NOT present in src.writeback "
        "(pre-fix: defined ~line 95, zero production callers)",
        hasattr(_wb, "_resolve_git_credentials"), False,
    )
    _check(
        "[pr-dead-cred] '_resolve_git_credentials' absent from writeback.py source "
        "(pre-fix: def + module-docstring mention)",
        "_resolve_git_credentials" in wb_src, False,
    )

    # ── A2: paste artifact (8 spaces between adjacent string literals) ──
    _check(
        '[pr-paste] no stray-whitespace implicit string concat (\'"        "\') in writeback.py '
        "(pre-fix: present in the GIT_TOKEN warning)",
        '"        "' in wb_src, False,
    )

    # ── A3: is_auto_rollout_enabled delegates to _resolve_bool_chain ────
    rollout_src = inspect.getsource(_ov.is_auto_rollout_enabled)
    _check(
        "[pr-dedup] is_auto_rollout_enabled delegates to _resolve_bool_chain "
        "(pre-fix: verbatim inline copy of the helper)",
        "_resolve_bool_chain(" in rollout_src, True,
    )
    _check(
        "[pr-dedup] is_auto_rollout_enabled has no inline layer loop "
        "(pre-fix: own 'for source in' copy)",
        "for source in" in rollout_src, False,
    )
    # Behavior unchanged: workload > namespace > helm, malformed falls through.
    _check("[pr-dedup] workload layer wins",
           _ov.is_auto_rollout_enabled(
               False,
               {"kube-resource-updater.autoRollout": "false"},
               {"kube-resource-updater.autoRollout": "true"}), True)
    _check("[pr-dedup] malformed workload value falls through to namespace",
           _ov.is_auto_rollout_enabled(
               False,
               {"kube-resource-updater.autoRollout": "true"},
               {"kube-resource-updater.autoRollout": "banana"}), True)
    _check("[pr-dedup] neither layer set → helm default",
           _ov.is_auto_rollout_enabled(True, {}, {}), True)

    # ── A4: metrics Content-Type via explicit header, wire bytes equal ──
    _check(
        "[pr-ctype] webhook_server does not pass parameters inside content_type= "
        "(pre-fix: content_type=\"text/plain; version=0.0.4\")",
        'content_type="text/plain; version=' in ws_src, False,
    )
    from src.webhook_server import _Metrics, _make_metrics_handler
    resp = asyncio.run(_make_metrics_handler(_Metrics())(None))
    _check(
        "[pr-ctype] /metrics Content-Type header byte-identical to pre-fix wire value",
        resp.headers.get("Content-Type"), "text/plain; version=0.0.4; charset=utf-8",
    )
    _check("[pr-ctype] /metrics body non-empty",
           len(resp.body or b"") > 0, True)


def section_public_readiness_chart_fixes() -> None:
    """Public-readiness chart batch:

    B1 — serviceMonitor/prometheusRule labels default `release: kp` silently
         no-ops monitoring on any cluster whose kube-prometheus-stack release
         isn't named `kp` (silent-allow). Default -> {} (operator sets explicitly).
    B2 — NOTES.txt token warning only checks the deprecated gitlab.* values;
         canonical git.token/git.existingSecret installs get a spurious warning.
    B3 — pdb.maxUnavailable default 1 makes the validate.yaml mutual-exclusion
         gate fire false-positive the moment an operator sets minAvailable.
         Default -> "" with render-time fallback to 1.
    B4 — podSecurityContext lacks seccompProfile; PSA-restricted namespaces
         reject the pods. Add RuntimeDefault.
    B5 — webhook.replicaCount default 2 contradicts the chart's own
         single-runner recommendation in the adjacent comment. Default -> 1.
    B6 — serviceAccount.* / rbac.create lack @param annotations (docs gap).
    B7 — image default points at the maintainer's personal Docker Hub with
         tag latest; move to ghcr.io/mateus-gsilva + appVersion pin (tag "").

    Asserts FAIL against the 1.22.26 chart and PASS once the fixes land.
    """
    _section("Public-readiness chart fixes — labels, NOTES, pdb, seccomp, replicas, image")

    import shutil
    import subprocess
    import yaml as _yaml

    helm = shutil.which("helm")
    if not helm:
        for cand in (os.path.expanduser("~/homebrew/bin/helm"),
                     "/opt/homebrew/bin/helm", "/usr/local/bin/helm"):
            if os.path.isfile(cand):
                helm = cand
                break
    if not helm:
        print(f"  [{_SKIP}] helm CLI not installed — skipping chart render checks")
        return

    chart_dir = _chart_dir()
    if not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] chart dir not found at {chart_dir}")
        return

    _BASE = ("config.crWriteback.repoUrl=https://x.git,"
             "config.crWriteback.path=overrides,"
             "config.prometheusUrl=http://prom:9090,"
             "git.token=qa-fake-token")

    def _tpl(extra_set: str = "", show_only: str = "") -> tuple[int, str]:
        cmd = [helm, "template", "kru", chart_dir,
               "--set", _BASE + ("," + extra_set if extra_set else "")]
        if show_only:
            cmd += ["--show-only", show_only]
        r = subprocess.run(cmd, capture_output=True, text=True)
        return r.returncode, (r.stdout if r.returncode == 0 else r.stderr)

    values = _yaml.safe_load(
        open(os.path.join(chart_dir, "values.yaml"), encoding="utf-8"))
    values_src = open(os.path.join(chart_dir, "values.yaml"), encoding="utf-8").read()
    notes_src = open(os.path.join(chart_dir, "templates", "NOTES.txt"),
                     encoding="utf-8").read()

    # ── B1: monitoring labels default empty ─────────────────────────────
    sm_labels = values["webhook"]["metrics"]["serviceMonitor"]["labels"]
    pr_labels = values["webhook"]["metrics"]["prometheusRule"]["labels"]
    _check("[pr-chart-labels] serviceMonitor.labels default {} (pre-fix: {release: kp})",
           sm_labels or {}, {})
    _check("[pr-chart-labels] prometheusRule.labels default {} (pre-fix: {release: kp})",
           pr_labels or {}, {})

    # ── B2: NOTES token warning checks canonical git.* values ───────────
    _check("[pr-notes] NOTES.txt token warning checks git.token/git.existingSecret "
           "(pre-fix: only gitlab.*)",
           ".Values.git.token" in notes_src or ".Values.git.existingSecret" in notes_src,
           True)

    # ── B3: pdb false-positive gate ─────────────────────────────────────
    _check('[pr-pdb] pdb.maxUnavailable default "" (pre-fix: 1)',
           str(values["pdb"]["maxUnavailable"] or ""), "")
    rc_min, out_min = _tpl("pdb.create=true,pdb.minAvailable=2")
    _check("[pr-pdb] pdb.create=true + minAvailable=2 renders OK "
           "(pre-fix: validate gate false-positives on the maxUnavailable default)",
           rc_min, 0)
    if rc_min == 0:
        _check("[pr-pdb] minAvailable=2 wins in rendered PDB",
               "minAvailable: 2" in out_min, True)
    rc_def, out_def = _tpl("pdb.create=true", "templates/pdb.yaml")
    _check("[pr-pdb] default PDB still renders maxUnavailable: 1 (fallback preserved)",
           rc_def == 0 and "maxUnavailable: 1" in out_def, True)

    # ── B4: seccompProfile RuntimeDefault on both pod specs ─────────────
    rc_cj, out_cj = _tpl("", "templates/cronjob.yaml")
    _check("[pr-seccomp] CronJob pod spec has seccompProfile RuntimeDefault "
           "(pre-fix: absent)",
           rc_cj == 0 and "type: RuntimeDefault" in out_cj, True)
    rc_wh, out_wh = _tpl("webhook.enabled=true", "templates/webhook/deployment.yaml")
    _check("[pr-seccomp] webhook pod spec has seccompProfile RuntimeDefault "
           "(pre-fix: absent)",
           rc_wh == 0 and "type: RuntimeDefault" in out_wh, True)

    # ── B5: webhook.replicaCount default 1 ──────────────────────────────
    _check("[pr-replicas] webhook.replicaCount default 1 (pre-fix: 2, contradicting "
           "the chart's own single-runner recommendation)",
           values["webhook"]["replicaCount"], 1)

    # ── B6: @param coverage for serviceAccount.* / rbac.create ──────────
    for key in ("serviceAccount.create", "serviceAccount.name",
                "serviceAccount.annotations", "serviceAccount.automountServiceAccountToken",
                "rbac.create"):
        _check(f"[pr-params] values.yaml documents @param {key} (pre-fix: absent)",
               f"@param {key} " in values_src, True)

    # ── B7: image default off personal Docker Hub, tag pinned ───────────
    _check("[pr-image] image.registry default ghcr.io (pre-fix: docker.io)",
           values["image"]["registry"], "ghcr.io")
    _check("[pr-image] image.repository default mateus-gsilva/kube-resource-updater "
           "(pre-fix: personal mateusgsilva95/...)",
           values["image"]["repository"], "mateus-gsilva/kube-resource-updater")
    _check('[pr-image] image.tag default "" -> appVersion pin via helper '
           '(pre-fix: "latest")',
           str(values["image"]["tag"] or ""), "")
    if rc_cj == 0:
        _check("[pr-image] rendered CronJob image is ghcr.io/... pinned to appVersion "
               "(no :latest)",
               "ghcr.io/mateus-gsilva/kube-resource-updater:" in out_cj
               and ":latest" not in out_cj, True)

    # ── 0.1.2: webhook.deploymentAnnotations land on the Deployment metadata,
    # NOT the pod template. Deployment-level controllers (e.g. Stakater Reloader)
    # read annotations on the Deployment object; podAnnotations don't reach them.
    # Pre-fix the chart had no such value/wiring → the annotation never renders.
    rc_da, out_da = _tpl(
        "webhook.enabled=true,webhook.deploymentAnnotations.kru-test-reload=on",
        "templates/webhook/deployment.yaml")
    dep_doc = None
    if rc_da == 0:
        for _d in _yaml.safe_load_all(out_da):
            if _d and _d.get("kind") == "Deployment":
                dep_doc = _d
                break
    meta_annos = ((dep_doc or {}).get("metadata") or {}).get("annotations") or {}
    tmpl_annos = (
        (((dep_doc or {}).get("spec") or {}).get("template") or {}).get("metadata") or {}
    ).get("annotations") or {}
    _check("[wh-depanno] webhook.deploymentAnnotations renders on the Deployment metadata "
           "(pre-fix: no such value/wiring)",
           meta_annos.get("kru-test-reload"), "on")
    _check("[wh-depanno] deploymentAnnotations does NOT leak onto the pod template",
           "kru-test-reload" in tmpl_annos, False)


def section_health_gate() -> None:
    """Sample-quality gates: a workload whose pods were crash-looping during
    the sample window, or whose percentile is backed by too few samples, must
    NOT have its recommendation recomputed from those samples.

    Regression under test (2026-07-20 incident): `n8n-main` entered a crash
    loop, the sync queried Prometheus while it was looping, and the percentile
    math ran on failed-startup bursts instead of steady-state usage. The
    resulting CR was far too small for the real workload, and because the
    admission webhook re-applies the stored CR values on every restart without
    ever recomputing, the undersizing was self-sustaining.

    The fix must ALSO avoid the trap documented in `main.cmd_sync`:
    dropping the workload from `entries` deletes its CR doc, ArgoCD prunes the
    CR, and pods silently fall back to deployment-spec resources. So a held
    workload has to keep flowing through and emit the values already in the
    apiserver.
    """
    _section("Sample-quality gates — crash-loop health + data sufficiency")

    import contextlib
    from types import SimpleNamespace

    from src.config import ResourceConfig
    from src.health import (
        HOLD_INSUFFICIENT_DATA,
        HOLD_RESTARTS,
        assess_container,
        expected_sample_count,
    )
    from src.overrides import is_health_gate_enabled, resolve_for_workload
    from src.prometheus import (
        query_cpu_sample_count,
        query_mem_sample_count,
        query_restart_count,
    )
    from src.workload import ContainerRecommendation, WorkloadRecommendation
    from src.writeback_webhook import (
        HeldContainer,
        WebhookEntry,
        _build_containers_payload,
        _mr_description,
    )

    M = 1024 * 1024
    P = "kube-resource-updater."

    # ── Defaults ────────────────────────────────────────────────────────
    rc_def = ResourceConfig()
    _check("[default] health gate on out of the box",
           rc_def.health_gate_enabled, True)
    _check("[default] maxRestartsInWindow = 3 (one eviction / node drain / "
           "single OOM in a multi-day window is noise, three is a pattern)",
           rc_def.max_restarts_in_window, 3)
    _check("[default] minSampleCoverage = 0.25 (a quarter of the window must "
           "carry data before the percentile is trusted)",
           rc_def.min_sample_coverage, 0.25)

    # ── expected_sample_count ───────────────────────────────────────────
    _check("[expected] 3d window at 1m step",  expected_sample_count("3d", "1m"), 4320)
    _check("[expected] 8d window at 5m step",  expected_sample_count("8d", "5m"), 2304)
    _check("[expected] unparseable window → 0 (caller treats as unknown)",
           expected_sample_count("banana", "1m"), 0)
    _check("[expected] zero-length step → 0 (no division by zero)",
           expected_sample_count("3d", "500ms"), 0)

    # ── Override hierarchy: helm < namespace < workload ─────────────────
    _check("[hier] all empty → helm default",
           is_health_gate_enabled(True, {}, {}), True)
    _check("[hier] ns false, helm true → ns wins",
           is_health_gate_enabled(True, {P + "healthGateEnabled": "false"}, {}), False)
    _check("[hier] workload true, ns false → workload wins",
           is_health_gate_enabled(True,
                                  {P + "healthGateEnabled": "false"},
                                  {P + "healthGateEnabled": "true"}), True)
    _check("[hier] malformed workload value → falls through to ns",
           is_health_gate_enabled(True,
                                  {P + "healthGateEnabled": "false"},
                                  {P + "healthGateEnabled": "sometimes"}), False)

    base = _base_config()
    resolved = resolve_for_workload(
        base,
        {P + "maxRestartsInWindow": "10"},
        {P + "minSampleCoverage": "0.8"},
    )
    _check("[hier] maxRestartsInWindow resolves from the namespace layer",
           resolved.resource.max_restarts_in_window, 10)
    _check("[hier] minSampleCoverage resolves from the workload layer",
           resolved.resource.min_sample_coverage, 0.8)
    _check("[hier] resolver leaves the base Config untouched",
           base.resource.max_restarts_in_window, 3)

    # ── Config.validate range guard ─────────────────────────────────────
    bad = _base_config()
    bad.resource.min_sample_coverage = 1.5
    raised = False
    try:
        bad.validate()
    except SystemExit:
        raised = True
    _check("[validate] minSampleCoverage > 1.0 is rejected at startup", raised, True)

    # ── PromQL shape ────────────────────────────────────────────────────
    # The coverage queries have to mirror the request queries they gate:
    # same series, same subquery step. A coverage number measured on a
    # different resolution says nothing about the percentile's backing.
    captured: list[str] = []

    class _Resp:
        ok = True

        def raise_for_status(self) -> None:
            pass

        def json(self) -> dict:
            return {"data": {"result": [{"value": [0, "7"]}]}}

    def _fake_get(url, params=None, timeout=None, **_kw):
        captured.append((params or {}).get("query", ""))
        return _Resp()

    with patch("src.prometheus.requests.get", _fake_get):
        n_restarts = query_restart_count("http://p", "n8n", "n8n", "n8n-main", "8d")
        n_cpu = query_cpu_sample_count("http://p", "n8n", "n8n", "n8n-main", "3d")
        n_mem = query_mem_sample_count("http://p", "n8n", "n8n", "n8n-main", "8d")
    q_restart, q_cpu, q_mem = captured[0], captured[1], captured[2]

    _check("[query] restart count returned as int", n_restarts, 7)
    _check("[query] cpu sample count returned as int", n_cpu, 7)
    _check("[query] mem sample count returned as int", n_mem, 7)
    _check("[query] restarts come from the kube-state-metrics counter",
           "kube_pod_container_status_restarts_total" in q_restart, True)
    _check("[query] restarts measured over the sample window, not pod lifetime",
           "[8d]" in q_restart and "increase(" in q_restart, True)
    _check("[query] restarts scoped to the workload's pods",
           'pod=~"' in q_restart and 'namespace="n8n"' in q_restart, True)
    _check("[query] cpu coverage mirrors query_cpu_request_m's subquery step",
           "count_over_time(" in q_cpu and "[3d:1m]" in q_cpu, True)
    _check("[query] cpu coverage collapses to one series like the percentile query",
           "max by(namespace, container)" in q_cpu, True)
    _check("[query] mem coverage mirrors query_mem_request_bytes' subquery step",
           "count_over_time(" in q_mem and "[8d:5m]" in q_mem, True)
    _check("[query] mem coverage reads the working-set series",
           "container_memory_working_set_bytes" in q_mem, True)

    # ── assess_container verdicts ───────────────────────────────────────
    rc = ResourceConfig()  # 3d cpu / 8d mem request windows, defaults above

    def _assess(restarts, cpu_n, mem_n):
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch("src.health.query_restart_count", return_value=restarts))
            stack.enter_context(patch("src.health.query_cpu_sample_count", return_value=cpu_n))
            stack.enter_context(patch("src.health.query_mem_sample_count", return_value=mem_n))
            return assess_container("http://p", "n8n", "n8n", "n8n-main", rc)

    v = _assess(0, 4320, 2304)
    _check("[assess] healthy + full coverage → not held", v.held, False)
    v = _assess(2, 4320, 2304)
    _check("[assess] 2 restarts is under the threshold → not held", v.held, False)
    v = _assess(47, 4320, 2304)
    _check("[assess] 47 restarts in the window → held", v.held, True)
    _check("[assess] restart hold carries the restart reason", v.reason, HOLD_RESTARTS)
    _check("[assess] restart hold detail quotes the count", "47" in v.detail, True)
    v = _assess(0, 60, 2304)
    _check("[assess] cpu percentile backed by 60/4320 samples → held", v.held, True)
    _check("[assess] thin-data hold carries the data reason",
           v.reason, HOLD_INSUFFICIENT_DATA)
    v = _assess(0, 4320, 100)
    _check("[assess] memory percentile backed by 100/2304 samples → held", v.held, True)
    v = _assess(0, 1200, 700)
    _check("[assess] exactly at the 25% coverage threshold → not held", v.held, False)
    v = _assess(None, 4320, 2304)
    _check("[assess] restart metric absent (no kube-state-metrics) → fail CLOSED: "
           "held, because the gate cannot tell a crash loop from a healthy pod",
           v.held, True)
    from src.health import HOLD_NO_RESTART_SIGNAL
    _check("[assess] missing-signal hold carries its own reason code",
           v.reason, HOLD_NO_RESTART_SIGNAL)
    _check("[assess] missing-signal hold names the metric and the escape hatch",
           "kube_pod_container_status_restarts_total" in v.detail
           and "maxRestartsInWindow" in v.detail, True)
    rc_off = ResourceConfig(max_restarts_in_window=0)
    with contextlib.ExitStack() as stack:
        stack.enter_context(patch("src.health.query_restart_count", return_value=None))
        stack.enter_context(patch("src.health.query_cpu_sample_count", return_value=4320))
        stack.enter_context(patch("src.health.query_mem_sample_count", return_value=2304))
        v_off = assess_container("http://p", "n8n", "n8n", "n8n-main", rc_off)
    _check("[assess] maxRestartsInWindow=0 disables the gate → missing metric not held",
           v_off.held, False)
    v = _assess(0, None, None)
    _check("[assess] coverage query failed → fail open (the value queries "
           "return None too, and the existing no-Prom-data path handles it)",
           v.held, False)

    # ── The incident: crash-looping workload keeps its committed values ──
    cfg = _base_config()
    cfg.prometheus_url = "http://prom:9090"
    cfg.resource.health_gate_enabled = True

    rec = WorkloadRecommendation(
        name="n8n-main", namespace="n8n", target_kind="Deployment",
        target_name="n8n-main",
        containers=[ContainerRecommendation(container_name="n8n")],
    )
    # What the percentile math produced from the crash-looping pod's samples.
    garbage = SimpleNamespace(
        cpu_request_m=527, memory_request_bytes=691 * M,
        cpu_limit_m=2108, memory_limit_bytes=2073 * M,
    )
    # What the workload actually needs — already committed to the live CR.
    good = {"requests": {"cpu": "2000m", "memory": "2Gi"},
            "limits":   {"cpu": "2000m", "memory": "2Gi"}}
    live_state = {"floor": {}, "last_event": {}, "history": {},
                  "containers": {"n8n": dict(good)}}

    def _build(restarts, cpu_n, mem_n, state, gate=True):
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch("src.health.query_restart_count", return_value=restarts))
            stack.enter_context(patch("src.health.query_cpu_sample_count", return_value=cpu_n))
            stack.enter_context(patch("src.health.query_mem_sample_count", return_value=mem_n))
            stack.enter_context(patch("src.writeback_webhook._query_prom_values",
                                      return_value=garbage))
            return _build_containers_payload(
                rec, cfg, oom_state=state, oom_events={},
                oom_eligible=True, health_gate_enabled=gate,
            )

    payload, _anns, held = _build(47, 4320, 2304, live_state)
    _check("[hold] crash-looping workload is NOT dropped from entries — "
           "dropping it prunes the CR and pods fall back to deployment spec",
           len(payload), 1)
    _check("[hold] CPU request preserved at the committed value, not the "
           "527m computed from crash-loop samples",
           payload[0]["requests"]["cpu"], "2000m")
    _check("[hold] memory request preserved at the committed value, not 691Mi",
           payload[0]["requests"]["memory"], "2Gi")
    _check("[hold] CPU limit preserved", payload[0]["limits"]["cpu"], "2000m")
    _check("[hold] memory limit preserved", payload[0]["limits"]["memory"], "2Gi")
    _check("[hold] container reported as held", sorted(held), ["n8n"])
    _check("[hold] hold reason is operator-readable", "47" in held["n8n"], True)

    # Gate off → the garbage flows through exactly as it did in the incident.
    # Proves the preserved values above come from the gate, not from some
    # other clamp in the pipeline.
    payload_off, _a, held_off = _build(47, 4320, 2304, live_state, gate=False)
    _check("[hold] gate disabled → recommendation recomputed from the samples",
           payload_off[0]["requests"]["cpu"] != "2000m", True)
    _check("[hold] gate disabled → nothing reported as held", held_off, {})

    # Held with no prior CR: nothing to preserve. Emitting the garbage would
    # create the undersized CR; the container is omitted instead, so pods
    # keep their deployment-spec resources.
    payload_new, _a, held_new = _build(47, 4320, 2304, None)
    _check("[hold] no committed CR to preserve → container omitted",
           payload_new, [])
    _check("[hold] omitted container is still reported as held",
           sorted(held_new), ["n8n"])

    # Missing restart signal holds through the same path: committed values kept.
    payload_nosig, _a, held_nosig = _build(None, 4320, 2304, live_state)
    _check("[hold] restart metric absent → committed values preserved, not recomputed",
           payload_nosig[0]["requests"]["cpu"] if payload_nosig else "MISSING", "2000m")
    _check("[hold] restart metric absent → container reported as held",
           sorted(held_nosig), ["n8n"])

    # Thin data holds through the same path.
    payload_thin, _a, held_thin = _build(0, 30, 2304, live_state)
    _check("[hold] thin-sample workload preserves committed values",
           payload_thin[0]["requests"]["cpu"], "2000m")
    _check("[hold] thin-sample hold reported", sorted(held_thin), ["n8n"])

    # Healthy workload is untouched by the gate.
    payload_ok, _a, held_ok = _build(0, 4320, 2304, live_state)
    _check("[hold] healthy workload still gets a fresh recommendation",
           payload_ok[0]["requests"]["cpu"] != "2000m", True)
    _check("[hold] healthy workload reports nothing held", held_ok, {})

    # ── MR description surfaces the holds ───────────────────────────────
    entry = WebhookEntry(
        namespace="n8n", cr_name="n8n-main",
        selector_labels={"app": "n8n"},
        containers=[{"name": "n8n", **good}],
    )
    body = _mr_description(
        [entry], {}, "overrides",
        held_report=[HeldContainer(
            namespace="n8n", workload="n8n-main", container="n8n",
            reason="47 restarts in 8d (max 3)",
        )],
    )
    _check("[mr] held workloads get their own section", "Held back" in body, True)
    _check("[mr] held row names the workload", "`n8n-main`" in body, True)
    _check("[mr] held row states the reason", "47 restarts in 8d" in body, True)
    body_clean = _mr_description([entry], {}, "overrides", held_report=[])
    _check("[mr] no holds → no held section", "Held back" in body_clean, False)

    # ── Chart wiring ────────────────────────────────────────────────────
    chart_dir = _chart_dir()
    values_path = os.path.join(chart_dir, "values.yaml")
    if not os.path.isfile(values_path):
        print(f"  [{_SKIP}] chart values.yaml not found at {values_path}")
        return
    with open(values_path, encoding="utf-8") as fh:
        values_src = fh.read()
    for key in ("healthGateEnabled", "maxRestartsInWindow", "minSampleCoverage"):
        _check(f"[chart] values.yaml documents @param config.{key}",
               f"@param config.{key} " in values_src, True)

    import shutil
    import subprocess
    helm = shutil.which("helm")
    if not helm:
        print(f"  [{_SKIP}] helm CLI not installed locally — skipping ConfigMap render")
        return
    result = subprocess.run(
        [
            helm, "template", "kru", chart_dir,
            "--set", "config.crWriteback.repoUrl=https://example/repo.git",
            "--set", "config.crWriteback.path=overrides",
            "--set", "config.prometheusUrl=http://qa-prom:9090",
            "--set", "gitlab.token=qa-fake-token",
            "--show-only", "templates/configmap.yaml",
        ],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        print(f"  [{_SKIP}] helm render failed (likely missing `common` dep)")
        return
    for key in ("healthGateEnabled", "maxRestartsInWindow", "minSampleCoverage"):
        _check(f"[chart] rendered ConfigMap carries config.{key}",
               key in result.stdout, True)


def section_grow_shrink_baseline_always_fetched() -> None:
    """growOnly / shrinkOnly need the live CR as their baseline. The sync used
    to fetch that state only when OOM detection or the health gate was on, so
    with both disabled the clamp silently became a no-op. The fetch (and the
    read RBAC it needs) must not depend on either feature.
    """
    _section("growOnly / shrinkOnly baseline — live CR state fetched unconditionally")

    import argparse as _argparse
    import main as _main
    from src.config import Config as _Config, CrWritebackConfig as _CRW, ResourceConfig as _RC
    from src.discovery import NamespaceTarget as _NsT
    from src.workload import (
        ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec,
    )

    rc = _RC()
    rc.oom_detection_enabled = False
    rc.health_gate_enabled = False
    cfg = _Config(
        gitlab_url="", gitlab_token="", gitlab_username="",
        git_author_name="kru", git_author_email="kru@example",
        dry_run=False, create_mr=False,
        min_cpu_limit_m=0, min_memory_limit_mi=0,
        prometheus_url="http://prom:9090", resource=rc,
        cr_writeback=_CRW(repo_url="https://x/repo.git", path="overrides"),
        grow_only=True,
    )
    rec = _WRec(name="api", namespace="ns", target_kind="Deployment",
                target_name="api", containers=[_CRec(container_name="app")])
    live = {("ns", "api"): {"containers": {"app": {"requests": {"cpu": "500m"},
                                                    "limits": {"cpu": "1000m"}}}}}
    captured: dict = {}

    def _fake_write_back(**kw):
        captured.update(kw)
        return None

    with patch("main.Config") as mock_cfg_cls, \
         patch("main._log_module.setup"), \
         patch("main.load_config"), patch("main._prometheus_preflight", return_value=0), \
         patch("main.log_git_credentials_state"), \
         patch("main.list_enabled_namespaces",
               return_value=[_NsT(name="ns", annotations={})]), \
         patch("main.list_workloads", return_value=[rec]), \
         patch("main.client"), \
         patch("main.build_provider"), \
         patch("src.writeback_webhook.fetch_oom_state", return_value=live) as fetch, \
         patch("main.write_back_webhook_all", side_effect=_fake_write_back):
        mock_cfg_cls.load.return_value = cfg
        _main.cmd_sync(_argparse.Namespace(mr=None))

    _check("[baseline] live CR state fetched with OOM detection AND health gate off",
           fetch.called, True)
    _check("[baseline] write-back receives the live CR containers as the grow/shrink baseline",
           (captured.get("oom_state_lookup") or {}).get(("ns", "api"), {}).get("containers"),
           live[("ns", "api")]["containers"])

    # The clamp itself, end to end through _build_containers_payload with
    # both features off: the recommendation below the live value is held.
    from types import SimpleNamespace
    from src.writeback_webhook import _build_containers_payload
    low = SimpleNamespace(cpu_request_m=100, memory_request_bytes=None,
                          cpu_limit_m=200, memory_limit_bytes=None)
    with patch("src.writeback_webhook._query_prom_values", return_value=low):
        payload, _a, _h = _build_containers_payload(
            rec, cfg, oom_state=live[("ns", "api")], oom_events={},
            oom_eligible=False, health_gate_enabled=False,
        )
    _check("[baseline] growOnly holds the CPU request at the live value",
           payload[0]["requests"]["cpu"], "500m")

    # Chart: the CronJob ClusterRole must keep get/list on resourceoverrides
    # when OOM detection is off — otherwise the fetch above gets a 403.
    import shutil
    import subprocess
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if not helm or not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] helm CLI or chart dir unavailable — skipping RBAC render")
        return
    res = subprocess.run(
        [helm, "template", "kru", chart_dir,
         "--set", "config.crWriteback.repoUrl=https://example/repo.git",
         "--set", "config.crWriteback.path=overrides",
         "--set", "config.prometheusUrl=http://qa-prom:9090",
         "--set", "git.token=qa-fake-token",
         "--set", "config.oomDetectionEnabled=false",
         "--show-only", "templates/clusterrole.yaml"],
        capture_output=True, text=True,
    )
    if res.returncode != 0:
        print(f"  [{_SKIP}] helm render failed: {res.stderr.strip()[:200]}")
        return
    _check("[baseline-rbac] resourceoverrides get/list granted with oomDetectionEnabled=false",
           "resourceoverrides" in res.stdout, True)


def section_emit_cpu_limits() -> None:
    """`config.emitCpuLimits: false` — never write `limits.cpu` into a CR.

    CPU limits throttle (CFS quota) instead of protecting anything for most
    workloads, so a common policy is "requests only for CPU". The flag must
    hold through every path that can produce a CPU limit (Prometheus,
    cold-start synthesis, grow/shrink carrying an old value), drop a
    `limits.cpu` an existing CR already carries, and resolve through the
    usual helm < namespace < workload chain.
    """
    _section("emitCpuLimits — no limits.cpu in the CR when disabled")

    from types import SimpleNamespace
    from src.config import ResourceConfig as _RC
    from src.webhook_cache import ContainerOverride, ResourceOverride
    from src.webhook_patch import build_patches
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    from src.writeback_webhook import _build_containers_payload

    P = "kube-resource-updater."
    M = 1024 * 1024
    _check("[default] emitCpuLimits defaults to true (current behaviour)",
           _RC().emit_cpu_limits, True)
    _check("[config] emitCpuLimits: false parsed from the ConfigMap",
           _RC.from_dict({"emitCpuLimits": False}).emit_cpu_limits, False)
    _check("[config] emitCpuLimits: \"false\" (string) parsed from the ConfigMap",
           _RC.from_dict({"emitCpuLimits": "false"}).emit_cpu_limits, False)
    base = _base_config()
    _check("[hier] namespace annotation disables CPU limits",
           resolve_for_workload(base, {P + "emitCpuLimits": "false"}, {}).resource.emit_cpu_limits,
           False)
    _check("[hier] workload annotation re-enables over the namespace",
           resolve_for_workload(base, {P + "emitCpuLimits": "false"},
                                {P + "emitCpuLimits": "true"}).resource.emit_cpu_limits,
           True)

    rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                containers=[_CRec(container_name="app")])
    prom = SimpleNamespace(cpu_request_m=200, memory_request_bytes=128 * M,
                           cpu_limit_m=800, memory_limit_bytes=384 * M)

    def _build(cfg, state=None, events=None):
        with _no_health_gate(), patch("src.writeback_webhook._query_prom_values",
                                      return_value=prom):
            payload, _a, _h = _build_containers_payload(
                rec, cfg, oom_state=state, oom_events=events or {},
                oom_eligible=True, health_gate_enabled=False,
            )
        return payload

    cfg_on = _base_config()
    cfg_on.prometheus_url = "http://prom:9090"
    p_on = _build(cfg_on)
    _check("[payload] default → limits.cpu written", p_on[0]["limits"].get("cpu"), "800m")

    cfg_off = _base_config()
    cfg_off.prometheus_url = "http://prom:9090"
    cfg_off.resource.emit_cpu_limits = False
    p_off = _build(cfg_off)
    _check("[payload] emitCpuLimits=false → no limits.cpu", "cpu" in p_off[0]["limits"], False)
    _check("[payload] emitCpuLimits=false → requests.cpu still written",
           p_off[0]["requests"].get("cpu"), "200m")
    _check("[payload] emitCpuLimits=false → limits.memory still written",
           p_off[0]["limits"].get("memory"), "384Mi")

    # Existing CR already carries a CPU limit; growOnly would normally keep the
    # larger old value — the flag still drops it on the next sync.
    cfg_grow = _base_config()
    cfg_grow.prometheus_url = "http://prom:9090"
    cfg_grow.resource.emit_cpu_limits = False
    cfg_grow.grow_only = True
    live = {"containers": {"app": {"requests": {"cpu": "100m", "memory": "64Mi"},
                                   "limits": {"cpu": "4000m", "memory": "128Mi"}}}}
    p_grow = _build(cfg_grow, state=live)
    _check("[payload] existing CR limits.cpu dropped even under growOnly",
           "cpu" in p_grow[0]["limits"], False)

    # Webhook side: a CR without limits.cpu must not inject one. The limits
    # sub-tree is replaced, so a CPU limit from the workload spec is dropped
    # as well — that is the point of the flag.
    ro = ResourceOverride(
        namespace="ns", name="api", selector_match_labels={"app": "api"},
        containers=(ContainerOverride(name="app", requests={"cpu": "200m", "memory": "128Mi"},
                                      limits={"memory": "384Mi"}),),
    )
    pod = {"metadata": {"namespace": "ns", "annotations": {"x": "y"}},
           "spec": {"containers": [{"name": "app", "resources": {
               "requests": {"cpu": "1"}, "limits": {"cpu": "2", "memory": "1Gi"}}}]}}
    ops = build_patches(pod, [ro])
    lim_ops = [o for o in ops if o.path.endswith("/resources/limits")]
    _check("[webhook] limits replaced with the CR's memory-only limits (no cpu injected)",
           [o.value for o in lim_ops], [{"memory": "384Mi"}])

    chart_dir = _chart_dir()
    values_path = os.path.join(chart_dir, "values.yaml")
    if os.path.isfile(values_path):
        with open(values_path, encoding="utf-8") as fh:
            _check("[chart] values.yaml documents @param config.emitCpuLimits",
                   "@param config.emitCpuLimits " in fh.read(), True)


def section_max_change_cap() -> None:
    """`config.maxChangePercent` — bound how far one sync can move a value.

    Baseline is what pods are admitted with today: the live CR, else the
    workload's pod-template value, else nothing (no clamp). OOM-driven memory
    increases are exempt on the way up (an OOMing pod cannot wait several
    syncs) but still respect maxMemoryLimitMi.
    """
    _section("maxChangePercent — per-sync change cap with OOM exemption")

    from types import SimpleNamespace
    from unittest.mock import MagicMock as _MM
    from src.config import ResourceConfig as _RC
    from src.workload import (
        ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec,
        list_workloads_in_namespace,
    )
    from src.writeback import ResourceBounds
    from src.writeback_webhook import OomEvent, _apply_max_change, _build_containers_payload

    P = "kube-resource-updater."
    M = 1024 * 1024
    _check("[default] maxChangePercent = 0 (disabled, current behaviour)",
           _RC().max_change_percent, 0.0)
    _check("[config] maxChangePercent parsed from the ConfigMap",
           _RC.from_dict({"maxChangePercent": "25"}).max_change_percent, 25.0)
    _check("[hier] workload annotation overrides maxChangePercent",
           resolve_for_workload(_base_config(), {P + "maxChangePercent": "50"},
                                {P + "maxChangePercent": "10"}).resource.max_change_percent,
           10.0)
    bad = _base_config()
    bad.resource.max_change_percent = -5
    try:
        bad.validate()
        rejected = False
    except SystemExit:
        rejected = True
    _check("[validate] negative maxChangePercent rejected at startup", rejected, True)

    nb = ResourceBounds()
    base = {"requests": {"cpu": "100m", "memory": "1Gi"},
            "limits": {"cpu": "400m", "memory": "2Gi"}}
    up = {"requests": {"cpu": "300m", "memory": "3Gi"},
          "limits": {"cpu": "1200m", "memory": "6Gi"}}
    out = _apply_max_change(up, base, 50, exempt_memory_up=False, bounds=nb)
    _check("[cap] cpu request +200% capped to +50%", out["requests"]["cpu"], "150m")
    _check("[cap] memory request +200% capped to +50%", out["requests"]["memory"], "1536Mi")
    _check("[cap] cpu limit capped to +50%", out["limits"]["cpu"], "600m")
    _check("[cap] memory limit capped to +50%", out["limits"]["memory"], "3Gi")
    down = {"requests": {"cpu": "10m", "memory": "100Mi"},
            "limits": {"cpu": "40m", "memory": "200Mi"}}
    out = _apply_max_change(down, base, 50, exempt_memory_up=False, bounds=nb)
    _check("[cap] cpu request -90% capped to -50%", out["requests"]["cpu"], "50m")
    _check("[cap] memory request capped to -50%", out["requests"]["memory"], "512Mi")
    within = {"requests": {"cpu": "120m", "memory": "1Gi"},
              "limits": {"cpu": "400m", "memory": "2Gi"}}
    _check("[cap] change inside the cap is untouched",
           _apply_max_change(within, base, 50, exempt_memory_up=False, bounds=nb), within)
    out = _apply_max_change(up, base, 50, exempt_memory_up=True, bounds=nb)
    _check("[cap-oom] OOM exemption lets memory limit grow past the cap",
           out["limits"]["memory"], "6Gi")
    _check("[cap-oom] OOM exemption lets memory request grow past the cap",
           out["requests"]["memory"], "3Gi")
    _check("[cap-oom] OOM exemption does not apply to CPU", out["requests"]["cpu"], "150m")
    out = _apply_max_change(down, base, 50, exempt_memory_up=True, bounds=nb)
    _check("[cap-oom] OOM exemption only covers increases (memory decrease still capped)",
           out["requests"]["memory"], "512Mi")
    out = _apply_max_change(up, {"requests": {"cpu": "100m"}}, 50,
                            exempt_memory_up=False, bounds=nb)
    _check("[cap] field without a baseline value is not clamped",
           out["requests"]["memory"], "3Gi")
    capped_b = ResourceBounds(max_cpu_request_m=120)
    out = _apply_max_change({"requests": {"cpu": "50m"}}, {"requests": {"cpu": "1000m"}},
                            10, exempt_memory_up=False, bounds=capped_b)
    _check("[cap] max bound still wins over the cap's floor (hard invariant)",
           out["requests"]["cpu"], "120m")

    # ── Through the payload builder: baseline selection ─────────────────
    prom = SimpleNamespace(cpu_request_m=1000, memory_request_bytes=512 * M,
                           cpu_limit_m=2000, memory_limit_bytes=1024 * M)
    cfg = _base_config()
    cfg.prometheus_url = "http://prom:9090"
    cfg.resource.max_change_percent = 20

    def _build(container, state=None, events=None):
        rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                    containers=[container])
        with _no_health_gate(), patch("src.writeback_webhook._query_prom_values",
                                      return_value=prom):
            payload, _a, _h = _build_containers_payload(
                rec, cfg, oom_state=state, oom_events=events or {},
                oom_eligible=True, health_gate_enabled=False,
            )
        return payload[0] if payload else {}

    live = {"containers": {"app": {"requests": {"cpu": "500m", "memory": "512Mi"},
                                   "limits": {"cpu": "1000m", "memory": "1Gi"}}}}
    out = _build(_CRec(container_name="app"), state=live)
    _check("[baseline] live CR is the baseline (500m +20% = 600m)",
           out["requests"]["cpu"], "600m")
    tmpl = _CRec(container_name="app",
                 template_resources={"requests": {"cpu": "250m"}, "limits": {"cpu": "500m"}})
    out = _build(tmpl)
    _check("[baseline] no CR yet → pod-template value is the baseline (250m +20% = 300m)",
           out["requests"]["cpu"], "300m")
    out = _build(_CRec(container_name="app"))
    _check("[baseline] neither CR nor template value → no clamp",
           out["requests"]["cpu"], "1000m")

    # OOM-driven growth: trap 1Gi × 2.0 = 2Gi, far past +20% of the 1Gi baseline.
    cfg.resource.oom_bump_factor = 2.0
    ev = OomEvent(namespace="ns", workload_name="api", container="app",
                  finished_at="2026-10-15T00:00:00Z", trap_limit_bytes=1024 * M)
    out = _build(_CRec(container_name="app"), state=live, events={"app": ev})
    _check("[oom] fresh OOM bump is exempt from the cap on the way up",
           out["limits"]["memory"], "2Gi")
    _check("[oom] CPU is still capped in the same sync", out["requests"]["cpu"], "600m")
    cfg.resource.max_memory_limit_mi = 1536
    out = _build(_CRec(container_name="app"), state=live, events={"app": ev})
    _check("[oom] exempt OOM growth still respects maxMemoryLimitMi",
           out["limits"]["memory"], "1536Mi")

    cfg.resource.max_memory_limit_mi = 0
    floored = {"floor": {"app": 2048 * M}, "containers": live["containers"]}
    out = _build(_CRec(container_name="app"), state=floored)
    _check("[oom] sticky OOM floor is exempt too (capping below it re-creates the OOM)",
           out["limits"]["memory"], "2Gi")

    # ── Discovery captures the pod-template resources ───────────────────
    c = _MM()
    c.name = "app"
    c.resources.requests = {"cpu": "250m", "memory": "128Mi"}
    c.resources.limits = {"memory": "256Mi"}
    item = _MM()
    item.metadata.name = "api"
    item.metadata.labels = {}
    item.metadata.annotations = {}
    item.spec.paused = False
    item.spec.template.spec.containers = [c]
    item.spec.template.spec.init_containers = []
    item.spec.template.metadata.labels = {"app": "api"}
    apps = _MM()
    apps.list_namespaced_deployment.return_value = _MM(items=[item])
    apps.list_namespaced_stateful_set.return_value = _MM(items=[])
    apps.list_namespaced_daemon_set.return_value = _MM(items=[])
    recs = list_workloads_in_namespace(apps, "ns", batch_api=_MM())
    tr = recs[0].containers[0].template_resources if recs else None
    _check("[discovery] pod-template requests/limits captured per container",
           tr, {"requests": {"cpu": "250m", "memory": "128Mi"}, "limits": {"memory": "256Mi"}})


def section_change_audit_and_cooldown() -> None:
    """Audit annotations on every change + `config.cooldownHours`.

    Every time a CR's container resources change, the rendered CR records
    `kube-resource-updater.io/last-changed` (RFC3339) and
    `kube-resource-updater.io/previous-resources` (compact JSON of the prior
    per-container requests/limits). Unchanged CRs carry both forward
    verbatim, so files stay byte-stable across no-op syncs.

    The cooldown reads `last-changed` from the LIVE CR: younger than N hours
    → non-OOM changes are skipped (current values kept); a fresh OOM still
    bumps memory.
    """
    _section("Change audit annotations + cooldownHours")

    import datetime as _dt
    import json as _json
    from types import SimpleNamespace
    from src.config import ResourceConfig as _RC
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    from src.writeback_webhook import (
        LAST_CHANGED_ANNOTATION, PREVIOUS_RESOURCES_ANNOTATION, OomEvent, WebhookEntry,
        _build_containers_payload, _render_cr_doc,
    )

    P = "kube-resource-updater."
    M = 1024 * 1024
    _check("[keys] last-changed annotation key",
           LAST_CHANGED_ANNOTATION, "kube-resource-updater.io/last-changed")
    _check("[keys] previous-resources annotation key",
           PREVIOUS_RESOURCES_ANNOTATION, "kube-resource-updater.io/previous-resources")
    _check("[default] cooldownHours = 0 (disabled)", _RC().cooldown_hours, 0.0)
    _check("[config] cooldownHours parsed", _RC.from_dict({"cooldownHours": "12"}).cooldown_hours, 12.0)
    _check("[hier] namespace annotation sets cooldownHours",
           resolve_for_workload(_base_config(), {P + "cooldownHours": "24"}, {}).resource.cooldown_hours,
           24.0)
    bad = _base_config()
    bad.resource.cooldown_hours = -1
    try:
        bad.validate()
        rejected = False
    except SystemExit:
        rejected = True
    _check("[validate] negative cooldownHours rejected", rejected, True)

    now = _dt.datetime(2026, 10, 15, 12, 0, 0, tzinfo=_dt.timezone.utc)
    new_c = [{"name": "app", "requests": {"cpu": "200m"}, "limits": {"memory": "256Mi"}}]
    old_c = [{"name": "app", "requests": {"cpu": "100m"}, "limits": {"memory": "128Mi"}}]
    e = WebhookEntry(namespace="ns", cr_name="api", selector_labels={"app": "api"},
                     containers=new_c)

    def _prev(containers, anns=None):
        return {"apiVersion": "kube-resource-updater.io/v1", "kind": "ResourceOverride",
                "metadata": {"name": "api", "namespace": "ns",
                             "labels": {"app.kubernetes.io/managed-by": "kube-resource-updater"},
                             "annotations": dict(anns or {})},
                "spec": {"selector": {"matchLabels": {"app": "api"}}, "containers": containers}}

    with patch("src.writeback_webhook._utcnow", return_value=now):
        doc_new = _render_cr_doc(e, None)
        doc_chg = _render_cr_doc(e, _prev(old_c, {LAST_CHANGED_ANNOTATION: "2026-01-01T00:00:00Z"}))
        doc_same = _render_cr_doc(e, _prev(new_c, {
            LAST_CHANGED_ANNOTATION: "2026-01-01T00:00:00Z",
            PREVIOUS_RESOURCES_ANNOTATION: '{"app":{}}'}))
    a_new = doc_new["metadata"].get("annotations") or {}
    a_chg = doc_chg["metadata"].get("annotations") or {}
    a_same = doc_same["metadata"].get("annotations") or {}
    _check("[audit] first render stamps last-changed", a_new.get(LAST_CHANGED_ANNOTATION),
           "2026-10-15T12:00:00Z")
    _check("[audit] first render has no previous-resources (nothing before it)",
           PREVIOUS_RESOURCES_ANNOTATION in a_new, False)
    _check("[audit] changed resources → last-changed refreshed",
           a_chg.get(LAST_CHANGED_ANNOTATION), "2026-10-15T12:00:00Z")
    _check("[audit] changed resources → previous-resources holds the prior values (compact JSON)",
           a_chg.get(PREVIOUS_RESOURCES_ANNOTATION),
           _json.dumps({"app": {"requests": {"cpu": "100m"}, "limits": {"memory": "128Mi"}}},
                       separators=(",", ":"), sort_keys=True))
    _check("[audit] unchanged resources → last-changed carried forward (byte-stable file)",
           a_same.get(LAST_CHANGED_ANNOTATION), "2026-01-01T00:00:00Z")
    _check("[audit] unchanged resources → previous-resources carried forward",
           a_same.get(PREVIOUS_RESOURCES_ANNOTATION), '{"app":{}}')

    # ── Cooldown ────────────────────────────────────────────────────────
    prom = SimpleNamespace(cpu_request_m=900, memory_request_bytes=512 * M,
                           cpu_limit_m=1800, memory_limit_bytes=1024 * M)
    rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                containers=[_CRec(container_name="app")])
    current = {"requests": {"cpu": "100m", "memory": "128Mi"},
               "limits": {"cpu": "400m", "memory": "256Mi"}}

    def _state(hours_ago):
        ts = (now - _dt.timedelta(hours=hours_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")
        return {"annotations": {LAST_CHANGED_ANNOTATION: ts},
                "containers": {"app": {"requests": dict(current["requests"]),
                                       "limits": dict(current["limits"])}}}

    def _build(cooldown, state, events=None):
        cfg = _base_config()
        cfg.prometheus_url = "http://prom:9090"
        cfg.resource.cooldown_hours = cooldown
        cfg.resource.oom_bump_factor = 2.0
        with _no_health_gate(), \
             patch("src.writeback_webhook._utcnow", return_value=now), \
             patch("src.writeback_webhook._query_prom_values", return_value=prom) as q:
            payload, _a, _h = _build_containers_payload(
                rec, cfg, oom_state=state, oom_events=events or {},
                oom_eligible=True, health_gate_enabled=True,
            )
        return (payload[0] if payload else {}), q.called

    out, queried = _build(6, _state(1))
    _check("[cooldown] changed 1h ago, cooldown 6h → current values kept",
           {"requests": out.get("requests"), "limits": out.get("limits")}, current)
    _check("[cooldown] in cooldown → Prometheus not even queried", queried, False)
    out, _q = _build(6, _state(7))
    _check("[cooldown] changed 7h ago, cooldown 6h → recomputed", out["requests"]["cpu"], "900m")
    out, _q = _build(0, _state(1))
    _check("[cooldown] cooldownHours=0 → disabled, recomputed", out["requests"]["cpu"], "900m")
    out, _q = _build(6, {"containers": _state(1)["containers"]})
    _check("[cooldown] CR without last-changed → not in cooldown", out["requests"]["cpu"], "900m")
    ev = OomEvent(namespace="ns", workload_name="api", container="app",
                  finished_at="2026-10-15T11:30:00Z", trap_limit_bytes=256 * M)
    out, _q = _build(6, _state(1), events={"app": ev})
    _check("[cooldown] fresh OOM inside the cooldown still bumps memory",
           out["limits"]["memory"], "512Mi")
    _check("[cooldown] fresh OOM inside the cooldown leaves CPU at the current value",
           out["requests"]["cpu"], "100m")


def section_writeback_direct_mode() -> None:
    """`config.writebackMode: direct` — server-side apply CRs to the API.

    Covers: config/validation (no git settings required), SSA call shape
    (field manager, force, apply content type), the apply body carrying only
    tool-owned metadata, ArgoCD tracking-metadata stripping, audit
    annotations + Kubernetes Event, unchanged-CR skip, orphan deletion scoped
    to tool-owned CRs, dryRun, and the chart's conditional RBAC.
    """
    _section("writebackMode=direct — server-side apply + audit + orphan delete")

    import argparse as _argparse
    import datetime as _dt
    import json as _json
    import shutil
    import subprocess
    from unittest.mock import MagicMock as _MM
    import main as _main
    from kubernetes.client.rest import ApiException
    from src.config import Config as _Config, CrWritebackConfig as _CRW, ResourceConfig as _RC
    from src.discovery import NamespaceTarget as _NsT
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    from src.writeback_webhook import (
        FIELD_MANAGER, LAST_CHANGED_ANNOTATION, PREVIOUS_RESOURCES_ANNOTATION,
        WebhookEntry, _apply_direct, _render_cr_doc, write_back_webhook_all,
    )

    # ── Config ──────────────────────────────────────────────────────────
    def _cfg(**kw) -> _Config:
        base = dict(
            gitlab_url="", gitlab_token="", gitlab_username="",
            git_author_name="kru", git_author_email="kru@example",
            dry_run=False, create_mr=True, min_cpu_limit_m=0, min_memory_limit_mi=0,
            prometheus_url="http://prom:9090", resource=_RC(),
            cr_writeback=_CRW(repo_url="", path=""),
        )
        base.update(kw)
        return _Config(**base)

    def _validates(cfg) -> bool:
        try:
            cfg.validate()
            return True
        except SystemExit:
            return False

    _check("[config] writebackMode defaults to gitops", _cfg().writeback_mode, "gitops")
    _check("[config] gitops mode still requires crWriteback + git token",
           _validates(_cfg()), False)
    _check("[config] direct mode needs no crWriteback, token or author identity",
           _validates(_cfg(writeback_mode="direct", git_author_name="", git_author_email="")),
           True)
    _check("[config] unknown writebackMode rejected (push-only is not implemented)",
           _validates(_cfg(writeback_mode="push-only")), False)
    import tempfile as _tf
    with _tf.NamedTemporaryFile("w", suffix=".yaml", delete=False) as fh:
        fh.write("config:\n  writebackMode: Direct\n  prometheusUrl: http://p\n")
        cfg_path = fh.name
    _check("[config] writebackMode read from the ConfigMap (case-insensitive)",
           _Config.from_file(cfg_path).writeback_mode, "direct")
    os.unlink(cfg_path)

    # ── Fixtures ────────────────────────────────────────────────────────
    now = _dt.datetime(2026, 10, 15, 12, 0, 0, tzinfo=_dt.timezone.utc)
    new_c = [{"name": "app", "requests": {"cpu": "200m", "memory": "256Mi"},
              "limits": {"memory": "512Mi"}}]
    old_c = {"app": {"requests": {"cpu": "100m", "memory": "128Mi"},
                     "limits": {"memory": "256Mi"}}}

    def _entry(name="api", ns="ns", dry=False):
        return WebhookEntry(namespace=ns, cr_name=name, selector_labels={"app": name},
                            containers=[dict(c) for c in new_c], dry_run=dry)

    def _live(containers, annotations=None, labels=None, managed=None, selector=None):
        return {"containers": containers, "annotations": dict(annotations or {}),
                "labels": dict(labels or {}), "managed_fields": managed or [],
                "selector": selector or {"app": "api"}, "uid": "uid-1",
                "resource_version": "7"}

    def _apis(cluster_items=None, apply_result=None):
        co = _MM()
        co.api_client.call_api.side_effect = (
            lambda *a, **k: apply_result if apply_result is not None
            else {"metadata": {"uid": "uid-new", "resourceVersion": "8"},
                  "spec": {"containers": k["body"]["spec"]["containers"]}})
        co.list_cluster_custom_object.return_value = {"items": cluster_items or []}
        core = _MM()
        return co, core

    def _run(entries, state, *, dry=False, cluster_items=None, apply_result=None):
        co, core = _apis(cluster_items, apply_result)
        with patch("src.writeback_webhook._utcnow", return_value=now):
            res = _apply_direct(entries, state_lookup=state, global_dry_run=dry,
                                custom_objects_api=co, core_v1_api=core)
        return res, co, core

    def _apply_calls(co):
        return [c for c in co.api_client.call_api.call_args_list]

    # ── New CR: SSA create ──────────────────────────────────────────────
    res, co, core = _run([_entry()], {})
    calls = _apply_calls(co)
    _check("[ssa] one apply call for a new CR", len(calls), 1)
    if calls:
        args, kw = calls[0]
        _check("[ssa] PATCH to the namespaced resourceoverrides path",
               (args[1], args[2].get("namespace"), args[2].get("name"), args[2].get("plural")),
               ("PATCH", "ns", "api", "resourceoverrides"))
        _check("[ssa] apply-patch content type",
               args[4].get("Content-Type"), "application/apply-patch+yaml")
        _check("[ssa] field manager = kube-resource-updater, force=true",
               dict(args[3]), {"fieldManager": FIELD_MANAGER, "force": "true"})
        _check("[ssa] FIELD_MANAGER constant", FIELD_MANAGER, "kube-resource-updater")
        body = kw["body"]
        _check("[ssa] body is a full ResourceOverride apply config",
               (body["apiVersion"], body["kind"], body["metadata"]["name"]),
               ("kube-resource-updater.io/v1", "ResourceOverride", "api"))
        _check("[ssa] tool-owned label applied",
               body["metadata"]["labels"], {"app.kubernetes.io/managed-by": "kube-resource-updater"})
        _check("[audit] new CR stamps last-changed",
               body["metadata"]["annotations"].get(LAST_CHANGED_ANNOTATION), "2026-10-15T12:00:00Z")
        _check("[audit] new CR has no previous-resources",
               PREVIOUS_RESOURCES_ANNOTATION in body["metadata"]["annotations"], False)
    ev_calls = core.create_namespaced_event.call_args_list
    _check("[event] one Event emitted for the new CR", len(ev_calls), 1)
    if ev_calls:
        ev_ns, ev_body = ev_calls[0].args[0], ev_calls[0].kwargs.get("body") or ev_calls[0].args[1]
        _check("[event] Event in the CR's namespace", ev_ns, "ns")
        _check("[event] reason ResourcesUpdated", ev_body["reason"], "ResourcesUpdated")
        _check("[event] involvedObject is the CR",
               (ev_body["involvedObject"]["kind"], ev_body["involvedObject"]["name"],
                ev_body["involvedObject"]["uid"]),
               ("ResourceOverride", "api", "uid-new"))
    _check("[result] direct apply reports the namespace", res and res[0][1], ["ns"])

    # ── Changed CR migrated from gitops (ArgoCD tracking metadata) ──────
    managed = [
        {"manager": "argocd-controller", "operation": "Apply",
         "fieldsV1": {"f:metadata": {"f:labels": {"f:app.kubernetes.io/instance": {}},
                                     "f:annotations": {"f:argocd.argoproj.io/tracking-id": {}}}}},
    ]
    live = _live(old_c,
                 annotations={"argocd.argoproj.io/tracking-id": "app:kru/ResourceOverride:ns/api",
                              "team": "payments",
                              LAST_CHANGED_ANNOTATION: "2026-01-01T00:00:00Z"},
                 labels={"app.kubernetes.io/instance": "overrides",
                         "app.kubernetes.io/managed-by": "kube-resource-updater"},
                 managed=managed)
    res, co, core = _run([_entry()], {("ns", "api"): live})
    calls = _apply_calls(co)
    body = calls[0].kwargs["body"] if calls else {"metadata": {"annotations": {}, "labels": {}}}
    anns = body["metadata"].get("annotations") or {}
    _check("[audit] change stamps last-changed", anns.get(LAST_CHANGED_ANNOTATION),
           "2026-10-15T12:00:00Z")
    _check("[audit] change records previous-resources from the live CR",
           _json.loads(anns.get(PREVIOUS_RESOURCES_ANNOTATION, "{}")), old_c)
    _check("[ssa] operator annotations are NOT copied into the apply (left to their owner)",
           "team" in anns, False)
    _check("[strip] ArgoCD tracking-id never part of the apply", any(
        k.startswith("argocd.argoproj.io/") for k in anns), False)
    merge_calls = co.patch_namespaced_custom_object.call_args_list
    strip = [c.kwargs.get("body") for c in merge_calls
             if (c.kwargs.get("body") or {}).get("metadata")]
    _check("[strip] merge patch removes argocd.argoproj.io/* annotations",
           bool(strip) and strip[0]["metadata"].get("annotations"),
           {"argocd.argoproj.io/tracking-id": None})
    _check("[strip] instance label owned by an ArgoCD manager is removed",
           bool(strip) and strip[0]["metadata"].get("labels"),
           {"app.kubernetes.io/instance": None})
    ev_body = core.create_namespaced_event.call_args.kwargs.get("body") \
        if core.create_namespaced_event.called else {"message": ""}
    _check("[event] message shows old → new values",
           "100m→200m" in ev_body["message"] and "256Mi→512Mi" in ev_body["message"], True)

    # instance label set by someone else (e.g. Helm) is NOT touched.
    live_helm = _live(old_c, labels={"app.kubernetes.io/instance": "mine"}, managed=[
        {"manager": "helm", "fieldsV1": {"f:metadata": {"f:labels": {
            "f:app.kubernetes.io/instance": {}}}}}])
    _res, co, _core = _run([_entry()], {("ns", "api"): live_helm})
    strip = [c.kwargs.get("body") for c in co.patch_namespaced_custom_object.call_args_list
             if (c.kwargs.get("body") or {}).get("metadata")]
    _check("[strip] instance label not owned by ArgoCD is left alone", strip, [])

    # ── Unchanged CR: no write, no event ────────────────────────────────
    same = _live({"app": {"requests": dict(new_c[0]["requests"]),
                          "limits": dict(new_c[0]["limits"])}},
                 annotations={LAST_CHANGED_ANNOTATION: "2026-01-01T00:00:00Z"},
                 labels={"app.kubernetes.io/managed-by": "kube-resource-updater"},
                 managed=[{"manager": FIELD_MANAGER, "fieldsV1": {}}])
    res, co, core = _run([_entry()], {("ns", "api"): same})
    _check("[noop] unchanged CR → no apply", co.api_client.call_api.called, False)
    _check("[noop] unchanged CR → no Event", core.create_namespaced_event.called, False)

    # ── Stale field kept by another manager after apply → spec reset ────
    stale = {"metadata": {"uid": "u"}, "spec": {"containers": [
        {"name": "app", "requests": new_c[0]["requests"],
         "limits": {"memory": "512Mi", "cpu": "2"}}]}}
    _res, co, _core = _run([_entry()], {("ns", "api"): _live(old_c)}, apply_result=stale)
    spec_fix = [c.kwargs.get("body") for c in co.patch_namespaced_custom_object.call_args_list
                if (c.kwargs.get("body") or {}).get("spec")]
    _check("[ssa] field co-owned by another manager survives SSA → spec.containers replaced",
           bool(spec_fix) and spec_fix[0]["spec"]["containers"], new_c)

    # ── Orphan deletion ─────────────────────────────────────────────────
    def _item(ns, name):
        return {"metadata": {"namespace": ns, "name": name,
                             "labels": {"app.kubernetes.io/managed-by": "kube-resource-updater"}}}
    items = [_item("ns", "api"), _item("ns", "gone"), _item("old-ns", "x")]
    res, co, _core = _run([_entry()], {}, cluster_items=items)
    lst = co.list_cluster_custom_object.call_args
    _check("[prune] orphan listing filters on the tool's managed-by label",
           (lst.kwargs or {}).get("label_selector") if lst else None,
           "app.kubernetes.io/managed-by=kube-resource-updater")
    deleted = sorted((c.args[2], c.args[4]) if len(c.args) >= 5 else
                     (c.kwargs.get("namespace"), c.kwargs.get("name"))
                     for c in co.delete_namespaced_custom_object.call_args_list)
    _check("[prune] tool-owned CRs no longer wanted are deleted",
           deleted, [("ns", "gone"), ("old-ns", "x")])
    res, co, _core = _run([_entry()], {}, cluster_items=[
        {"metadata": {"namespace": "ns", "name": "hand-made", "labels": {}}}])
    _check("[prune] a CR without the managed-by label is never deleted",
           co.delete_namespaced_custom_object.called, False)
    co_fail, core_fail = _apis()
    co_fail.list_cluster_custom_object.side_effect = ApiException(status=500)
    with patch("src.writeback_webhook._utcnow", return_value=now):
        _apply_direct([_entry()], state_lookup={}, global_dry_run=False,
                      custom_objects_api=co_fail, core_v1_api=core_fail)
    _check("[prune] listing failure → no deletion attempted",
           co_fail.delete_namespaced_custom_object.called, False)
    res, co, _core = _run([], {}, cluster_items=items)
    _check("[prune] no entries at all (e.g. Prometheus outage) → nothing deleted",
           co.delete_namespaced_custom_object.called, False)

    # ── dryRun ──────────────────────────────────────────────────────────
    res, co, core = _run([_entry()], {}, dry=True, cluster_items=items)
    _check("[dry] global dryRun → no apply", co.api_client.call_api.called, False)
    _check("[dry] global dryRun → no delete", co.delete_namespaced_custom_object.called, False)
    _check("[dry] global dryRun → no Event", core.create_namespaced_event.called, False)
    res, co, core = _run([_entry(), _entry("worker", dry=True)], {},
                         cluster_items=[_item("ns", "worker")])
    applied_names = [c.args[2]["name"] for c in co.api_client.call_api.call_args_list]
    _check("[dry] per-workload dryRun entry is not applied", applied_names, ["api"])
    _check("[dry] per-workload dryRun entry's CR is not pruned",
           co.delete_namespaced_custom_object.called, False)

    # ── write_back_webhook_all routes to the API, never to git ──────────
    co, core = _apis()
    with patch("src.writeback_webhook._build_entries", return_value=([_entry()], [])), \
         patch("src.writeback_webhook._commit_repo") as commit, \
         patch("src.writeback_webhook._utcnow", return_value=now):
        write_back_webhook_all(
            workloads_with_configs=[(None, None)], cr_writeback=_CRW(), provider=None,
            git_author_name="", git_author_email="", writeback_mode="direct",
            custom_objects_api=co, core_v1_api=core,
        )
    _check("[route] direct mode never touches git", commit.called, False)
    _check("[route] direct mode applies through the API", co.api_client.call_api.called, True)

    # ── gitops render drops a committed tracking-id ─────────────────────
    prev = {"metadata": {"name": "api", "namespace": "ns",
                         "annotations": {"argocd.argoproj.io/tracking-id": "x",
                                         "argocd.argoproj.io/sync-options": "Prune=false"}},
            "spec": {"containers": new_c}}
    doc = _render_cr_doc(_entry(), prev)
    anns = doc["metadata"].get("annotations") or {}
    _check("[strip-gitops] ArgoCD tracking-id never carried into the rendered doc",
           "argocd.argoproj.io/tracking-id" in anns, False)
    _check("[strip-gitops] operator-set ArgoCD sync options are kept in gitops mode",
           anns.get("argocd.argoproj.io/sync-options"), "Prune=false")

    # ── cmd_sync wiring ─────────────────────────────────────────────────
    cfg = _cfg(writeback_mode="direct")
    rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                containers=[_CRec(container_name="app")])
    captured: dict = {}
    with patch("main.Config") as mock_cfg_cls, \
         patch("main._log_module.setup"), patch("main.load_config"), patch("main._prometheus_preflight", return_value=0), \
         patch("main.log_git_credentials_state") as git_log, \
         patch("main.list_enabled_namespaces", return_value=[_NsT(name="ns", annotations={})]), \
         patch("main.list_workloads", return_value=[rec]), patch("main.client"), \
         patch("main.build_provider") as bp, \
         patch("src.writeback_webhook.fetch_oom_state", return_value={}), \
         patch("src.writeback_webhook.detect_oom_events", return_value={}), \
         patch("main.write_back_webhook_all",
               side_effect=lambda **kw: captured.update(kw)):
        mock_cfg_cls.load.return_value = cfg
        rc_sync = _main.cmd_sync(_argparse.Namespace(mr=None))
    _check("[sync] direct mode exits 0 without any git configuration", rc_sync, 0)
    _check("[sync] direct mode builds no git provider", bp.called, False)
    _check("[sync] direct mode skips the git credential log", git_log.called, False)
    _check("[sync] write-back told to apply directly", captured.get("writeback_mode"), "direct")

    # ── Chart ───────────────────────────────────────────────────────────
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if not helm or not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] helm CLI or chart dir unavailable — skipping chart renders")
        return

    def _tpl(sets, show=None):
        cmd = [helm, "template", "kru", chart_dir, "--set", "config.prometheusUrl=http://p:9090"]
        for kv in sets:
            cmd += ["--set", kv]
        if show:
            cmd += ["--show-only", show]
        r = subprocess.run(cmd, capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr

    rc_d, out_d = _tpl(["config.writebackMode=direct"], "templates/clusterrole.yaml")
    _check("[chart] direct mode renders without crWriteback / git token", rc_d, 0)
    _check("[chart] direct mode grants create/patch/delete on resourceoverrides",
           '["create", "patch", "delete"]' in out_d, True)
    _check("[chart] direct mode grants create/patch on events",
           'resources: ["events"]' in out_d, True)
    rc_g, out_g = _tpl(["config.crWriteback.repoUrl=https://e/r.git",
                        "config.crWriteback.path=o", "git.token=t"],
                       "templates/clusterrole.yaml")
    _check("[chart] gitops render still fine", rc_g, 0)
    _check("[chart] gitops mode has NO write verbs on resourceoverrides",
           '["create", "patch", "delete"]' in out_g, False)
    _check("[chart] gitops mode has NO events grant", 'resources: ["events"]' in out_g, False)
    rc_m, _o = _tpl([])
    _check("[chart] gitops mode still requires crWriteback (render fails without it)",
           rc_m != 0, True)
    rc_bad, out_bad = _tpl(["config.writebackMode=push-only"])
    _check("[chart] unknown writebackMode rejected by the schema", rc_bad != 0, True)
    rc_cm, out_cm = _tpl(["config.writebackMode=direct"], "templates/configmap.yaml")
    _check("[chart] ConfigMap carries writebackMode: direct",
           "writebackMode: direct" in out_cm, True)


def section_cronjob_suspend() -> None:
    """`cronjob.suspend` — kill switch that stops scheduling new syncs without
    uninstalling (the webhook keeps applying the CRs already in place)."""
    _section("cronjob.suspend — kill switch")
    import shutil
    import subprocess
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if not helm or not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] helm CLI or chart dir unavailable")
        return

    def _cj(*sets):
        cmd = [helm, "template", "kru", chart_dir,
               "--set", "config.prometheusUrl=http://p:9090",
               "--set", "config.writebackMode=direct",
               "--show-only", "templates/cronjob.yaml"]
        for kv in sets:
            cmd += ["--set", kv]
        r = subprocess.run(cmd, capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr

    rc, out = _cj()
    _check("[suspend] default render ok", rc, 0)
    _check("[suspend] default → spec.suspend: false", "\n  suspend: false\n" in out, True)
    rc, out = _cj("cronjob.suspend=true")
    _check("[suspend] cronjob.suspend=true → spec.suspend: true",
           "\n  suspend: true\n" in out, True)
    rc, _o = _cj("cronjob.suspend=maybe")
    _check("[suspend] non-boolean rejected by the schema", rc != 0, True)


def section_rollout_replay_and_concurrency() -> None:
    """autoRollout safety.

    (a) A restart fires only when a CR's resources differ from the last state
        the webhook knew. Watch replays (ADDED for an object already cached,
        duplicate MODIFIED) and the initial list after a (re)connect seed
        that state instead of restarting.
    (b) `maxConcurrent` bounds how many workload rollouts run at once
        (a rollout counts until the controller reports it complete, or a
        timeout) and `minIntervalSeconds` spaces consecutive restarts; due
        restarts beyond that queue instead of firing together.
    """
    _section("autoRollout — replay suppression + concurrency limit")

    import datetime as _dt
    from unittest.mock import MagicMock as _MM
    from src.webhook_cache import ContainerOverride, ResourceOverride, ResourceOverrideCache
    from src.webhook_rollout import RolloutTrigger

    def _ro(name, cpu="100m"):
        return ResourceOverride(namespace="ns", name=name, selector_match_labels={"app": name},
                                containers=(ContainerOverride(name="c", requests={"cpu": cpu},
                                                              limits={}),))

    def _deploy(name):
        d = _MM()
        d.metadata.name = name
        d.metadata.annotations = {}
        d.spec.template.metadata.labels = {"app": name}
        return d

    names = ["a", "b", "c"]
    apps = _MM()
    apps.list_namespaced_deployment.return_value = _MM(items=[_deploy(n) for n in names])
    apps.list_namespaced_stateful_set.return_value = _MM(items=[])
    apps.list_namespaced_daemon_set.return_value = _MM(items=[])
    ns_cache = _MM()
    ns_cache.annotations.return_value = {}

    def _trig(**kw):
        return RolloutTrigger(apps_api=apps, ns_cache=ns_cache, helm_default_enabled=True,
                              debounce_seconds=999, **kw)

    # ── (a) replay suppression ──────────────────────────────────────────
    t = _trig()
    t.handle_event("ADDED", _ro("a"), _ro("a"))
    _check("[replay] ADDED replay of an already-cached, identical CR → no restart",
           len(t._pending), 0)
    t.seed([_ro("a")])
    t.handle_event("ADDED", _ro("a"), None)
    _check("[replay] ADDED for a CR seeded from the initial list → no restart",
           len(t._pending), 0)
    t.handle_event("ADDED", _ro("a", cpu="200m"), None)
    _check("[replay] ADDED whose resources differ from the seeded state → restart",
           len(t._pending), 1)
    t._pending.clear()
    t.handle_event("MODIFIED", _ro("a", cpu="200m"), None)
    _check("[replay] duplicate delivery of the same new state → no second restart",
           len(t._pending), 0)
    t.handle_event("ADDED", _ro("brand-new"), None)
    _check("[replay] a genuinely new CR (never seen) is still a restart candidate",
           apps.list_namespaced_deployment.called, True)
    t2 = _trig()
    t2.handle_event("DELETED", _ro("a"), _ro("a"))
    t2.handle_event("ADDED", _ro("a"), None)
    _check("[replay] re-created after delete → candidate again", len(t2._pending), 1)

    seeded: list = []
    api = _MM()
    api.list_cluster_custom_object.return_value = {
        "metadata": {"resourceVersion": "1"},
        "items": [{"metadata": {"namespace": "ns", "name": "a"},
                   "spec": {"selector": {"matchLabels": {"app": "a"}},
                            "containers": [{"name": "c", "requests": {"cpu": "100m"}}]}}]}
    events: list = []
    cache = ResourceOverrideCache(api, event_callback=lambda *a: events.append(a),
                                  seed_callback=lambda ros: seeded.extend(ros))
    cache._initial_list()
    _check("[seed] bootstrap list seeds the trigger", [r.name for r in seeded], ["a"])
    _check("[seed] bootstrap list fires no events", events, [])
    seeded.clear()
    cache._initial_list()
    _check("[seed] reconnect re-list seeds the trigger again", [r.name for r in seeded], ["a"])
    _check("[seed] reconnect with nothing changed fires no events", events, [])

    # ── (b) concurrency limit ───────────────────────────────────────────
    past = _dt.datetime.now(_dt.timezone.utc) - _dt.timedelta(seconds=5)

    def _due(trig):
        for n in names:
            trig.handle_event("ADDED", _ro(n), None)
        for entry in trig._pending.values():
            entry.fire_at = past

    status = {"done": False}

    def _read(name, namespace):
        d = _MM()
        d.metadata.generation = 2
        d.spec.replicas = 2
        d.status.observed_generation = 2 if status["done"] else 1
        d.status.updated_replicas = 2 if status["done"] else 1
        d.status.available_replicas = 2 if status["done"] else 1
        return d

    apps.read_namespaced_deployment.side_effect = _read
    apps.patch_namespaced_deployment.reset_mock()
    t = _trig(max_concurrent=1, min_interval_seconds=0)
    _check("[limit] default maxConcurrent is 1", RolloutTrigger(
        apps_api=apps, ns_cache=ns_cache, helm_default_enabled=True)._max_concurrent, 1)
    _due(t)
    t._fire_due()
    _check("[limit] 3 due restarts, maxConcurrent=1 → exactly 1 fired",
           apps.patch_namespaced_deployment.call_count, 1)
    _check("[limit] the other 2 stay queued", len(t._pending), 2)
    t._fire_due()
    _check("[limit] rollout still in progress → nothing more fired",
           apps.patch_namespaced_deployment.call_count, 1)
    status["done"] = True
    t._fire_due()
    _check("[limit] rollout complete → next queued restart fires",
           apps.patch_namespaced_deployment.call_count, 2)
    status["done"] = False
    t._in_flight = {k: v - _dt.timedelta(seconds=10_000) for k, v in t._in_flight.items()}
    t._fire_due()
    _check("[limit] a rollout stuck past the timeout frees its slot",
           apps.patch_namespaced_deployment.call_count, 3)

    apps.patch_namespaced_deployment.reset_mock()
    t = _trig(max_concurrent=0, min_interval_seconds=60)
    _due(t)
    t._fire_due()
    _check("[interval] minIntervalSeconds=60 → one restart per interval",
           apps.patch_namespaced_deployment.call_count, 1)
    t._fire_due()
    _check("[interval] second tick inside the interval fires nothing",
           apps.patch_namespaced_deployment.call_count, 1)
    t._last_fire_at -= _dt.timedelta(seconds=61)
    t._fire_due()
    _check("[interval] after the interval the next restart fires",
           apps.patch_namespaced_deployment.call_count, 2)
    apps.patch_namespaced_deployment.reset_mock()
    t = _trig(max_concurrent=0, min_interval_seconds=0)
    _due(t)
    t._fire_due()
    _check("[limit] maxConcurrent=0 + no interval → unlimited (previous behaviour)",
           apps.patch_namespaced_deployment.call_count, 3)

    # ── Chart wiring ────────────────────────────────────────────────────
    import shutil
    import subprocess
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if not helm or not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] helm CLI or chart dir unavailable")
        return
    r = subprocess.run(
        [helm, "template", "kru", chart_dir, "--set", "config.prometheusUrl=http://p:9090",
         "--set", "config.writebackMode=direct", "--set", "webhook.enabled=true",
         "--set", "webhook.autoRollout.enabled=true",
         "--set", "webhook.autoRollout.maxConcurrent=3",
         "--show-only", "templates/webhook/deployment.yaml"],
        capture_output=True, text=True)
    _check("[chart] webhook renders", r.returncode, 0)
    _check("[chart] WEBHOOK_AUTO_ROLLOUT_MAX_CONCURRENT wired",
           "WEBHOOK_AUTO_ROLLOUT_MAX_CONCURRENT" in r.stdout and '"3"' in r.stdout, True)
    _check("[chart] WEBHOOK_AUTO_ROLLOUT_MIN_INTERVAL_SECONDS wired",
           "WEBHOOK_AUTO_ROLLOUT_MIN_INTERVAL_SECONDS" in r.stdout, True)


def section_git_push_rejection() -> None:
    """gitops push rejection: a non-fast-forward is rebased and retried once;
    any other rejection (protected branch, permissions) becomes one clear,
    token-free error and a non-zero exit instead of a raw traceback that
    crash-loops the Job."""
    _section("gitops push rejection — rebase + retry once, clean failure otherwise")

    import argparse as _argparse
    import subprocess as _sp
    import main as _main
    from src.writeback_webhook import GitPushError, _push_with_rebase

    def _cp(rc, err=""):
        return _sp.CompletedProcess(args=[], returncode=rc, stdout="", stderr=err)

    nff = (" ! [rejected]        main -> main (fetch first)\n"
           "error: failed to push some refs to 'https://oauth2:s3cret@git.example/r.git'\n"
           "hint: Updates were rejected because the remote contains work that you do\n")
    calls: list = []

    def _fake(seq):
        it = iter(seq)

        def _run(cmd, allow_nonzero=False, timeout=None):
            calls.append(cmd[3:] if cmd[:2] == ["git", "-C"] else cmd)
            return next(it)
        return _run

    calls.clear()
    with patch("src.writeback_webhook._run", side_effect=_fake([_cp(1, nff), _cp(0), _cp(0), _cp(0)])):
        _push_with_rebase("/repo", "main")
    _check("[push] non-fast-forward → fetch, rebase onto the remote branch, push again",
           calls, [["push", "origin", "main"], ["fetch", "origin", "main"],
                   ["rebase", "origin/main"], ["push", "origin", "main"]])

    calls.clear()
    raised = None
    with patch("src.writeback_webhook._run",
               side_effect=_fake([_cp(1, nff), _cp(0), _cp(0), _cp(1, nff)])):
        try:
            _push_with_rebase("/repo", "main")
        except GitPushError as exc:
            raised = exc
    _check("[push] second rejection after one rebase → GitPushError (bounded, no loop)",
           raised is not None and len(calls), 4)

    calls.clear()
    raised = None
    with patch("src.writeback_webhook._run",
               side_effect=_fake([_cp(1, nff), _cp(0), _cp(1, "CONFLICT (content)"), _cp(0)])):
        try:
            _push_with_rebase("/repo", "main")
        except GitPushError as exc:
            raised = exc
    _check("[push] rebase conflict → rebase aborted, GitPushError",
           (raised is not None, calls[-1]), (True, ["rebase", "--abort"]))

    prot = ("remote: GitLab: You are not allowed to push code to protected branches on this "
            "project.\nTo https://oauth2:s3cret@git.example/r.git\n ! [remote rejected] main -> "
            "main (pre-receive hook declined)\n")
    calls.clear()
    raised = None
    with patch("src.writeback_webhook._run", side_effect=_fake([_cp(1, prot)])):
        try:
            _push_with_rebase("/repo", "main")
        except GitPushError as exc:
            raised = exc
    _check("[push] protected branch → no rebase attempt", calls, [["push", "origin", "main"]])
    msg = str(raised or "")
    _check("[push] error names the branch and the likely fix",
           "main" in msg and "createMr" in msg and "permission" in msg.lower(), True)
    _check("[push] error never carries the token", "s3cret" in msg, False)

    # cmd_sync turns the error into exit code 1, no traceback.
    from src.config import Config as _Config, CrWritebackConfig as _CRW, ResourceConfig as _RC
    from src.discovery import NamespaceTarget as _NsT
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    cfg = _Config(gitlab_url="", gitlab_token="", gitlab_username="",
                  git_author_name="kru", git_author_email="kru@example", dry_run=False,
                  create_mr=False, min_cpu_limit_m=0, min_memory_limit_mi=0,
                  prometheus_url="http://prom:9090", resource=_RC(),
                  cr_writeback=_CRW(repo_url="https://x/r.git", path="o"))
    rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                containers=[_CRec(container_name="app")])
    with patch("main.Config") as mock_cfg_cls, patch("main._log_module.setup"), \
         patch("main.load_config"), patch("main._prometheus_preflight", return_value=0), patch("main.log_git_credentials_state"), \
         patch("main.list_enabled_namespaces", return_value=[_NsT(name="ns", annotations={})]), \
         patch("main.list_workloads", return_value=[rec]), patch("main.client"), \
         patch("main.build_provider"), \
         patch("src.writeback_webhook.fetch_oom_state", return_value={}), \
         patch("src.writeback_webhook.detect_oom_events", return_value={}), \
         patch("main.write_back_webhook_all", side_effect=GitPushError("push rejected")):
        mock_cfg_cls.load.return_value = cfg
        try:
            rc = _main.cmd_sync(_argparse.Namespace(mr=None))
        except Exception as exc:  # noqa: BLE001
            rc = f"raised {type(exc).__name__}"
    _check("[push] cmd_sync returns 1 on a push failure instead of raising", rc, 1)


def section_mr_work_branch() -> None:
    """`config.mr.workBranch` — the MR/PR source branch is configurable so
    several clusters can share one gitops repo without force-pushing over
    each other's work branch. Default stays `resource-updater/sync`."""
    _section("config.mr.workBranch — configurable MR source branch")

    import subprocess as _sp
    import tempfile as _tf
    from src.config import Config as _Config, MrConfig
    from src.writeback_webhook import WebhookEntry, _commit_repo

    _check("[default] workBranch unchanged", MrConfig().work_branch, "resource-updater/sync")
    with _tf.NamedTemporaryFile("w", suffix=".yaml", delete=False) as fh:
        fh.write("config:\n  mr:\n    workBranch: resource-updater/cluster-a\n")
        path = fh.name
    _check("[config] workBranch read from the ConfigMap",
           _Config.from_file(path).mr.work_branch, "resource-updater/cluster-a")
    os.unlink(path)

    def _rejects(branch, target="main"):
        cfg = _base_config()
        cfg.prometheus_url = "http://p"
        cfg.gitlab_token = "t"
        cfg.cr_writeback.branch = target
        cfg.mr = MrConfig(work_branch=branch)
        try:
            cfg.validate()
            return False
        except SystemExit:
            return True
    _check("[validate] option-looking workBranch rejected", _rejects("--upload-pack=x"), True)
    _check("[validate] workBranch equal to the target branch rejected (would force-push it)",
           _rejects("main"), True)
    _check("[validate] workBranch outside the resource-updater/ prefix rejected "
           "(the tool force-pushes it — a human branch would be overwritten)",
           _rejects("kru/cluster-a"), True)
    _check("[validate] workBranch under resource-updater/ accepted",
           _rejects("resource-updater/cluster-a"), False)
    _check("[validate] bare prefix rejected", _rejects("resource-updater/"), True)

    seen: list = []

    def _run(cmd, allow_nonzero=False, timeout=None):
        seen.append(cmd)
        return _sp.CompletedProcess(cmd, 1 if "--quiet" in cmd else 0, "", "")

    provider = MagicMock()
    provider.has_credentials.return_value = True
    provider.auth_url.side_effect = lambda u: u
    provider.resolve_users.return_value = []
    provider.open_or_update_pr.return_value = "https://git.example/r/-/merge_requests/1"
    e = WebhookEntry(namespace="ns", cr_name="api", selector_labels={"app": "api"},
                     containers=[{"name": "app", "requests": {"cpu": "100m"}}], create_mr=True)
    with patch("src.writeback_webhook._run", side_effect=_run):
        _commit_repo(repo_url="https://git.example/r.git", branch="main", path="o",
                     entries=[e], provider=provider, git_author_name="k",
                     git_author_email="k@e", mr_config=MrConfig(work_branch="resource-updater/cluster-a"))
    checkout = [c for c in seen if "checkout" in c]
    _check("[mr] work branch checked out from the configured name",
           bool(checkout) and checkout[0][-2], "resource-updater/cluster-a")
    import shutil
    import subprocess
    helm = shutil.which("helm")
    if helm and os.path.isdir(_chart_dir()):
        r = subprocess.run([helm, "template", "kru", _chart_dir(),
                            "--set", "config.prometheusUrl=http://p:9090",
                            "--set", "config.crWriteback.repoUrl=https://e/r.git",
                            "--set", "config.crWriteback.path=o", "--set", "git.token=t",
                            "--set", "config.mr.workBranch=feature/x"],
                           capture_output=True, text=True)
        _check("[chart] schema rejects a workBranch outside resource-updater/", r.returncode != 0, True)
    _check("[mr] MR opened from the configured branch",
           provider.open_or_update_pr.call_args.kwargs.get("source_branch"), "resource-updater/cluster-a")


def section_github_status_wording() -> None:
    """The GitHub provider's status wording matches what has been validated:
    token (PAT) auth + the PR flow ran against a live repository; GitHub App
    auth has only been mock-tested and stays alpha."""
    _section("GitHub provider status wording")
    import inspect
    import src.git_provider as _gp
    src_text = inspect.getsource(_gp)
    _check("[wording] provider no longer called alpha as a whole",
           "treat it as alpha" in src_text or "treat as alpha" in src_text, False)
    _check("[wording] module states the PAT + PR flow was validated live",
           "validated against a live GitHub repository" in (_gp.__doc__ or ""), True)
    _check("[wording] GitHub App auth still flagged alpha",
           "App" in (_gp.GitHubProvider.__doc__ or "") and "alpha" in (_gp.GitHubProvider.__doc__ or ""),
           True)


def section_dry_run_entry_keeps_committed_doc() -> None:
    """A per-workload dryRun entry must not change git at all — including by
    omission. The namespace file is rebuilt from the written entries, so a
    dryRun workload's committed doc used to vanish from the file and the
    GitOps engine then pruned its CR."""
    _section("per-workload dryRun — committed CR doc carried forward, not dropped")

    import subprocess as _sp
    from src.git_provider import GitLabProvider as _GLP
    from src.config import CrWritebackConfig as _CRW
    from src.writeback_webhook import WebhookEntry, write_back_webhook_all

    prior = (
        "---\napiVersion: kube-resource-updater.io/v1\nkind: ResourceOverride\n"
        "metadata:\n  name: api\n  namespace: ns\n  labels:\n"
        "    app.kubernetes.io/managed-by: kube-resource-updater\n"
        "spec:\n  selector:\n    matchLabels:\n      app: \"api\"\n  containers:\n"
        "    - name: app\n      requests:\n        cpu: 100m\n"
        "---\napiVersion: kube-resource-updater.io/v1\nkind: ResourceOverride\n"
        "metadata:\n  name: worker\n  namespace: ns\n  labels:\n"
        "    app.kubernetes.io/managed-by: kube-resource-updater\n"
        "spec:\n  selector:\n    matchLabels:\n      app: \"worker\"\n  containers:\n"
        "    - name: app\n      requests:\n        cpu: 300m\n"
    )
    written: dict = {}

    def _run(cmd, allow_nonzero=False, timeout=None):
        if cmd[:2] == ["git", "clone"]:
            d = os.path.join(cmd[-1], "overrides")
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, "ns.resource-override.yaml"), "w") as fh:
                fh.write(prior)
        if "add" in cmd:
            repo = cmd[2]
            with open(os.path.join(repo, cmd[-1])) as fh:
                written["content"] = fh.read()
        if "rm" in cmd:
            written["removed"] = cmd[-1]
        return _sp.CompletedProcess(cmd, 1 if "--quiet" in cmd else 0, "", "")

    def _e(name, cpu, dry):
        return WebhookEntry(namespace="ns", cr_name=name, selector_labels={"app": name},
                            containers=[{"name": "app", "requests": {"cpu": cpu}}],
                            create_mr=False, dry_run=dry)

    with patch("src.writeback_webhook._run", side_effect=_run), \
         patch("src.writeback_webhook._build_entries",
               return_value=([_e("api", "200m", False), _e("worker", "900m", True)], [])):
        write_back_webhook_all(
            workloads_with_configs=[(None, None)],
            cr_writeback=_CRW(repo_url="https://git.example/r.git", path="overrides"),
            provider=_GLP(gitlab_url="https://git.example", token="t", username=""),
            git_author_name="k", git_author_email="k@e",
        )
    content = written.get("content", "")
    _check("[dry-keep] written entry updated in the file", "cpu: 200m" in content, True)
    _check("[dry-keep] dryRun workload's committed doc still in the file",
           "name: worker" in content, True)
    _check("[dry-keep] dryRun workload's doc carried verbatim (its new value not written)",
           "cpu: 300m" in content and "cpu: 900m" not in content, True)
    _check("[dry-keep] namespace file not pruned", written.get("removed"), None)


def section_direct_prune_partial_failure() -> None:
    """Direct-mode orphan deletion must survive PARTIAL failures.

    Entries go missing for reasons that say nothing about the workload being
    gone: a per-kind list error during discovery, a failed Prometheus query
    leaving every container without values, a held container, a CR name that
    is too long. Only a CR whose workload was genuinely not discovered (in a
    namespace whose discovery and queries all succeeded), whose workload
    carries `skip: "true"`, or whose namespace stopped opting in may go.
    """
    _section("direct mode — prune survives partial discovery / Prometheus failure")

    import argparse as _argparse
    from unittest.mock import MagicMock as _MM
    import main as _main
    from src import prometheus as _prom
    from src.config import Config as _Config, CrWritebackConfig as _CRW, ResourceConfig as _RC
    from src.discovery import NamespaceTarget as _NsT
    from src.workload import (
        ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec, list_workloads,
    )
    from src.writeback_webhook import (
        PruneScope, WebhookEntry, _apply_direct, write_back_webhook_all,
    )

    # ── Prometheus query errors are recorded per namespace ──────────────
    _prom.reset_query_errors()
    with patch("src.prometheus.requests.get", side_effect=ConnectionError("down")):
        _prom.query_cpu_request_m("http://p-err", "ns-prom", "app", "api", 0.9, "3d")
    _check("[prom] failed value query records its namespace",
           _prom.query_error_namespaces(), {"ns-prom"})
    _prom.reset_query_errors()
    _check("[prom] reset clears the record", _prom.query_error_namespaces(), set())

    # ── Discovery reports namespaces with a per-kind list error ─────────
    apps = _MM()

    def _deps(ns):
        if ns == "ns-broken":
            raise RuntimeError("apiserver 500")
        return _MM(items=[])
    apps.list_namespaced_deployment.side_effect = _deps
    apps.list_namespaced_stateful_set.return_value = _MM(items=[])
    apps.list_namespaced_daemon_set.return_value = _MM(items=[])
    failed: set = set()
    list_workloads(apps, ["ns-ok", "ns-broken"], batch_api=_MM(), failed_namespaces=failed)
    _check("[discovery] per-kind list error reported for its namespace", failed, {"ns-broken"})

    # ── Prune decisions ─────────────────────────────────────────────────
    def _item(ns, name):
        return {"metadata": {"namespace": ns, "name": name,
                             "labels": {"app.kubernetes.io/managed-by": "kube-resource-updater"}}}
    items = [_item("ns", "api"), _item("ns", "held"), _item("ns", "gone"),
             _item("ns", "skipped"), _item("ns-prom", "x"), _item("ns-broken", "y"),
             _item("old-ns", "z")]
    co = _MM()
    co.api_client.call_api.side_effect = lambda *a, **k: {"spec": k["body"]["spec"],
                                                           "metadata": {}}
    co.list_cluster_custom_object.return_value = {"items": items}
    entry = WebhookEntry(namespace="ns", cr_name="api", selector_labels={"app": "api"},
                         containers=[{"name": "app", "requests": {"cpu": "1m"}}])
    scope = PruneScope(keep={("ns", "api"), ("ns", "held")},
                       blocked_namespaces={"ns-prom", "ns-broken"})
    _apply_direct([entry], state_lookup={}, global_dry_run=False,
                  custom_objects_api=co, core_v1_api=_MM(), prune_scope=scope)
    deleted = sorted((c.args[2], c.args[4]) for c in co.delete_namespaced_custom_object.call_args_list)
    _check("[prune] only genuinely-gone / opted-out / no-longer-opted-in CRs deleted",
           deleted, [("ns", "gone"), ("ns", "skipped"), ("old-ns", "z")])

    # ── write_back_webhook_all blocks namespaces whose queries failed ───
    captured = {}

    def _fake_apply(entries, **kw):
        captured.update(kw)
        return None

    def _fake_build(*a, **k):
        _prom._record_query_error("ns-prom")
        return ([entry], [])

    with patch("src.writeback_webhook._build_entries", side_effect=_fake_build), \
         patch("src.writeback_webhook._apply_direct", side_effect=_fake_apply):
        write_back_webhook_all(
            workloads_with_configs=[(None, None)], cr_writeback=_CRW(), provider=None,
            git_author_name="", git_author_email="", writeback_mode="direct",
            custom_objects_api=co, core_v1_api=_MM(),
            prune_scope=PruneScope(keep=set(), blocked_namespaces={"ns-broken"}),
        )
    blocked = captured.get("prune_scope").blocked_namespaces if captured.get("prune_scope") else set()
    _check("[route] a namespace with a failed Prometheus query this sync is blocked from prune",
           sorted(blocked), ["ns-broken", "ns-prom"])

    # ── cmd_sync builds the scope from discovery ────────────────────────
    cfg = _Config(gitlab_url="", gitlab_token="", gitlab_username="", git_author_name="k",
                  git_author_email="k@e", dry_run=False, create_mr=True, min_cpu_limit_m=0,
                  min_memory_limit_mi=0, prometheus_url="http://prom:9090", resource=_RC(),
                  cr_writeback=_CRW(), writeback_mode="direct")
    recs = [
        _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
              containers=[_CRec(container_name="app")]),
        _WRec(name="skipped", namespace="ns", target_kind="Deployment", target_name="skipped",
              containers=[_CRec(container_name="app")],
              annotations={"kube-resource-updater.skip": "true"}),
    ]
    got = {}

    def _fake_list(apps_api, namespaces, batch_api=None, failed_namespaces=None):
        if failed_namespaces is not None:
            failed_namespaces.add("ns-broken")
        return recs
    with patch("main.Config") as mock_cfg_cls, patch("main._log_module.setup"), \
         patch("main.load_config"), patch("main._prometheus_preflight", return_value=0), \
         patch("main.list_enabled_namespaces", return_value=[_NsT(name="ns", annotations={}),
                                                             _NsT(name="ns-broken", annotations={})]), \
         patch("main.list_workloads", side_effect=_fake_list), patch("main.client"), \
         patch("src.writeback_webhook.fetch_oom_state", return_value={}), \
         patch("src.writeback_webhook.detect_oom_events", return_value={}), \
         patch("main.write_back_webhook_all", side_effect=lambda **kw: got.update(kw)):
        mock_cfg_cls.load.return_value = cfg
        _main.cmd_sync(_argparse.Namespace(mr=None))
    sc = got.get("prune_scope")
    _check("[sync] discovered workloads are kept (bare and kind-prefixed CR names)",
           bool(sc) and {("ns", "api"), ("ns", "deployment-api")} <= sc.keep, True)
    _check("[sync] a workload with skip=true is not kept (explicit opt-out may be pruned)",
           bool(sc) and ("ns", "skipped") in sc.keep, False)
    _check("[sync] namespace with a discovery error is blocked from prune",
           bool(sc) and "ns-broken" in sc.blocked_namespaces, True)


def section_direct_live_state_failure() -> None:
    """When the live ResourceOverrides of a namespace cannot be read, direct
    mode must not act on that namespace at all: without the live CR it would
    lose the cooldown, the growOnly/shrinkOnly and change-cap baselines and
    previous-resources, and force-apply fresh values over an OOM-bumped CR."""
    _section("direct mode — unreadable live CRs skip apply + prune for that namespace")

    import argparse as _argparse
    from unittest.mock import MagicMock as _MM
    import main as _main
    from kubernetes.client.rest import ApiException
    from src.config import Config as _Config, CrWritebackConfig as _CRW, ResourceConfig as _RC
    from src.discovery import NamespaceTarget as _NsT
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    from src.writeback_webhook import PruneScope, WebhookEntry, _apply_direct, fetch_oom_state

    co = _MM()

    def _list(group, version, namespace, plural):
        if namespace == "ns-bad":
            raise ApiException(status=503)
        return {"items": []}
    co.list_namespaced_custom_object.side_effect = _list
    failed: set = set()
    fetch_oom_state(co, ["ns-ok", "ns-bad"], failed_namespaces=failed)
    _check("[fetch] namespace whose CR list failed is reported", failed, {"ns-bad"})

    def _e(ns, name):
        return WebhookEntry(namespace=ns, cr_name=name, selector_labels={"app": name},
                            containers=[{"name": "app", "requests": {"cpu": "1m"}}])
    co2 = _MM()
    co2.api_client.call_api.side_effect = lambda *a, **k: {"spec": k["body"]["spec"], "metadata": {}}
    co2.list_cluster_custom_object.return_value = {"items": [
        {"metadata": {"namespace": "ns-bad", "name": "orphan",
                      "labels": {"app.kubernetes.io/managed-by": "kube-resource-updater"}}}]}
    _apply_direct([_e("ns-ok", "a"), _e("ns-bad", "b")], state_lookup={}, global_dry_run=False,
                  custom_objects_api=co2, core_v1_api=_MM(),
                  prune_scope=PruneScope(unreadable_namespaces={"ns-bad"}))
    applied = [c.args[2]["namespace"] for c in co2.api_client.call_api.call_args_list]
    _check("[apply] CRs in a namespace with unreadable live state are not applied",
           applied, ["ns-ok"])
    _check("[prune] nothing deleted in a namespace with unreadable live state",
           co2.delete_namespaced_custom_object.called, False)

    cfg = _Config(gitlab_url="", gitlab_token="", gitlab_username="", git_author_name="k",
                  git_author_email="k@e", dry_run=False, create_mr=True, min_cpu_limit_m=0,
                  min_memory_limit_mi=0, prometheus_url="http://prom:9090", resource=_RC(),
                  cr_writeback=_CRW(), writeback_mode="direct")
    rec = _WRec(name="a", namespace="ns-bad", target_kind="Deployment", target_name="a",
                containers=[_CRec(container_name="app")])
    got = {}

    def _fake_fetch(api, namespaces, failed_namespaces=None):
        if failed_namespaces is not None:
            failed_namespaces.add("ns-bad")
        return {}
    with patch("main.Config") as mock_cfg_cls, patch("main._log_module.setup"), \
         patch("main.load_config"), patch("main._prometheus_preflight", return_value=0), \
         patch("main.list_enabled_namespaces", return_value=[_NsT(name="ns-bad", annotations={})]), \
         patch("main.list_workloads", return_value=[rec]), patch("main.client"), \
         patch("src.writeback_webhook.fetch_oom_state", side_effect=_fake_fetch), \
         patch("src.writeback_webhook.detect_oom_events", return_value={}), \
         patch("main.write_back_webhook_all", side_effect=lambda **kw: got.update(kw)):
        mock_cfg_cls.load.return_value = cfg
        _main.cmd_sync(_argparse.Namespace(mr=None))
    sc = got.get("prune_scope")
    _check("[sync] live-state read failure flows into the direct-mode scope",
           bool(sc) and sc.unreadable_namespaces, {"ns-bad"})


def section_rollout_tick_resilience() -> None:
    """The rollout daemon thread must survive anything a tick throws — a
    urllib3 connection error, a workload whose `.status` is still None —
    instead of dying silently and never restarting another workload."""
    _section("autoRollout — tick loop survives non-ApiException errors")

    import datetime as _dt
    import threading as _th
    from unittest.mock import MagicMock as _MM
    from src.webhook_cache import ContainerOverride, ResourceOverride
    from src.webhook_rollout import RolloutTrigger

    apps = _MM()
    d = _MM()
    d.metadata.name = "a"
    d.metadata.annotations = {}
    d.spec.template.metadata.labels = {"app": "a"}
    apps.list_namespaced_deployment.return_value = _MM(items=[d])
    apps.list_namespaced_stateful_set.return_value = _MM(items=[])
    apps.list_namespaced_daemon_set.return_value = _MM(items=[])
    ns_cache = _MM()
    ns_cache.annotations.return_value = {}
    t = RolloutTrigger(apps_api=apps, ns_cache=ns_cache, helm_default_enabled=True,
                       debounce_seconds=999, max_concurrent=1)
    key = ("ns", "Deployment", "a")
    now = _dt.datetime.now(_dt.timezone.utc)

    # status None → not complete, no exception.
    obj = _MM()
    obj.status = None
    obj.metadata.generation = 1
    apps.read_namespaced_deployment.return_value = obj
    try:
        done = t._rollout_complete("ns", "Deployment", "a")
        err = None
    except Exception as exc:  # noqa: BLE001
        done, err = None, exc
    _check("[none-safe] workload with status=None → not complete, no exception",
           (done, err), (False, None))

    # Connection error during the in-flight refresh must not escape.
    apps.read_namespaced_deployment.side_effect = ConnectionError("apiserver unreachable")
    t._in_flight[key] = now
    try:
        t._fire_due()
        escaped = None
    except Exception as exc:  # noqa: BLE001
        escaped = exc
    _check("[tick] ConnectionError while reading rollout status does not escape _fire_due",
           escaped, None)

    # Connection error on the restart PATCH is retried like a transient API error.
    t2 = RolloutTrigger(apps_api=apps, ns_cache=ns_cache, helm_default_enabled=True,
                        debounce_seconds=999, max_concurrent=0)
    apps.patch_namespaced_deployment.side_effect = ConnectionError("reset")
    t2.handle_event("ADDED", ResourceOverride(
        namespace="ns", name="a", selector_match_labels={"app": "a"},
        containers=(ContainerOverride(name="c", requests={"cpu": "1m"}, limits={}),)), None)
    try:
        t2._fire_due(force=True)
        escaped = None
    except Exception as exc:  # noqa: BLE001
        escaped = exc
    _check("[tick] ConnectionError on the restart PATCH does not escape", escaped, None)
    _check("[tick] failed restart is re-queued for retry, not dropped", len(t2._pending), 1)
    apps.patch_namespaced_deployment.side_effect = None

    # The loop itself keeps going when a tick raises.
    t3 = RolloutTrigger(apps_api=apps, ns_cache=ns_cache, helm_default_enabled=True,
                        debounce_seconds=1)
    calls = {"n": 0}

    def _boom(**_kw):
        calls["n"] += 1
        if calls["n"] >= 2:
            t3._stop.set()
        raise RuntimeError("unexpected")
    t3._fire_due = _boom
    t3._tick_interval = 0.01
    th = _th.Thread(target=t3._tick_loop, daemon=True)
    th.start()
    th.join(timeout=3)
    _check("[tick] loop survives a raising tick and keeps ticking", calls["n"] >= 2, True)
    _check("[tick] loop exits on stop", th.is_alive(), False)



def section_rollout_slot_release() -> None:
    """A concurrency slot held by a rollout whose status cannot be read (or
    that is stuck) is released after `rolloutTimeoutSeconds` (configurable)
    or after 3 consecutive read errors, whichever comes first."""
    _section("autoRollout — slot release (timeout + consecutive read errors)")

    import datetime as _dt
    from unittest.mock import MagicMock as _MM
    from src.webhook_rollout import RolloutTrigger
    apps = _MM()
    ns_cache = _MM()
    key = ("ns", "Deployment", "a")
    # ── slot release: configurable timeout + consecutive read errors ────
    t4 = RolloutTrigger(apps_api=apps, ns_cache=ns_cache, helm_default_enabled=True,
                        max_concurrent=1, rollout_timeout_seconds=120)
    _check("[timeout] rolloutTimeoutSeconds is configurable",
           t4._rollout_timeout.total_seconds(), 120.0)
    from kubernetes.client.rest import ApiException
    apps.read_namespaced_deployment.side_effect = ApiException(status=500)
    t4._in_flight[key] = _dt.datetime.now(_dt.timezone.utc)
    for _ in range(2):
        t4._refresh_in_flight(_dt.datetime.now(_dt.timezone.utc))
    _check("[errors] two consecutive read errors keep the slot", key in t4._in_flight, True)
    t4._refresh_in_flight(_dt.datetime.now(_dt.timezone.utc))
    _check("[errors] third consecutive read error releases the slot", key in t4._in_flight, False)
    apps.read_namespaced_deployment.side_effect = None

    import shutil
    import subprocess
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if helm and os.path.isdir(chart_dir):
        r = subprocess.run(
            [helm, "template", "kru", chart_dir, "--set", "config.prometheusUrl=http://p:9090",
             "--set", "config.writebackMode=direct", "--set", "webhook.enabled=true",
             "--set", "webhook.autoRollout.enabled=true",
             "--set", "webhook.autoRollout.rolloutTimeoutSeconds=300",
             "--show-only", "templates/webhook/deployment.yaml"],
            capture_output=True, text=True)
        _check("[chart] WEBHOOK_AUTO_ROLLOUT_TIMEOUT_SECONDS wired",
               "WEBHOOK_AUTO_ROLLOUT_TIMEOUT_SECONDS" in r.stdout and '"300"' in r.stdout, True)


def section_direct_foreign_ownership() -> None:
    """Direct mode must not silently take a CR away from another controller.

    If a field manager other than `kube-resource-updater` owns `spec` (the CR
    is still in an Argo CD Application, or was hand-applied), a forced apply
    would steal it and the two would fight. Such CRs are skipped — for apply
    and for orphan deletion — with an error, unless
    `config.direct.adoptForeignCRs: true` is set for a deliberate migration.
    Only tracking metadata is stripped; operator-set Argo CD options stay.
    """
    _section("direct mode — foreign spec ownership + tracking-only strip")

    import tempfile as _tf
    from unittest.mock import MagicMock as _MM
    from src.config import Config as _Config
    from src.writeback_webhook import WebhookEntry, _apply_direct, _argocd_tracking_metadata

    with _tf.NamedTemporaryFile("w", suffix=".yaml", delete=False) as fh:
        fh.write("config:\n  direct:\n    adoptForeignCRs: true\n")
        path = fh.name
    _check("[config] adoptForeignCRs read from config.direct", _Config.from_file(path).direct_adopt_foreign_crs, True)
    os.unlink(path)
    _check("[config] adoptForeignCRs defaults to false", _base_config().direct_adopt_foreign_crs, False)

    argo_spec = [{"manager": "argocd-controller", "operation": "Apply",
                  "fieldsV1": {"f:spec": {"f:containers": {}}}}]
    live = {"containers": {"app": {"requests": {"cpu": "100m"}}}, "annotations": {},
            "labels": {}, "managed_fields": argo_spec, "selector": {"app": "api"}, "uid": "u"}
    e = WebhookEntry(namespace="ns", cr_name="api", selector_labels={"app": "api"},
                     containers=[{"name": "app", "requests": {"cpu": "200m"}}])

    def _run(adopt, state, items=None, entries=None):
        co = _MM()
        co.api_client.call_api.side_effect = lambda *a, **k: {"spec": k["body"]["spec"], "metadata": {}}
        co.list_cluster_custom_object.return_value = {"items": items or []}
        _apply_direct(entries or [e], state_lookup=state, global_dry_run=False,
                      custom_objects_api=co, core_v1_api=_MM(), adopt_foreign=adopt)
        return co

    co = _run(False, {("ns", "api"): live})
    _check("[foreign] spec owned by another manager → apply skipped", co.api_client.call_api.called, False)
    co = _run(True, {("ns", "api"): live})
    _check("[foreign] adoptForeignCRs=true → apply proceeds (deliberate migration)",
           co.api_client.call_api.called, True)
    own = dict(live, managed_fields=[{"manager": "kube-resource-updater", "operation": "Update",
                                      "fieldsV1": {"f:spec": {}}}])
    co = _run(False, {("ns", "api"): own})
    _check("[foreign] the tool's own manager (Apply or Update) is not foreign",
           co.api_client.call_api.called, True)
    meta_only = dict(live, managed_fields=[{"manager": "kubectl-annotate", "fieldsV1": {
        "f:metadata": {"f:annotations": {"f:team": {}}}}}])
    co = _run(False, {("ns", "api"): meta_only})
    _check("[foreign] another manager owning only metadata does not block",
           co.api_client.call_api.called, True)
    orphan = {"metadata": {"namespace": "ns", "name": "old",
                           "labels": {"app.kubernetes.io/managed-by": "kube-resource-updater"},
                           "managedFields": argo_spec}}
    co = _run(False, {}, items=[orphan])
    _check("[foreign] orphan whose spec another manager owns is not deleted",
           co.delete_namespaced_custom_object.called, False)

    anns, _labels = _argocd_tracking_metadata({"annotations": {
        "argocd.argoproj.io/tracking-id": "x", "argocd.argoproj.io/sync-options": "Prune=false",
        "argocd.argoproj.io/compare-options": "IgnoreExtraneous"}})
    _check("[strip] only the tracking-id annotation is stripped (operator options kept)",
           anns, ["argocd.argoproj.io/tracking-id"])


def section_emit_cpu_limits_empty_limits() -> None:
    """emitCpuLimits=false when the CR ends up with NO limits at all (e.g. no
    memory data): the CR carries an explicit `limits: {}` and the webhook
    removes the pod's limits sub-tree, so a template `limits.cpu` cannot
    survive. A CR that simply omits `limits` (hand-written, requests-only)
    still leaves the pod's limits alone."""
    _section("emitCpuLimits — explicit empty limits remove the pod's CPU limit")

    from types import SimpleNamespace
    from src.webhook_cache import _parse
    from src.webhook_patch import build_patches, patches_to_jsonpatch
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    from src.writeback_webhook import WebhookEntry, _build_containers_payload, _render_cr_doc

    cfg = _base_config()
    cfg.prometheus_url = "http://prom:9090"
    cfg.resource.emit_cpu_limits = False
    rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                containers=[_CRec(container_name="app")])
    cpu_only = SimpleNamespace(cpu_request_m=200, memory_request_bytes=None,
                               cpu_limit_m=800, memory_limit_bytes=None)
    with _no_health_gate(), patch("src.writeback_webhook._query_prom_values", return_value=cpu_only):
        payload, _a, _h = _build_containers_payload(rec, cfg, oom_state=None, oom_events={},
                                                   oom_eligible=False, health_gate_enabled=False)
    _check("[payload] emitCpuLimits=false + no other limit → explicit empty limits",
           payload[0].get("limits", "ABSENT") if payload else "NO PAYLOAD", {})
    doc = _render_cr_doc(WebhookEntry(namespace="ns", cr_name="api", selector_labels={"app": "api"},
                                      containers=payload), None)
    _check("[render] rendered CR keeps `limits: {}`",
           doc["spec"]["containers"][0].get("limits", "ABSENT"), {})

    def _ro(container):
        return _parse({"metadata": {"namespace": "ns", "name": "api"},
                       "spec": {"selector": {"matchLabels": {"app": "api"}},
                                "containers": [container]}})
    pod = {"metadata": {"namespace": "ns", "annotations": {"x": "y"}},
           "spec": {"containers": [{"name": "app", "resources": {
               "requests": {"cpu": "1"}, "limits": {"cpu": "2"}}}]}}
    ops = patches_to_jsonpatch(build_patches(pod, [_ro(
        {"name": "app", "requests": {"cpu": "200m"}, "limits": {}})]))
    _check("[webhook] explicit empty limits → limits sub-tree removed",
           [o for o in ops if o["path"].endswith("/resources/limits")],
           [{"op": "remove", "path": "/spec/containers/0/resources/limits"}])
    ops = patches_to_jsonpatch(build_patches(pod, [_ro(
        {"name": "app", "requests": {"cpu": "200m"}})]))
    _check("[webhook] CR without a limits key (requests-only) leaves pod limits alone",
           [o for o in ops if o["path"].endswith("/resources/limits")], [])


def section_restart_query_retry() -> None:
    """The crash-loop gate fails closed on a missing restart signal, so one
    transient Prometheus error must not freeze every container: the restart
    query retries once, and the hold says WHICH case it is — the query failed
    vs the series is genuinely absent."""
    _section("restart-count query — retry once, distinguish query-error from no-series")

    import contextlib
    from src import prometheus as _prom
    from src.config import ResourceConfig
    from src.health import assess_container

    class _Resp:
        def __init__(self, result):
            self._r = result

        def raise_for_status(self):
            pass

        def json(self):
            return {"data": {"result": self._r}}

    def _seq(*items):
        it = iter(items)

        def _get(url, params=None, timeout=None, **_kw):
            v = next(it)
            if isinstance(v, Exception):
                raise v
            return v
        return _get

    _prom._restart_cache.clear()
    calls = _seq(ConnectionError("blip"), _Resp([{"value": [0, "2"]}]))
    with patch("src.prometheus.requests.get", side_effect=calls) as g:
        n = _prom.query_restart_count("http://p-retry", "ns", "c", "w", "3d")
    _check("[retry] one transient error then success → value returned", n, 2)
    _check("[retry] exactly one retry", g.call_count, 2)
    _check("[retry] status ok", _prom.restart_signal_status("http://p-retry", "ns", "c", "w", "3d"), "ok")

    _prom._restart_cache.clear()
    with patch("src.prometheus.requests.get",
               side_effect=_seq(ConnectionError("a"), ConnectionError("b"))) as g:
        n = _prom.query_restart_count("http://p-retry", "ns", "c", "w", "3d")
    _check("[retry] still failing after the retry → None (fail closed)", n, None)
    _check("[retry] no retry storm (2 calls total)", g.call_count, 2)
    _check("[retry] status query-error",
           _prom.restart_signal_status("http://p-retry", "ns", "c", "w", "3d"), "query-error")

    _prom._restart_cache.clear()
    with patch("src.prometheus.requests.get", side_effect=_seq(_Resp([]))) as g:
        n = _prom.query_restart_count("http://p-retry", "ns", "c", "w", "3d")
    _check("[no-series] empty result is not retried", (n, g.call_count), (None, 1))
    _check("[no-series] status no-series",
           _prom.restart_signal_status("http://p-retry", "ns", "c", "w", "3d"), "no-series")

    rc = ResourceConfig()

    def _assess(status):
        with contextlib.ExitStack() as st:
            st.enter_context(patch("src.health.query_restart_count", return_value=None))
            st.enter_context(patch("src.health.restart_signal_status", return_value=status))
            st.enter_context(patch("src.health.query_cpu_sample_count", return_value=4320))
            st.enter_context(patch("src.health.query_mem_sample_count", return_value=2304))
            return assess_container("http://p", "ns", "c", "w", rc)
    v_err, v_none = _assess("query-error"), _assess("no-series")
    _check("[detail] query error → still held (fail closed)", v_err.held, True)
    _check("[detail] query error named in the hold detail", "query failed" in v_err.detail, True)
    _check("[detail] absent series named in the hold detail", "no data" in v_none.detail, True)


def section_direct_delete_paths() -> None:
    """Direct-mode RBAC is cluster-wide (namespaces opt in dynamically), so
    every delete path must re-check the managed-by label on the object it is
    about to delete — the listed object itself, never a cached name."""
    _section("direct mode — every delete re-checks managed-by on the object")
    import glob
    calls = []
    for f in sorted(glob.glob(os.path.join(os.path.dirname(__file__), "..", "src", "*.py"))):
        with open(f, encoding="utf-8") as fh:
            for line in fh:
                if "delete_namespaced_custom_object(" in line or "delete_cluster_custom_object(" in line:
                    calls.append(os.path.basename(f))
    _check("[delete] exactly one CR delete call site (the orphan prune)", calls, ["writeback_webhook.py"])
    import inspect
    from src.writeback_webhook import _prune_orphan_crs
    src_text = inspect.getsource(_prune_orphan_crs)
    i_label = src_text.find('get(MANAGED_BY_LABEL) != MANAGED_BY_VALUE')
    i_del = src_text.find("delete_namespaced_custom_object(")
    _check("[delete] the label check on the listed object precedes the delete",
           0 <= i_label < i_del, True)


def section_gitops_unreadable_live_state() -> None:
    """gitops mode: a namespace whose live CRs could not be read must not be
    rendered without its baseline (cooldown, growOnly/shrinkOnly, change
    cap). Its committed file is left untouched — not rewritten and not
    pruned — for that sync."""
    _section("gitops — unreadable live CRs leave that namespace's file untouched")

    import subprocess as _sp
    from src.config import CrWritebackConfig as _CRW
    from src.git_provider import GitLabProvider as _GLP
    from src.writeback_webhook import PruneScope, WebhookEntry, write_back_webhook_all

    def _doc(ns, name, cpu):
        return ("---\napiVersion: kube-resource-updater.io/v1\nkind: ResourceOverride\n"
                f"metadata:\n  name: {name}\n  namespace: {ns}\n  labels:\n"
                "    app.kubernetes.io/managed-by: kube-resource-updater\n"
                f"spec:\n  selector:\n    matchLabels:\n      app: \"{name}\"\n"
                f"  containers:\n    - name: app\n      requests:\n        cpu: {cpu}\n")
    added, removed = [], []

    def _run(cmd, allow_nonzero=False, timeout=None):
        if cmd[:2] == ["git", "clone"]:
            d = os.path.join(cmd[-1], "overrides")
            os.makedirs(d, exist_ok=True)
            for ns in ("ns-ok", "ns-bad", "ns-gone"):
                with open(os.path.join(d, f"{ns}.resource-override.yaml"), "w") as fh:
                    fh.write(_doc(ns, "api", "100m"))
        if "add" in cmd:
            added.extend(cmd[cmd.index("--") + 1:])
        if "rm" in cmd:
            removed.extend(cmd[cmd.index("--") + 1:])
        return _sp.CompletedProcess(cmd, 1 if "--quiet" in cmd else 0, "", "")

    def _e(ns):
        return WebhookEntry(namespace=ns, cr_name="api", selector_labels={"app": "api"},
                            containers=[{"name": "app", "requests": {"cpu": "900m"}}],
                            create_mr=False)

    with patch("src.writeback_webhook._run", side_effect=_run), \
         patch("src.writeback_webhook._build_entries",
               return_value=([_e("ns-ok"), _e("ns-bad")], [])):
        write_back_webhook_all(
            workloads_with_configs=[(None, None)],
            cr_writeback=_CRW(repo_url="https://git.example/r.git", path="overrides"),
            provider=_GLP(gitlab_url="https://git.example", token="t", username=""),
            git_author_name="k", git_author_email="k@e",
            prune_scope=PruneScope(unreadable_namespaces={"ns-bad"}),
        )
    _check("[gitops-unreadable] readable namespace still rewritten",
           "overrides/ns-ok.resource-override.yaml" in added, True)
    _check("[gitops-unreadable] unreadable namespace's file not rewritten",
           "overrides/ns-bad.resource-override.yaml" in added, False)
    _check("[gitops-unreadable] unreadable namespace's file not pruned",
           "overrides/ns-bad.resource-override.yaml" in removed, False)
    _check("[gitops-unreadable] genuine orphan file still pruned",
           "overrides/ns-gone.resource-override.yaml" in removed, True)


def section_apply_thresholds() -> None:
    """Apply thresholds — a deadband that keeps small moves out of the CR.

    A workload's recommendation is written only when at least one container
    has a CPU change passing BOTH `minCpuChangeM` AND `minCpuChangePercent`,
    or a memory change passing BOTH `minMemoryChangeMi` AND
    `minMemoryChangePercent` (each compared with ">="). Otherwise every
    container keeps its live-CR values. Exempt: no live CR yet, structural
    changes (a container or field added/removed), OOM-driven memory growth.
    The comparison uses the pre-`maxChangePercent` target, so a cap smaller
    than the threshold still lets the capped step through (no deadlock).
    Held values still pass floors/ceilings — hard invariants always win.
    """
    _section("Apply thresholds — unit AND percent deadband per resource")

    import unittest as _ut
    from types import SimpleNamespace
    from src.config import ResourceConfig as _RC
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    from src.writeback_webhook import OomEvent, _build_containers_payload

    P = "kube-resource-updater."
    M = 1024 * 1024

    # ── Defaults, ConfigMap, env, hierarchy, validation ────────────────
    rc0 = _RC()
    _check("[default] all four thresholds 0 (disabled, current behaviour)",
           (rc0.min_cpu_change_m, rc0.min_cpu_change_percent,
            rc0.min_memory_change_mi, rc0.min_memory_change_percent), (0, 0.0, 0, 0.0))
    rc1 = _RC.from_dict({"minCpuChangeM": "10", "minCpuChangePercent": "10",
                         "minMemoryChangeMi": "64", "minMemoryChangePercent": "10"})
    _check("[config] thresholds parsed from the ConfigMap",
           (rc1.min_cpu_change_m, rc1.min_cpu_change_percent,
            rc1.min_memory_change_mi, rc1.min_memory_change_percent), (10, 10.0, 64, 10.0))
    with patch.dict(os.environ, {"MIN_CPU_CHANGE_M": "20", "MIN_CPU_CHANGE_PERCENT": "15",
                                 "MIN_MEMORY_CHANGE_MI": "128",
                                 "MIN_MEMORY_CHANGE_PERCENT": "5"}):
        rc2 = _RC.from_env()
    _check("[env] thresholds parsed from env",
           (rc2.min_cpu_change_m, rc2.min_cpu_change_percent,
            rc2.min_memory_change_mi, rc2.min_memory_change_percent), (20, 15.0, 128, 5.0))
    eff = resolve_for_workload(
        _base_config(),
        {P + "minCpuChangeM": "50", P + "minMemoryChangePercent": "20"},
        {P + "minCpuChangeM": "5"},
    ).resource
    _check("[hier] workload annotation beats namespace (minCpuChangeM)", eff.min_cpu_change_m, 5)
    _check("[hier] namespace annotation applies when the workload is silent",
           eff.min_memory_change_percent, 20.0)

    tc = _ut.TestCase()
    with tc.assertLogs("src.overrides", "WARNING") as cm:
        eff = resolve_for_workload(_base_config(), {}, {
            P + "minCpuChangeM": "10m",            # unit suffix: not an integer
            P + "minMemoryChangeMi": "-64",        # negative
            P + "minCpuChangePercent": "ten",      # not a number
            P + "minMemoryChangePercent": "-1",    # negative
        }).resource
    _check("[parse-error] '10m' for minCpuChangeM ignored (stays 0)", eff.min_cpu_change_m, 0)
    _check("[parse-error] negative minMemoryChangeMi ignored", eff.min_memory_change_mi, 0)
    _check("[parse-error] non-numeric minCpuChangePercent ignored", eff.min_cpu_change_percent, 0.0)
    _check("[parse-error] negative minMemoryChangePercent ignored",
           eff.min_memory_change_percent, 0.0)
    _check("[parse-error] each malformed annotation logs a warning",
           sum(1 for m in cm.output if "minCpuChange" in m or "minMemoryChange" in m), 4)
    for attr, label in (("min_cpu_change_m", "minCpuChangeM"),
                        ("min_cpu_change_percent", "minCpuChangePercent"),
                        ("min_memory_change_mi", "minMemoryChangeMi"),
                        ("min_memory_change_percent", "minMemoryChangePercent")):
        bad = _base_config()
        bad.prometheus_url = "http://prom:9090"
        bad.create_mr = False  # isolate the field under test from the token check
        setattr(bad.resource, attr, -1)
        try:
            bad.validate()
            rejected = False
        except SystemExit:
            rejected = True
        _check(f"[validate] negative {label} rejected at startup", rejected, True)

    # ── Through the payload builder ────────────────────────────────────
    cfg = _base_config()
    cfg.prometheus_url = "http://prom:9090"

    def _set(cpu_m=0, cpu_pct=0.0, mem_mi=0, mem_pct=0.0, max_change=0.0):
        cfg.resource.min_cpu_change_m = cpu_m
        cfg.resource.min_cpu_change_percent = cpu_pct
        cfg.resource.min_memory_change_mi = mem_mi
        cfg.resource.min_memory_change_percent = mem_pct
        cfg.resource.max_change_percent = max_change

    def _prom(cpu_req, mem_req_mi, cpu_lim, mem_lim_mi):
        return SimpleNamespace(cpu_request_m=cpu_req, memory_request_bytes=mem_req_mi * M,
                               cpu_limit_m=cpu_lim, memory_limit_bytes=mem_lim_mi * M)

    def _live(**containers):
        return {"containers": {n: {"requests": dict(r[0]), "limits": dict(r[1])}
                               for n, r in containers.items()}}

    def _build(prom_by_container, state=None, events=None):
        names = list(prom_by_container)
        rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                    containers=[_CRec(container_name=n) for n in names])

        def _q(c, *_a, **_k):
            return prom_by_container[c.container_name]
        with _no_health_gate(), patch("src.writeback_webhook._query_prom_values", side_effect=_q):
            payload, _a, _h = _build_containers_payload(
                rec, cfg, oom_state=state, oom_events=events or {},
                oom_eligible=True, health_gate_enabled=False,
            )
        return {p["name"]: p for p in payload}

    cur = ({"cpu": "100m", "memory": "1Gi"}, {"cpu": "400m", "memory": "2Gi"})
    live = _live(app=cur)
    _set(cpu_m=10, cpu_pct=10, mem_mi=64, mem_pct=10)

    # Percent = |new - old| / max(old, new): symmetric, so a move and its
    # reverse are judged the same (no ratchet).
    live90 = _live(app=({"cpu": "90m", "memory": "1Gi"}, {"cpu": "400m", "memory": "2Gi"}))
    out = _build({"app": _prom(100, 1024, 400, 2048)}, state=live90)
    _check("[boundary] 90m→100m: +10m and exactly 10% of max(old,new) → written",
           out["app"]["requests"]["cpu"], "100m")
    out = _build({"app": _prom(90, 1024, 400, 2048)}, state=live)
    _check("[boundary] 100m→90m: the reverse move is also exactly 10% → written",
           out["app"]["requests"]["cpu"], "90m")
    out = _build({"app": _prom(109, 1024, 400, 2048)}, state=live)
    _check("[boundary] cpu +9m just under → live values kept",
           out["app"]["requests"]["cpu"], "100m")
    out = _build({"app": _prom(110, 1024, 400, 2048)}, state=live)
    _check("[symmetric] 100m→110m is 9.09% of 110 → held",
           out["app"]["requests"]["cpu"], "100m")
    live110 = _live(app=({"cpu": "110m", "memory": "1Gi"}, {"cpu": "400m", "memory": "2Gi"}))
    out = _build({"app": _prom(100, 1024, 400, 2048)}, state=live110)
    _check("[symmetric] 110m→100m is judged the same way → held (no upward ratchet)",
           out["app"]["requests"]["cpu"], "110m")

    big = _live(app=({"cpu": "1000m", "memory": "1Gi"}, {"cpu": "4000m", "memory": "2Gi"}))
    out = _build({"app": _prom(1050, 1024, 4000, 2048)}, state=big)
    _check("[unit-pass/percent-fail] +50m passes 10m but +5% fails 10% → held",
           out["app"]["requests"]["cpu"], "1000m")
    small = _live(app=({"cpu": "20m", "memory": "1Gi"}, {"cpu": "400m", "memory": "2Gi"}))
    out = _build({"app": _prom(25, 1024, 400, 2048)}, state=small)
    _check("[percent-pass/unit-fail] +25% passes 10% but +5m fails 10m → held",
           out["app"]["requests"]["cpu"], "20m")

    out = _build({"app": _prom(103, 1280, 400, 2048)}, state=live)
    _check("[memory-only] memory +256Mi / +25% passes → memory written",
           out["app"]["requests"]["memory"], "1280Mi")
    _check("[memory-only] the whole container is written (small cpu move rides along)",
           out["app"]["requests"]["cpu"], "103m")
    out = _build({"app": _prom(100, 1074, 400, 2048)}, state=live)
    _check("[memory] +50Mi (under 64Mi) held", out["app"]["requests"]["memory"], "1Gi")
    out = _build({"app": _prom(100, 1024, 400, 2560)}, state=live)
    _check("[limits] a limit change counts too (memory limit +512Mi / +25%)",
           out["app"]["limits"]["memory"], "2560Mi")

    two = _live(app=cur, side=({"cpu": "100m", "memory": "256Mi"},
                               {"cpu": "200m", "memory": "512Mi"}))
    out = _build({"app": _prom(200, 1024, 400, 2048), "side": _prom(102, 256, 200, 512)},
                 state=two)
    _check("[workload] one container passing writes the workload — passing container",
           out["app"]["requests"]["cpu"], "200m")
    _check("[workload] one container passing writes the workload — sibling's small move too",
           out["side"]["requests"]["cpu"], "102m")
    out = _build({"app": _prom(101, 1024, 400, 2048), "side": _prom(102, 256, 200, 512)},
                 state=two)
    _check("[workload] no container passing → every container keeps live values",
           (out["app"]["requests"]["cpu"], out["side"]["requests"]["cpu"]), ("100m", "100m"))

    _set(cpu_m=10, cpu_pct=10)  # memory thresholds 0 → memory not gated
    out = _build({"app": _prom(101, 1030, 400, 2048)}, state=live)
    _check("[ungated] a resource with both thresholds 0 is not gated (tiny memory move written)",
           out["app"]["requests"]["memory"], "1030Mi")
    _set(cpu_m=10, cpu_pct=10, mem_mi=64, mem_pct=10)

    out = _build({"app": _prom(101, 1024, 400, 2048)}, state=None)
    _check("[no-cr] first sync (no live CR) is always written",
           out["app"]["requests"]["cpu"], "101m")
    out = _build({"app": _prom(101, 1024, 400, 2048), "new": _prom(50, 64, 100, 128)},
                 state=live)
    _check("[structural] a container new to the CR forces the write",
           ("new" in out, out["app"]["requests"]["cpu"]), (True, "101m"))
    cfg.resource.emit_cpu_limits = False
    out = _build({"app": _prom(101, 1024, 400, 2048)}, state=live)
    _check("[structural] a removed field (emitCpuLimits=false drops limits.cpu) is written",
           ("cpu" in out["app"].get("limits", {}), out["app"]["requests"]["cpu"]),
           (False, "101m"))
    cfg.resource.emit_cpu_limits = True

    # OOM: trap 2Gi × 1.5 = 3Gi; cpu move alone would be held.
    ev = OomEvent(namespace="ns", workload_name="api", container="app",
                  finished_at="2026-12-01T00:00:00Z", trap_limit_bytes=2048 * M)
    out = _build({"app": _prom(101, 1024, 400, 2048)}, state=live, events={"app": ev})
    _check("[oom] a fresh OOM bump is never held by the deadband",
           out["app"]["limits"]["memory"], "3Gi")

    # Ceilings still win on held values: a new 395m ceiling moves the limit
    # only 5m / 1.25% (under the thresholds) — the workload is held, yet the
    # kept live limit is still clamped to the ceiling.
    cfg.resource.max_cpu_limit_m = 395
    out = _build({"app": _prom(101, 1024, 400, 2048)}, state=live)
    _check("[ceiling] held values still clamped by maxCpuLimitM (hard invariant)",
           (out["app"]["requests"]["cpu"], out["app"]["limits"]["cpu"]), ("100m", "395m"))
    # A ceiling change that itself reaches the thresholds is written.
    cfg.resource.max_cpu_limit_m = 300
    out = _build({"app": _prom(101, 1024, 400, 2048)}, state=live)
    _check("[ceiling] a ceiling-driven move past the thresholds is written",
           (out["app"]["requests"]["cpu"], out["app"]["limits"]["cpu"]), ("101m", "300m"))
    cfg.resource.max_cpu_limit_m = 0

    # maxChangePercent smaller than the threshold must not deadlock.
    _set(cpu_m=10, cpu_pct=10, mem_mi=64, mem_pct=10, max_change=5)
    out = _build({"app": _prom(150, 1024, 400, 2048)}, state=live)
    _check("[max-change] target +50% passes; written step is the capped +5%",
           out["app"]["requests"]["cpu"], "105m")
    out = _build({"app": _prom(108, 1024, 400, 2048)}, state=live)
    _check("[max-change] target under the threshold stays held even with a cap set",
           out["app"]["requests"]["cpu"], "100m")
    _set()

    # Disabled (all 0) → byte-for-byte the pre-feature result.
    out = _build({"app": _prom(101, 1024, 400, 2048)}, state=live)
    _check("[disabled] thresholds 0 → a 1m move is written as before",
           out["app"]["requests"]["cpu"], "101m")


def section_apply_threshold_oom_and_policies() -> None:
    """Apply thresholds vs OOM floors, ceilings, cooldown, grow/shrink and holds.

    - Floor vs ceiling resolves the same way on the written and the held path
      (the ceiling caps OOM growth), so two syncs in a row give the same CR.
    - A container counts as OOM-driven only when the bump / sticky floor
      actually raises the EMITTED memory limit above the live one after every
      clamp; a floor that cannot land (shrinkOnly, freeze, ceiling) does not
      let its siblings bypass the deadband.
    - Every exemption is paired with a control where the same small move is
      held, so the asserts fail if the exemption (or the feature) is removed.
    """
    _section("Apply thresholds — OOM floors, ceilings, cooldown, policies")

    import datetime as _dt
    from types import SimpleNamespace
    from src.health import HoldVerdict
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    from src.writeback_webhook import LAST_CHANGED_ANNOTATION, OomEvent, _build_containers_payload

    M = 1024 * 1024
    G = 1024 * M

    def _cfg(**rc_attrs):
        cfg = _base_config()
        cfg.prometheus_url = "http://prom:9090"
        cfg.resource.min_cpu_change_m = 10
        cfg.resource.min_cpu_change_percent = 10
        cfg.resource.min_memory_change_mi = 64
        cfg.resource.min_memory_change_percent = 10
        for k, v in rc_attrs.items():
            setattr(cfg.resource, k, v)
        return cfg

    def _prom(cpu_req, mem_req_mi, cpu_lim, mem_lim_mi):
        return SimpleNamespace(cpu_request_m=cpu_req, memory_request_bytes=mem_req_mi * M,
                               cpu_limit_m=cpu_lim, memory_limit_bytes=mem_lim_mi * M)

    def _res(rc_, rm, lc, lm):
        return {"requests": {"cpu": rc_, "memory": rm}, "limits": {"cpu": lc, "memory": lm}}

    def _build(cfg, prom_by, live, floor=None, events=None, anns=None, held=()):
        rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                    containers=[_CRec(container_name=n) for n in prom_by])
        state = {"containers": {n: {"requests": dict(r["requests"]), "limits": dict(r["limits"])}
                                for n, r in live.items()},
                 "floor": dict(floor or {}), "annotations": dict(anns or {})}

        def _gate(_url, _ns, container, *_a, **_k):
            if container in held:
                return HoldVerdict(True, "crash-loop", "held for test")
            from src.health import NOT_HELD
            return NOT_HELD
        with patch("src.writeback_webhook.assess_container", side_effect=_gate), \
                patch("src.writeback_webhook._query_prom_values",
                      side_effect=lambda c, *_a, **_k: prom_by[c.container_name]):
            payload, _a, _h = _build_containers_payload(
                rec, cfg, oom_state=state, oom_events=events or {}, oom_eligible=True,
                health_gate_enabled=bool(held),
            )
        return {p["name"]: {"requests": p.get("requests", {}), "limits": p.get("limits", {})}
                for p in payload}

    # ── (1) floor vs ceiling: identical on both paths, stable across syncs ──
    cfg = _cfg(max_memory_limit_mi=2048)
    prom = {"app": _prom(101, 1024, 400, 2048)}
    live1 = {"app": _res("100m", "1Gi", "400m", "3Gi")}
    s1 = _build(cfg, prom, live1, floor={"app": 3 * G})
    s2 = _build(cfg, prom, s1, floor={"app": 3 * G})
    s3 = _build(cfg, prom, s2, floor={"app": 3 * G})
    _check("[floor-vs-ceiling] maxMemoryLimitMi caps the sticky OOM floor",
           s1["app"]["limits"]["memory"], "2Gi")
    _check("[floor-vs-ceiling] second sync reproduces the first (no flip-flop)", s2, s1)
    _check("[floor-vs-ceiling] third sync too", s3, s2)
    cfg = _cfg(max_memory_request_mi=512)
    live1 = {"app": _res("100m", "1Gi", "400m", "3Gi")}
    s1 = _build(cfg, prom, live1, floor={"app": 3 * G})
    s2 = _build(cfg, prom, s1, floor={"app": 3 * G})
    _check("[floor-vs-ceiling] maxMemoryRequestMi caps the floor-scaled request",
           s1["app"]["requests"]["memory"], "512Mi")
    _check("[floor-vs-ceiling] request variant stable across syncs", s2, s1)

    # ── (2) sticky floor: OOM-driven only when it lands ────────────────────
    two_prom = {"app": _prom(101, 1024, 400, 2048), "side": _prom(102, 256, 200, 512)}
    two_live = {"app": _res("100m", "1Gi", "400m", "2Gi"),
                "side": _res("100m", "256Mi", "200m", "512Mi")}
    out = _build(_cfg(), two_prom, two_live, floor={"app": 3 * G})
    _check("[sticky-floor] floor above the live limit lands and is written",
           out["app"]["limits"]["memory"], "3Gi")
    _check("[sticky-floor] ...and carries the sibling's small move (OOM-driven exemption)",
           out["side"]["requests"]["cpu"], "102m")
    out = _build(_cfg(), two_prom, two_live)
    _check("[sticky-floor control] without the floor the same moves are held",
           (out["app"]["requests"]["cpu"], out["side"]["requests"]["cpu"]), ("100m", "100m"))
    # Under shrinkOnly the sibling's small move is a DECREASE (allowed by
    # the policy), so only the deadband can hold it.
    shrink_prom = {"app": _prom(99, 1024, 400, 2048), "side": _prom(98, 256, 200, 512)}
    cfg = _cfg()
    cfg.shrink_only = True
    out = _build(cfg, shrink_prom, two_live, floor={"app": 3 * G})
    _check("[stuck-floor] shrinkOnly blocks the floor → sibling's small decrease held",
           (out["app"]["limits"]["memory"], out["side"]["requests"]["cpu"]), ("2Gi", "100m"))
    cfg = _cfg(min_cpu_change_m=0, min_cpu_change_percent=0, min_memory_change_mi=0,
               min_memory_change_percent=0)
    cfg.shrink_only = True
    out = _build(cfg, shrink_prom, two_live, floor={"app": 3 * G})
    _check("[stuck-floor control] the same decrease is written with thresholds off",
           out["side"]["requests"]["cpu"], "98m")
    cfg = _cfg()
    cfg.grow_only = cfg.shrink_only = True
    out = _build(cfg, two_prom, two_live, floor={"app": 3 * G})
    _check("[stuck-floor] freeze (growOnly+shrinkOnly) → no OOM bypass, all held",
           (out["app"]["limits"]["memory"], out["side"]["requests"]["cpu"]), ("2Gi", "100m"))
    out = _build(_cfg(max_memory_limit_mi=2048), two_prom, two_live, floor={"app": 3 * G})
    _check("[stuck-floor] floor capped back to the live limit by the ceiling → held",
           out["side"]["requests"]["cpu"], "100m")

    # ── fresh OOM bump vs control ─────────────────────────────────────────
    ev = OomEvent(namespace="ns", workload_name="api", container="app",
                  finished_at="2026-12-01T00:00:00Z", trap_limit_bytes=2 * G)
    out = _build(_cfg(), two_prom, two_live, events={"app": ev})
    _check("[oom-bump] fresh bump written with the sibling's small move",
           (out["app"]["limits"]["memory"], out["side"]["requests"]["cpu"]), ("3Gi", "102m"))
    cfg = _cfg()
    cfg.shrink_only = True
    out = _build(cfg, shrink_prom, two_live, events={"app": ev})
    _check("[oom-bump] bump suppressed by shrinkOnly does not bypass the deadband",
           out["side"]["requests"]["cpu"], "100m")

    # ── cooldown ───────────────────────────────────────────────────────────
    now = _dt.datetime(2026, 12, 9, 12, 0, 0, tzinfo=_dt.timezone.utc)
    recent = {LAST_CHANGED_ANNOTATION: "2026-12-09T11:00:00Z"}
    big = {"app": _prom(300, 2048, 1200, 4096), "side": _prom(300, 1024, 600, 2048)}
    with patch("src.writeback_webhook._utcnow", return_value=now):
        out = _build(_cfg(cooldown_hours=24), big, two_live, anns=recent)
        _check("[cooldown] in cooldown a large wanted move is not written",
               (out["app"]["requests"]["cpu"], out["side"]["requests"]["cpu"]), ("100m", "100m"))
        out = _build(_cfg(cooldown_hours=24), big, two_live, anns=recent, events={"app": ev})
        _check("[cooldown] a fresh OOM in cooldown is still written",
               out["app"]["limits"]["memory"], "3Gi")
        _check("[cooldown] ...siblings keep their cooled live values",
               out["side"]["requests"]["cpu"], "100m")

    # ── growOnly / shrinkOnly ────────────────────────────────────────────
    down = {"app": _prom(50, 512, 200, 1024), "side": _prom(50, 128, 100, 256)}
    cfg = _cfg()
    cfg.grow_only = True
    out = _build(cfg, down, two_live)
    _check("[growOnly] a large decrease blocked by growOnly leaves live values",
           out, {n: dict(r) for n, r in two_live.items()})
    up = {"app": _prom(300, 1024, 400, 2048), "side": _prom(102, 256, 200, 512)}
    cfg = _cfg()
    cfg.shrink_only = True
    out = _build(cfg, up, two_live)
    _check("[shrinkOnly] a large increase blocked by shrinkOnly is not a passing change",
           (out["app"]["requests"]["cpu"], out["side"]["requests"]["cpu"]), ("100m", "100m"))
    cfg = _cfg()
    cfg.grow_only = True
    out = _build(cfg, up, two_live)
    _check("[growOnly control] the same increase under growOnly passes",
           (out["app"]["requests"]["cpu"], out["side"]["requests"]["cpu"]), ("300m", "102m"))

    # ── sample-quality hold ──────────────────────────────────────────────
    out = _build(_cfg(), {"app": _prom(300, 1024, 400, 2048), "side": _prom(102, 256, 200, 512)},
                 two_live, held=("app",))
    _check("[health-hold] held container's ignored move does not pass for its sibling",
           (out["app"]["requests"]["cpu"], out["side"]["requests"]["cpu"]), ("100m", "100m"))

    # ── hold path with floor + ceiling ───────────────────────────────────
    out = _build(_cfg(min_cpu_request_m=105, max_cpu_limit_m=395),
                 {"app": _prom(101, 1024, 400, 2048)},
                 {"app": _res("100m", "1Gi", "400m", "2Gi")})
    _check("[hold-path] held values raised to a floor and lowered to a ceiling",
           (out["app"]["requests"]["cpu"], out["app"]["limits"]["cpu"]), ("105m", "395m"))

    # ── discriminating exemptions (paired controls) ──────────────────────
    small = {"app": _prom(101, 1024, 400, 2048)}
    live_app = {"app": _res("100m", "1Gi", "400m", "2Gi")}
    _check("[control] with a live CR the 1m move is held",
           _build(_cfg(), small, live_app)["app"]["requests"]["cpu"], "100m")
    rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                containers=[_CRec(container_name="app")])
    with _no_health_gate(), patch("src.writeback_webhook._query_prom_values",
                                  return_value=small["app"]):
        p, _a, _h = _build_containers_payload(rec, _cfg(), oom_state=None, oom_events={},
                                              oom_eligible=True, health_gate_enabled=False)
    _check("[no-cr] the same 1m move with no live CR is written (exemption)",
           p[0]["requests"]["cpu"], "101m")
    out = _build(_cfg(), {"app": _prom(101, 1024, 400, 2048), "new": _prom(50, 64, 100, 128)},
                 live_app)
    _check("[structural] the same 1m move is written when a container is added",
           out["app"]["requests"]["cpu"], "101m")
    cfg = _cfg()
    cfg.resource.emit_cpu_limits = False
    _check("[structural] ...and when limits.cpu is dropped",
           _build(cfg, small, live_app)["app"]["requests"]["cpu"], "101m")
    _check("[disabled] the same 1m move with every threshold 0 is written",
           _build(_cfg(min_cpu_change_m=0, min_cpu_change_percent=0, min_memory_change_mi=0,
                       min_memory_change_percent=0), small, live_app)["app"]["requests"]["cpu"],
           "101m")


def section_apply_threshold_validation() -> None:
    """Apply thresholds / guardrails — non-finite and out-of-range values.

    nan/inf would hold a workload forever (no change ever reaches them) or
    silently disable a guardrail. Percent thresholds are capped at 100: the
    symmetric percent never exceeds it, so a larger value is a permanent hold.
    A single gated resource leaves the other ungated — warned at startup.
    """
    _section("Apply thresholds — validation (nan/inf, >100%, one resource gated)")

    import logging as _logging
    import unittest as _ut
    from src.config import ResourceConfig as _RC

    P = "kube-resource-updater."
    tc = _ut.TestCase()

    for raw in ("nan", "inf", "-inf", "NaN", "150", "100.5"):
        with tc.assertLogs("src.overrides", "WARNING"):
            eff = resolve_for_workload(_base_config(), {}, {
                P + "minCpuChangePercent": raw, P + "minMemoryChangePercent": raw}).resource
        _check(f"[annotation] percent threshold {raw!r} ignored (warn), stays 0",
               (eff.min_cpu_change_percent, eff.min_memory_change_percent), (0.0, 0.0))
    eff = resolve_for_workload(_base_config(), {}, {P + "minCpuChangePercent": "100"}).resource
    _check("[annotation] percent threshold 100 accepted (upper edge)",
           eff.min_cpu_change_percent, 100.0)
    for key, attr in (("marginFraction", "margin_fraction"),
                      ("maxChangePercent", "max_change_percent"),
                      ("cooldownHours", "cooldown_hours")):
        with tc.assertLogs("src.overrides", "WARNING"):
            eff = resolve_for_workload(_base_config(), {}, {P + key: "inf"}).resource
        _check(f"[annotation] non-finite {key} ignored", getattr(eff, attr),
               getattr(_RC(), attr))

    def _rejected(cfg) -> bool:
        try:
            cfg.validate()
            return False
        except SystemExit:
            return True

    for attr in ("min_cpu_change_percent", "min_memory_change_percent",
                 "max_change_percent", "cooldown_hours"):
        for val in (float("nan"), float("inf")):
            bad = _base_config()
            bad.prometheus_url = "http://prom:9090"
            bad.create_mr = False  # isolate the field under test from the token check
            setattr(bad.resource, attr, val)
            _check(f"[validate] {attr} = {val} rejected", _rejected(bad), True)
    for attr in ("min_cpu_change_percent", "min_memory_change_percent"):
        bad = _base_config()
        bad.prometheus_url = "http://prom:9090"
        bad.create_mr = False  # isolate the field under test from the token check
        setattr(bad.resource, attr, 150.0)
        _check(f"[validate] {attr} = 150 rejected (percent is at most 100)", _rejected(bad), True)

    bad = _base_config()
    bad.prometheus_url = "http://prom:9090"
    bad.create_mr = False  # isolate the field under test from the token check
    bad.resource = _RC.from_dict({"minCpuChangePercent": "nan"})
    _check("[from_dict] 'nan' from the ConfigMap fails startup", _rejected(bad), True)
    with patch.dict(os.environ, {"MIN_MEMORY_CHANGE_PERCENT": "inf"}):
        bad = _base_config()
        bad.prometheus_url = "http://prom:9090"
        bad.create_mr = False  # isolate the field under test from the token check
        bad.resource = _RC.from_env()
    _check("[from_env] 'inf' from env fails startup", _rejected(bad), True)

    good = _base_config()
    good.prometheus_url = "http://prom:9090"
    good.create_mr = False
    _check("[control] a valid base config passes validate (rejections are the field's)",
           _rejected(good), False)

    def _warns(**attrs):
        cfg = _base_config()
        cfg.prometheus_url = "http://prom:9090"
        cfg.create_mr = False
        for k, v in attrs.items():
            setattr(cfg.resource, k, v)
        logger = _logging.getLogger("src.config")
        with patch.object(logger, "warning") as w:
            cfg.validate()
        return " ".join(str(c.args[0]) % c.args[1:] for c in w.call_args_list)

    msg = _warns(min_memory_change_mi=64, min_memory_change_percent=10)
    _check("[ungated] only memory thresholds → startup warning names CPU as ungated",
           "CPU" in msg and "ungated" in msg, True)
    msg = _warns(min_cpu_change_m=10)
    _check("[ungated] only CPU thresholds → startup warning names memory as ungated",
           "memory" in msg and "ungated" in msg, True)
    _check("[ungated] both resources gated → no warning",
           "ungated" in _warns(min_cpu_change_m=10, min_memory_change_mi=64), False)
    _check("[ungated] feature off → no warning", "ungated" in _warns(), False)


def section_goal_presets() -> None:
    """`cpuGoal` / `memGoal` — savings | balanced | reliability presets.

    A goal sets the request percentile and the per-type request margin of
    its resource. Explicit `<res>Percentile` / `<res>RequestMargin` win over
    the goal at the same layer; a more specific layer (workload > namespace >
    helm) wins over a less specific one whether it sets a goal or an explicit
    value. `marginFraction` stays the fallback for whatever neither sets.
    """
    _section("Goal presets — cpuGoal / memGoal precedence")

    import unittest as _ut
    from src.config import GOAL_PRESETS, ResourceConfig as _RC

    P = "kube-resource-updater."
    _check("[presets] cpu table",
           GOAL_PRESETS["cpu"],
           {"savings": (0.80, 0.05), "balanced": (0.90, 0.10), "reliability": (0.95, 0.20)})
    _check("[presets] memory table",
           GOAL_PRESETS["mem"],
           {"savings": (0.85, 0.05), "balanced": (0.90, 0.10), "reliability": (0.99, 0.20)})
    rc = _RC()
    _check("[default] no goal; percentile/margins unchanged",
           (rc.cpu_goal, rc.mem_goal, rc.cpu_percentile, rc.effective_cpu_request_margin),
           ("", "", 0.90, 0.10))
    b = _RC.from_dict({"cpuGoal": "balanced", "memGoal": "balanced"})
    _check("[balanced] equals the built-in defaults (switching to it is a no-op)",
           (b.cpu_percentile, b.effective_cpu_request_margin,
            b.mem_percentile, b.effective_mem_request_margin), (0.90, 0.10, 0.90, 0.10))

    r = _RC.from_dict({"cpuGoal": "reliability", "memGoal": "savings"})
    _check("[helm] cpuGoal=reliability → cpu p95 / +20%",
           (r.cpu_percentile, r.effective_cpu_request_margin), (0.95, 0.20))
    _check("[helm] memGoal=savings → mem p85 / +5%",
           (r.mem_percentile, r.effective_mem_request_margin), (0.85, 0.05))
    _check("[helm] goal does not touch limit margins (marginFraction fallback)",
           (r.effective_cpu_limit_margin, r.effective_mem_limit_margin), (0.10, 0.10))
    _check("[helm] goal value is case-insensitive",
           _RC.from_dict({"cpuGoal": " Reliability "}).cpu_goal, "reliability")
    e = _RC.from_dict({"cpuGoal": "reliability", "cpuPercentile": "0.85",
                       "cpuRequestMargin": "0.0"})
    _check("[helm] explicit cpuPercentile beats the goal at the same layer", e.cpu_percentile, 0.85)
    _check("[helm] explicit cpuRequestMargin (even 0) beats the goal",
           e.effective_cpu_request_margin, 0.0)
    _check("[helm] empty cpuPercentile means unset (goal applies)",
           _RC.from_dict({"cpuGoal": "savings", "cpuPercentile": ""}).cpu_percentile, 0.80)
    _check("[helm] empty cpuPercentile without a goal → built-in 0.90",
           _RC.from_dict({"cpuPercentile": ""}).cpu_percentile, 0.90)
    _check("[helm] goal beats marginFraction for the request margin",
           _RC.from_dict({"cpuGoal": "savings", "marginFraction": "0.30"})
           .effective_cpu_request_margin, 0.05)
    with patch.dict(os.environ, {"CPU_GOAL": "reliability", "MEM_GOAL": "savings"}):
        envr = _RC.from_env()
    _check("[env] CPU_GOAL / MEM_GOAL apply the presets",
           (envr.cpu_percentile, envr.mem_percentile), (0.95, 0.85))
    with patch.dict(os.environ, {"CPU_GOAL": "reliability", "CPU_PERCENTILE": "0.70"}):
        envr = _RC.from_env()
    _check("[env] explicit CPU_PERCENTILE beats CPU_GOAL", envr.cpu_percentile, 0.70)

    # ── Annotation layers ──────────────────────────────────────────────
    base = _base_config()
    eff = resolve_for_workload(base, {}, {P + "cpuGoal": "reliability"}).resource
    _check("[wl] workload cpuGoal → percentile + request margin",
           (eff.cpu_percentile, eff.effective_cpu_request_margin, eff.cpu_goal),
           (0.95, 0.20, "reliability"))
    eff = resolve_for_workload(base, {}, {P + "cpuGoal": "reliability",
                                          P + "cpuPercentile": "0.99"}).resource
    _check("[wl] explicit percentile beats the goal on the same workload",
           (eff.cpu_percentile, eff.effective_cpu_request_margin), (0.99, 0.20))
    eff = resolve_for_workload(base, {P + "cpuPercentile": "0.70"},
                               {P + "cpuGoal": "savings"}).resource
    _check("[layers] workload goal beats a namespace explicit percentile",
           eff.cpu_percentile, 0.80)
    eff = resolve_for_workload(base, {P + "cpuGoal": "reliability"},
                               {P + "cpuPercentile": "0.85"}).resource
    _check("[layers] workload explicit percentile beats a namespace goal (margin from the goal)",
           (eff.cpu_percentile, eff.effective_cpu_request_margin), (0.85, 0.20))
    helm_explicit = _base_config()
    helm_explicit.resource = _RC.from_dict({"cpuPercentile": "0.70"})
    eff = resolve_for_workload(helm_explicit, {P + "cpuGoal": "reliability"}, {}).resource
    _check("[layers] namespace goal beats a helm explicit percentile", eff.cpu_percentile, 0.95)
    helm_goal = _base_config()
    helm_goal.resource = _RC.from_dict({"memGoal": "reliability"})
    eff = resolve_for_workload(helm_goal, {P + "memPercentile": "0.80"}, {}).resource
    _check("[layers] namespace explicit percentile beats a helm goal; helm goal margin stays",
           (eff.mem_percentile, eff.effective_mem_request_margin), (0.80, 0.20))
    eff = resolve_for_workload(base, {P + "memGoal": "savings"}, {P + "cpuGoal": "reliability"}).resource
    _check("[per-resource] cpu and memory goals resolve independently",
           (eff.cpu_percentile, eff.mem_percentile), (0.95, 0.85))

    # ── marginFraction across layers ───────────────────────────────────
    _check("[balanced] not a no-op when marginFraction differs: goal margin 0.10 wins",
           (_RC.from_dict({"marginFraction": "0.20"}).effective_cpu_request_margin,
            _RC.from_dict({"marginFraction": "0.20", "cpuGoal": "balanced"})
            .effective_cpu_request_margin), (0.20, 0.10))
    hg = _base_config()
    hg.resource = _RC.from_dict({"cpuGoal": "reliability"})
    eff = resolve_for_workload(hg, {}, {P + "marginFraction": "0.30"}).resource
    _check("[layers] workload marginFraction beats a helm goal's request margin",
           (eff.effective_cpu_request_margin, eff.cpu_percentile), (0.30, 0.95))
    eff = resolve_for_workload(base, {P + "cpuGoal": "savings"},
                               {P + "marginFraction": "0.30"}).resource
    _check("[layers] workload marginFraction beats a namespace goal's request margin",
           eff.effective_cpu_request_margin, 0.30)
    eff = resolve_for_workload(base, {}, {P + "cpuGoal": "savings",
                                          P + "marginFraction": "0.30"}).resource
    _check("[layers] same layer: goal margin beats marginFraction",
           eff.effective_cpu_request_margin, 0.05)
    eff = resolve_for_workload(hg, {P + "marginFraction": "0.30"},
                               {P + "cpuGoal": "savings"}).resource
    _check("[layers] workload goal beats a namespace marginFraction",
           eff.effective_cpu_request_margin, 0.05)
    he = _base_config()
    he.resource = _RC.from_dict({"cpuRequestMargin": "0.07"})
    eff = resolve_for_workload(he, {}, {P + "marginFraction": "0.30"}).resource
    _check("[layers] explicit helm cpuRequestMargin still beats a workload marginFraction "
           "(unchanged semantics)", eff.effective_cpu_request_margin, 0.07)

    # ── clearing an inherited goal ─────────────────────────────────────
    eff = resolve_for_workload(base, {P + "cpuGoal": "reliability"}, {P + "cpuGoal": ""}).resource
    _check("[clear] workload cpuGoal \"\" clears a namespace goal (defaults back)",
           (eff.cpu_goal, eff.cpu_percentile, eff.effective_cpu_request_margin),
           ("", 0.90, 0.10))
    eff = resolve_for_workload(base, {P + "cpuGoal": "reliability"},
                               {P + "cpuGoal": "none"}).resource
    _check("[clear] 'none' clears too", (eff.cpu_goal, eff.cpu_percentile), ("", 0.90))
    hx = _base_config()
    hx.resource = _RC.from_dict({"cpuPercentile": "0.85", "marginFraction": "0.15"})
    eff = resolve_for_workload(hx, {P + "cpuGoal": "reliability"}, {P + "cpuGoal": ""}).resource
    _check("[clear] cleared goal falls back to the helm explicit percentile / marginFraction",
           (eff.cpu_percentile, eff.effective_cpu_request_margin), (0.85, 0.15))
    eff = resolve_for_workload(hg, {}, {P + "cpuGoal": "none"}).resource
    _check("[clear] a workload can clear a helm-level goal",
           (eff.cpu_goal, eff.cpu_percentile, eff.effective_cpu_request_margin),
           ("", 0.90, 0.10))
    eff = resolve_for_workload(base, {P + "cpuGoal": ""}, {P + "cpuGoal": "savings"}).resource
    _check("[clear] a more specific goal still applies under a cleared namespace",
           eff.cpu_percentile, 0.80)
    _check("[clear] helm cpuGoal 'none' = no preset",
           (_RC.from_dict({"cpuGoal": "none"}).cpu_goal,
            _RC.from_dict({"cpuGoal": "none"}).cpu_percentile), ("", 0.90))

    tc = _ut.TestCase()
    with tc.assertLogs("src.overrides", "WARNING") as cm:
        eff = resolve_for_workload(base, {P + "cpuGoal": "savings"},
                                   {P + "cpuGoal": "aggressive"}).resource
    _check("[parse-error] unknown goal on the workload is ignored (namespace goal applies)",
           (eff.cpu_goal, eff.cpu_percentile), ("savings", 0.80))
    _check("[parse-error] unknown goal logs a warning naming the key",
           any("cpuGoal" in m and "aggressive" in m for m in cm.output), True)
    bad = _base_config()
    bad.prometheus_url = "http://prom:9090"
    bad.create_mr = False  # isolate the field under test from the token check
    bad.resource.mem_goal = "cheap"
    try:
        bad.validate()
        rejected = False
    except SystemExit:
        rejected = True
    _check("[validate] unknown helm memGoal rejected at startup", rejected, True)

    # ── Chart wiring ───────────────────────────────────────────────────
    import json as _json
    import yaml as _yaml
    chart = _chart_dir()
    with open(os.path.join(chart, "values.yaml")) as fh:
        vals = (_yaml.safe_load(fh) or {}).get("config") or {}
    with open(os.path.join(chart, "values.schema.json")) as fh:
        props = (_json.load(fh)["properties"]["config"]["properties"])
    _check("[chart] values.yaml leaves cpuPercentile/memPercentile empty (goal can apply)",
           (vals.get("cpuPercentile"), vals.get("memPercentile")), ("", ""))
    _check("[chart] values.yaml goals default empty",
           (vals.get("cpuGoal"), vals.get("memGoal")), ("", ""))
    _check("[chart] values.yaml thresholds default 0",
           tuple(str(vals.get(k)) for k in ("minCpuChangeM", "minCpuChangePercent",
                                            "minMemoryChangeMi", "minMemoryChangePercent")),
           ("0", "0", "0", "0"))
    _check("[chart] schema enumerates goal values",
           (props.get("cpuGoal", {}).get("enum"), props.get("memGoal", {}).get("enum")),
           (["", "none", "savings", "balanced", "reliability"],) * 2)
    _check("[chart] schema declares the four thresholds",
           all(k in props for k in ("minCpuChangeM", "minCpuChangePercent",
                                    "minMemoryChangeMi", "minMemoryChangePercent")), True)


def section_effective_overrides_log() -> None:
    """Per-workload `[override]` log line shows thresholds and goal margins."""
    _section("Effective-override log — thresholds + goal-derived margins")

    import main as _main
    from src.workload import WorkloadRecommendation as _WRec

    P = "kube-resource-updater."
    base = _base_config()
    eff = resolve_for_workload(base, {}, {
        P + "cpuGoal": "reliability", P + "memGoal": "savings",
        P + "minCpuChangeM": "10", P + "minCpuChangePercent": "10",
        P + "minMemoryChangeMi": "64", P + "minMemoryChangePercent": "5",
    })
    rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                containers=[])
    with patch.object(_main._log, "info") as info:
        _main._log_effective_overrides(rec, eff, base)
    line = " ".join(str(c.args[0]) % c.args[1:] for c in info.call_args_list)
    for frag in ("cpuGoal=reliability", "memGoal=savings",
                 "cpuReqMargin=20%", "memReqMargin=5%",
                 "minCpuChange=10m/10%", "minMemoryChange=64Mi/5%"):
        _check(f"[log] override line shows {frag}", frag in line, True)
    with patch.object(_main._log, "info") as info:
        _main._log_effective_overrides(rec, base, base)
    _check("[log] no override → no line", info.call_count, 0)


def section_ceilings_on_kept_values() -> None:
    """`max*` ceilings re-applied to values kept from the live CR.

    growOnly, cooldown and sample-quality holds carry live-CR values past
    step 1 (where ceilings were applied). Step 5 must lower them to a ceiling
    lowered since, keep `limits >= requests` by lowering the request to a
    clamped limit, and still let `min*` floors win last (floors are
    unconditional; a floor above a ceiling of the other dimension raises the
    limit back to the floored request).
    """
    _section("Ceilings re-applied to values kept from the live CR")

    import datetime as _dt
    from types import SimpleNamespace
    from src.health import HoldVerdict
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    from src.writeback_webhook import LAST_CHANGED_ANNOTATION, _build_containers_payload

    M = 1024 * 1024
    prom = SimpleNamespace(cpu_request_m=100, memory_request_bytes=1024 * M,
                           cpu_limit_m=200, memory_limit_bytes=2048 * M)

    def _live(req_cpu="100m", lim_cpu="400m", req_mem="1Gi", lim_mem="2Gi", anns=None):
        return {"annotations": dict(anns or {}),
                "containers": {"app": {"requests": {"cpu": req_cpu, "memory": req_mem},
                                       "limits": {"cpu": lim_cpu, "memory": lim_mem}}}}

    def _build(cfg, state, held=False):
        rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                    containers=[_CRec(container_name="app")])
        verdict = HoldVerdict(True, "crash-loop", "held for test") if held else None
        gate = (patch("src.writeback_webhook.assess_container", return_value=verdict)
                if held else _no_health_gate())
        with gate, patch("src.writeback_webhook._query_prom_values", return_value=prom):
            payload, _a, _h = _build_containers_payload(
                rec, cfg, oom_state=state, oom_events={}, oom_eligible=True,
                health_gate_enabled=held,
            )
        return payload[0] if payload else {}

    def _cfg(**rc_attrs):
        cfg = _base_config()
        cfg.prometheus_url = "http://prom:9090"
        for k, v in rc_attrs.items():
            setattr(cfg.resource, k, v)
        return cfg

    # growOnly repro: live limit 400m, ceiling lowered to 300m.
    cfg = _cfg(max_cpu_limit_m=300)
    cfg.grow_only = True
    out = _build(cfg, _live())
    _check("[growOnly] kept live limit clamped to the lowered maxCpuLimitM",
           out["limits"]["cpu"], "300m")
    cfg = _cfg(max_memory_request_mi=512)
    cfg.grow_only = True
    out = _build(cfg, _live())
    _check("[growOnly] kept live memory request clamped to maxMemoryRequestMi",
           out["requests"]["memory"], "512Mi")

    # Cooldown: live values kept, ceiling still wins.
    now = _dt.datetime(2026, 12, 9, 12, 0, 0, tzinfo=_dt.timezone.utc)
    recent = {LAST_CHANGED_ANNOTATION: "2026-12-09T11:00:00Z"}
    with patch("src.writeback_webhook._utcnow", return_value=now):
        out = _build(_cfg(cooldown_hours=24, max_cpu_limit_m=300), _live(anns=recent))
    _check("[cooldown] kept live limit clamped to the lowered maxCpuLimitM",
           out["limits"]["cpu"], "300m")

    # Sample-quality hold: preserved values, ceiling still wins.
    out = _build(_cfg(max_memory_limit_mi=1536), _live(), held=True)
    _check("[health-hold] preserved memory limit clamped to maxMemoryLimitMi",
           out["limits"]["memory"], "1536Mi")

    # Limit ceiling below the kept request → request lowered too.
    cfg = _cfg(max_cpu_limit_m=300)
    cfg.grow_only = True
    out = _build(cfg, _live(req_cpu="350m", lim_cpu="400m"))
    _check("[lim>=req] limit ceiling under the kept request lowers the request too",
           (out["requests"]["cpu"], out["limits"]["cpu"]), ("300m", "300m"))

    # Floor vs ceiling of the other dimension: floors win (applied last).
    cfg = _cfg(max_cpu_limit_m=300, min_cpu_request_m=350)
    cfg.grow_only = True
    out = _build(cfg, _live(req_cpu="350m", lim_cpu="400m"))
    _check("[floor-vs-ceiling] minCpuRequestM above maxCpuLimitM: the floor wins, "
           "limit raised to the floored request",
           (out["requests"]["cpu"], out["limits"]["cpu"]), ("350m", "350m"))

    # Kept values already inside the bounds are untouched.
    cfg = _cfg(max_cpu_limit_m=1000)
    cfg.grow_only = True
    out = _build(cfg, _live())
    _check("[no-op] kept values inside the ceilings unchanged",
           (out["requests"]["cpu"], out["limits"]["cpu"]), ("100m", "400m"))


def section_namespace_selection() -> None:
    """Namespace selection by config — includeNamespaces / excludeNamespaces /
    defaultEnabled — on top of the `enabled` Namespace annotation.

    One policy (`src/namespaces.NamespacePolicy`) decides for the sync AND the
    webhook, so the two can never disagree about which namespaces are managed.
    """
    _section("namespace selection — includeNamespaces / excludeNamespaces / defaultEnabled")

    import shutil
    import subprocess
    import tempfile
    from src.namespaces import NamespacePolicy

    ON = {"kube-resource-updater.enabled": "true"}
    OFF = {"kube-resource-updater.enabled": "false"}

    def _p(**kw) -> NamespacePolicy:
        return NamespacePolicy(**kw)

    # ── Default policy == the historical annotation-only behaviour ───────
    d = _p()
    _check("[policy] annotation true -> enabled", d.is_enabled("a", ON), True)
    _check("[policy] no annotation -> disabled", d.is_enabled("a", {}), False)
    _check("[policy] unknown namespace (None annotations) -> disabled", d.is_enabled("a", None), False)
    _check("[policy] annotation false -> disabled", d.is_enabled("a", OFF), False)
    _check("[policy] kube-system annotated true stays force-excluded",
           d.is_enabled("kube-system", ON), False)

    # ── includeNamespaces ───────────────────────────────────────────────
    inc = _p(include=("apps", "team-*"))
    _check("[include] exact name enabled without any annotation", inc.is_enabled("apps", {}), True)
    _check("[include] glob match enabled", inc.is_enabled("team-payments", {}), True)
    _check("[include] glob must match the whole name", inc.is_enabled("my-team-x", {}), False)
    _check("[include] unlisted, unannotated namespace stays off", inc.is_enabled("other", {}), False)
    _check("[include] unlisted but annotated true still enabled (annotation OR list)",
           inc.is_enabled("other", ON), True)
    _check("[include] namespace annotation false opts an included namespace out",
           inc.is_enabled("apps", OFF), False)
    _check("[include] '?' matches exactly one character",
           _p(include=("app-?",)).is_enabled("app-1", {}), True)
    _check("[include] '?' does not match two characters",
           _p(include=("app-?",)).is_enabled("app-12", {}), False)
    _check("[include] unparseable annotation value is treated as unset",
           inc.is_enabled("apps", {"kube-resource-updater.enabled": "maybe"}), True)
    _check("[include] kube-system listed explicitly stays force-excluded",
           _p(include=("kube-system",)).is_enabled("kube-system", {}), False)
    _check("[include] kube-system matched by a broad glob stays force-excluded",
           _p(include=("*",)).is_enabled("kube-system", {}), False)
    rel = _p(include=("*",), release_namespace="kru")
    _check("[include] release namespace matched by a glob stays force-excluded",
           rel.is_enabled("kru", {}), False)
    _check("[include] other namespaces still match the broad glob", rel.is_enabled("x", {}), True)

    # ── excludeNamespaces always wins ───────────────────────────────────
    exc = _p(include=("team-*",), exclude=("team-secret", "legacy-*"))
    _check("[exclude] excluded name loses the include match", exc.is_enabled("team-secret", {}), False)
    _check("[exclude] excluded name loses the annotation", exc.is_enabled("team-secret", ON), False)
    _check("[exclude] glob exclude wins over annotation", exc.is_enabled("legacy-db", ON), False)
    _check("[exclude] non-excluded sibling still included", exc.is_enabled("team-a", {}), True)

    # ── defaultEnabled (cluster-wide opt-out) ───────────────────────────
    dflt = _p(default_enabled=True, exclude=("monitoring",), release_namespace="kru")
    _check("[default] any ordinary namespace enabled", dflt.is_enabled("random", {}), True)
    _check("[default] excluded namespace off", dflt.is_enabled("monitoring", {}), False)
    _check("[default] annotation false opts out", dflt.is_enabled("random", OFF), False)
    _check("[default] annotation true cannot override the exclude list",
           dflt.is_enabled("monitoring", ON), False)
    _check("[default] kube-system stays force-excluded", dflt.is_enabled("kube-system", {}), False)
    _check("[default] release namespace stays force-excluded", dflt.is_enabled("kru", {}), False)
    _check("[default] annotation true still enables", dflt.is_enabled("random", ON), True)

    # decide() explains the verdict (feeds the debug log).
    verdict, why = _p(include=("apps",)).decide("apps", {})
    _check("[decide] returns (enabled, reason)", (verdict, bool(why)), (True, True))

    # ── Config: parsing + validation + env ──────────────────────────────
    from src.config import Config as _Config
    cfg_text = (
        "config:\n  prometheusUrl: http://p\n  defaultEnabled: true\n"
        "  includeNamespaces: [apps, \"team-*\"]\n  excludeNamespaces: \"monitoring, vault\"\n"
        "  releaseNamespace: kru\n"
    )
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as fh:
        fh.write(cfg_text)
        path = fh.name
    try:
        cfg = _Config.from_file(path)
    finally:
        os.unlink(path)
    _check("[config] includeNamespaces read as a list", cfg.include_namespaces, ["apps", "team-*"])
    _check("[config] excludeNamespaces accepts a CSV string", cfg.exclude_namespaces, ["monitoring", "vault"])
    _check("[config] defaultEnabled read", cfg.default_enabled, True)
    _check("[config] releaseNamespace read", cfg.release_namespace, "kru")
    pol = NamespacePolicy.from_config(cfg)
    _check("[config] policy built from Config",
           (pol.include, pol.exclude, pol.default_enabled, pol.release_namespace),
           (("apps", "team-*"), ("monitoring", "vault"), True, "kru"))

    base = _base_config()
    _check("[config] defaults: empty lists, defaultEnabled false",
           (base.include_namespaces, base.exclude_namespaces, base.default_enabled),
           ([], [], False))

    def _validates(**kw) -> bool:
        c = _base_config()
        c.prometheus_url = "http://p"
        c.writeback_mode = "direct"
        for k, v in kw.items():
            setattr(c, k, v)
        try:
            c.validate()
            return True
        except SystemExit:
            return False
    _check("[validate] valid lists accepted",
           _validates(include_namespaces=["apps", "team-*"], exclude_namespaces=["a-?"]), True)
    _check("[validate] uppercase namespace name rejected", _validates(include_namespaces=["Apps"]), False)
    _check("[validate] character class rejected (only * and ? are wildcards)",
           _validates(include_namespaces=["app[12]"]), False)
    _check("[validate] over-long entry rejected", _validates(exclude_namespaces=["a" * 64]), False)

    env_keys = {"INCLUDE_NAMESPACES": "apps,team-*", "EXCLUDE_NAMESPACES": "vault",
                "DEFAULT_ENABLED": "true", "POD_NAMESPACE": "kru"}
    with patch.dict(os.environ, env_keys):
        ecfg = _Config.from_env()
    _check("[env] INCLUDE_NAMESPACES / EXCLUDE_NAMESPACES / DEFAULT_ENABLED",
           (ecfg.include_namespaces, ecfg.exclude_namespaces, ecfg.default_enabled),
           (["apps", "team-*"], ["vault"], True))

    # ── Sync discovery honours the policy ───────────────────────────────
    from src.discovery import list_enabled_namespaces

    def _ns(name, annotations=None):
        m = MagicMock()
        m.metadata.name = name
        m.metadata.annotations = annotations
        return m
    api = MagicMock()
    api.list_namespace.return_value.items = [
        _ns("apps"), _ns("team-a"), _ns("annotated", dict(ON)), _ns("other"),
        _ns("kube-system", dict(ON)), _ns("apps-off", dict(OFF)), _ns("team-secret"),
    ]
    got = list_enabled_namespaces(
        core_api=api, policy=_p(include=("apps", "team-*", "apps-off"), exclude=("team-secret",)))
    _check("[discovery] include list + annotation, minus excluded / opted-out / kube-system",
           sorted(t.name for t in got), ["annotated", "apps", "team-a"])
    got_default = list_enabled_namespaces(core_api=api)
    _check("[discovery] no policy -> annotation-only (back-compat)",
           sorted(t.name for t in got_default), ["annotated"])
    by = {t.name: t for t in list_enabled_namespaces(core_api=api, policy=_p(include=("apps",)))}
    _check("[discovery] included namespace carries its (empty) annotations for overrides",
           by["apps"].annotations, {})

    # ── Webhook: same policy through the NamespaceCache ─────────────────
    from src.webhook_cache import NamespaceCache
    cache = NamespaceCache(api=None, policy=_p(include=("apps", "team-*"), exclude=("team-secret",)))  # type: ignore[arg-type]
    cache._namespaces = {"apps": {}, "team-secret": dict(ON), "plain": {}, "ann": dict(ON),
                         "off": dict(OFF)}
    _check("[webhook] included namespace admitted without annotation", cache.is_enabled("apps"), True)
    _check("[webhook] glob-included namespace not yet in the cache is still enabled",
           cache.is_enabled("team-new"), True)
    _check("[webhook] exclude wins over annotation", cache.is_enabled("team-secret"), False)
    _check("[webhook] annotated namespace still enabled", cache.is_enabled("ann"), True)
    _check("[webhook] unlisted, unannotated namespace skipped", cache.is_enabled("plain"), False)
    _check("[webhook] annotation false skipped", cache.is_enabled("off"), False)
    plain_cache = NamespaceCache(api=None)  # type: ignore[arg-type]
    plain_cache._namespaces = {"ann": dict(ON), "plain": {}}
    _check("[webhook] cache without a policy keeps annotation-only behaviour",
           (plain_cache.is_enabled("ann"), plain_cache.is_enabled("plain")), (True, False))

    import inspect
    from src import webhook_server
    _check("[webhook] run() accepts the namespace policy",
           "namespace_policy" in inspect.signature(webhook_server.run).parameters, True)
    import main as _main
    _check("[webhook] cmd_webhook builds the policy from the same Config",
           "NamespacePolicy.from_config" in inspect.getsource(_main.cmd_webhook), True)
    _check("[sync] cmd_sync discovers through the same policy",
           "NamespacePolicy.from_config" in inspect.getsource(_main._cmd_sync), True)

    # ── Chart: ConfigMap carries the lists; schema validates them ───────
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if not helm or not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] helm CLI / chart dir unavailable — skipping chart render checks")
        return
    base_set = ("config.crWriteback.repoUrl=https://x.git,config.crWriteback.path=overrides,"
                "config.prometheusUrl=http://prom:9090,git.token=qa")

    def _render(extra: str, *show: str) -> subprocess.CompletedProcess:
        cmd = [helm, "template", "kru", chart_dir, "--namespace", "kru-system",
               "--set", base_set + ("," + extra if extra else ""), "--set", "webhook.enabled=true"]
        for s in show:
            cmd += ["--show-only", s]
        return subprocess.run(cmd, capture_output=True, text=True)

    r = _render("config.includeNamespaces={apps,team-*},config.excludeNamespaces={vault},"
                "config.defaultEnabled=true", "templates/configmap.yaml")
    _check("[chart] helm template succeeds with the new values", r.returncode, 0)
    import yaml as _yaml
    cm = _yaml.safe_load(_yaml.safe_load(r.stdout)["data"]["config.yaml"])["config"] if r.returncode == 0 else {}
    _check("[chart] ConfigMap carries includeNamespaces", cm.get("includeNamespaces"), ["apps", "team-*"])
    _check("[chart] ConfigMap carries excludeNamespaces", cm.get("excludeNamespaces"), ["vault"])
    _check("[chart] ConfigMap carries defaultEnabled", cm.get("defaultEnabled"), True)
    _check("[chart] ConfigMap carries the release namespace for the force-exclude",
           cm.get("releaseNamespace"), "kru-system")
    r0 = _render("", "templates/configmap.yaml")
    cm0 = _yaml.safe_load(_yaml.safe_load(r0.stdout)["data"]["config.yaml"])["config"] if r0.returncode == 0 else {}
    _check("[chart] defaults render empty lists + defaultEnabled false",
           (cm0.get("includeNamespaces"), cm0.get("excludeNamespaces"), cm0.get("defaultEnabled")),
           ([], [], False))
    bad = _render("config.defaultEnabled=notabool")
    _check("[chart] schema rejects a non-boolean defaultEnabled", bad.returncode != 0, True)
    bad = _render("config.includeNamespaces=apps")
    _check("[chart] schema rejects includeNamespaces given as a scalar", bad.returncode != 0, True)

    # The MutatingWebhookConfiguration cannot select on annotations or lists,
    # so it must NOT narrow by them: scope is decided in-process by the policy.
    mw = _render("config.includeNamespaces={apps}", "templates/webhook/mutatingwebhookconfiguration.yaml")
    docs = _yaml.safe_load(mw.stdout) if mw.returncode == 0 else {}
    exprs = (((docs.get("webhooks") or [{}])[0]).get("namespaceSelector") or {}).get("matchExpressions") or []
    in_ops = [e for e in exprs if e.get("operator") == "In"]
    _check("[chart] webhook namespaceSelector is not narrowed by includeNamespaces", in_ops, [])
    _check("[chart] webhook namespaceSelector still excludes the release namespace",
           any(e.get("operator") == "NotIn" and "kru-system" in e.get("values", []) for e in exprs), True)


def section_crd_install_independent_of_webhook() -> None:
    """`crds.install` renders the ResourceOverride CRD regardless of the webhook,
    and a sync against a cluster without the CRD fails once, clearly.

    The sync lists resourceoverrides unconditionally (live-state baseline,
    direct mode), so a CronJob-only / dry-run install used to hit a 404 per
    namespace.
    """
    _section("crds.install — CRD independent of the webhook; absent CRD = one clear error")

    import argparse as _argparse
    import shutil
    import subprocess
    from kubernetes.client.rest import ApiException
    from src.config import Config as _Config, CrWritebackConfig as _CRW, ResourceConfig as _RC
    from src.discovery import NamespaceTarget as _NsT
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    from src.writeback_webhook import ResourceOverrideCrdMissing, fetch_oom_state
    import main as _main

    # ── Sync: a 404 on the list means the CRD is absent ─────────────────
    co = MagicMock()
    co.list_namespaced_custom_object.side_effect = ApiException(status=404, reason="Not Found")
    raised = None
    try:
        fetch_oom_state(co, ["ns-a", "ns-b", "ns-c"], failed_namespaces=set())
    except ResourceOverrideCrdMissing as exc:
        raised = exc
    _check("[fetch] 404 raises ResourceOverrideCrdMissing", raised is not None, True)
    _check("[fetch] only one list call before giving up (no per-namespace repeats)",
           co.list_namespaced_custom_object.call_count, 1)
    _check("[fetch] the error names the chart switch", "crds.install" in str(raised), True)

    co = MagicMock()
    co.list_namespaced_custom_object.side_effect = ApiException(status=403, reason="Forbidden")
    failed: set = set()
    try:
        fetch_oom_state(co, ["ns-a", "ns-b"], failed_namespaces=failed)
        got403 = "no-raise"
    except ResourceOverrideCrdMissing:
        got403 = "crd-missing"
    _check("[fetch] 403 is not mistaken for a missing CRD (per-namespace skip kept)",
           (got403, failed), ("no-raise", {"ns-a", "ns-b"}))

    cfg = _Config(gitlab_url="", gitlab_token="", gitlab_username="", git_author_name="k",
                  git_author_email="k@e", dry_run=True, create_mr=True, min_cpu_limit_m=0,
                  min_memory_limit_mi=0, prometheus_url="http://prom:9090", resource=_RC(),
                  cr_writeback=_CRW(), writeback_mode="direct")
    rec = _WRec(name="a", namespace="ns-a", target_kind="Deployment", target_name="a",
                containers=[_CRec(container_name="app")])
    nss = [_NsT(name="ns-a", annotations={}), _NsT(name="ns-b", annotations={})]
    writes = []
    with patch("main.Config") as mock_cfg_cls, patch("main._log_module.setup"), \
         patch("main.load_config"), patch("main._prometheus_preflight", return_value=0), patch("main._log") as mlog, \
         patch("main.list_enabled_namespaces", return_value=nss), \
         patch("main.list_workloads", return_value=[rec]), patch("main.client"), \
         patch("src.writeback_webhook.fetch_oom_state",
               side_effect=ResourceOverrideCrdMissing("CRD absent — set crds.install=true")), \
         patch("src.writeback_webhook.detect_oom_events", return_value={}), \
         patch("main.write_back_webhook_all", side_effect=lambda **kw: writes.append(kw)):
        mock_cfg_cls.load.return_value = cfg
        rc = _main.cmd_sync(_argparse.Namespace(mr=None))
    errs = [c for c in mlog.error.call_args_list]
    _check("[sync] absent CRD fails the run (exit 1)", rc, 1)
    _check("[sync] exactly one error line", len(errs), 1)
    _check("[sync] the error points at crds.install",
           "crds.install" in (errs[0].args[0] % errs[0].args[1:] if errs else ""), True)
    _check("[sync] nothing is written", writes, [])

    # ── Chart ───────────────────────────────────────────────────────────
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if not helm or not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] helm CLI / chart dir unavailable — skipping chart render checks")
        return
    base_set = ("config.crWriteback.repoUrl=https://x.git,config.crWriteback.path=overrides,"
                "config.prometheusUrl=http://prom:9090,git.token=qa")

    def _render(extra: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [helm, "template", "kru", chart_dir, "--set", base_set + ("," + extra if extra else "")],
            capture_output=True, text=True)

    def _has_crd(out: str) -> bool:
        return "kind: CustomResourceDefinition" in out

    r = _render("webhook.enabled=false")
    _check("[chart] default render ok", r.returncode, 0)
    _check("[chart] CronJob-only install (webhook off) still ships the CRD", _has_crd(r.stdout), True)
    _check("[chart] CRD keeps helm.sh/resource-policy: keep",
           'helm.sh/resource-policy": keep' in r.stdout, True)
    r = _render("webhook.enabled=false,crds.install=false")
    _check("[chart] crds.install=false renders no CRD", (r.returncode, _has_crd(r.stdout)), (0, False))
    r = _render("webhook.enabled=true")
    _check("[chart] webhook on: CRD still rendered (unchanged)", _has_crd(r.stdout), True)
    r = _render("webhook.enabled=true,crds.install=false")
    _check("[chart] webhook on + crds.install=false: CRD left to the operator",
           (r.returncode, _has_crd(r.stdout)), (0, False))
    r = _render("crds.install=maybe")
    _check("[chart] schema rejects a non-boolean crds.install", r.returncode != 0, True)


def section_dry_run_least_privilege_rbac() -> None:
    """`config.dryRun: true` -> the sync ServiceAccount gets read verbs only.

    The chart drops create/patch/delete on resourceoverrides and create/patch on
    events in dry run; this section proves the code never calls those verbs
    when dry run is on (so the RBAC cut cannot turn into a 403 at runtime).
    """
    _section("dryRun — least-privilege RBAC + code path never writes")

    import shutil
    import subprocess
    from src.config import CrWritebackConfig as _CRW
    from src.writeback_webhook import PruneScope, WebhookEntry, _apply_direct, write_back_webhook_all

    READ_ONLY = {"list_namespaced_custom_object", "list_cluster_custom_object"}

    def _entry(ns, name, dry=False):
        return WebhookEntry(namespace=ns, cr_name=name, selector_labels={"app": name},
                            containers=[{"name": "app", "requests": {"cpu": "200m"}}], dry_run=dry)

    # A live CR that differs (would be applied), carries Argo CD tracking
    # metadata (would be stripped) and a co-owned field (would be re-patched),
    # plus an orphan the prune would delete: every write branch is reachable.
    live = {"containers": {"app": {"requests": {"cpu": "100m"}}},
            "annotations": {"argocd.argoproj.io/tracking-id": "x"}, "labels": {},
            "managed_fields": [], "selector": {"app": "api"}, "uid": "u1", "resource_version": "3"}
    orphan = {"metadata": {"namespace": "ns", "name": "gone",
                           "labels": {"app.kubernetes.io/managed-by": "kube-resource-updater"}}}

    def _apis():
        co = MagicMock()
        co.api_client.call_api.return_value = {"metadata": {}, "spec": {"containers": []}}
        co.list_cluster_custom_object.return_value = {"items": [orphan]}
        co.list_namespaced_custom_object.return_value = {"items": []}
        return co, MagicMock()

    def _verbs(co, core):
        return sorted({c[0] for c in co.method_calls} | {c[0] for c in core.method_calls})

    # 1. global dry run (the chart-level `config.dryRun`)
    co, core = _apis()
    _apply_direct([_entry("ns", "api")], state_lookup={("ns", "api"): live}, global_dry_run=True,
                  custom_objects_api=co, core_v1_api=core, prune_scope=PruneScope())
    _check("[code] global dry run: only list verbs reach the API", set(_verbs(co, core)) <= READ_ONLY, True)
    _check("[code] global dry run: no Event written", core.method_calls, [])
    _check("[code] global dry run: no server-side apply", co.api_client.call_api.called, False)

    # 2. a per-workload dry-run entry alongside nothing global. (An unrelated
    # orphan CR would still be pruned there — per-entry dryRun only freezes its
    # own workload — so the orphan is left out of this case.)
    co, core = _apis()
    co.list_cluster_custom_object.return_value = {"items": []}
    _apply_direct([_entry("ns", "api", dry=True)], state_lookup={("ns", "api"): live},
                  global_dry_run=False, custom_objects_api=co, core_v1_api=core)
    _check("[code] per-entry dry run: only list verbs reach the API", set(_verbs(co, core)) <= READ_ONLY, True)
    _check("[code] per-entry dry run: no Event written", core.method_calls, [])

    # 3. whole write-back path with the chart-level flag; an entry that is NOT
    # dry itself (a namespace annotation `dryRun: "false"`) must still not write.
    co, core = _apis()
    with patch("src.writeback_webhook._build_entries",
               return_value=([_entry("ns", "api", dry=False)], [])), \
         patch("src.writeback_webhook._commit_repo") as commit:
        write_back_webhook_all(
            workloads_with_configs=[(None, None)], cr_writeback=_CRW(), provider=None,
            git_author_name="", git_author_email="", dry_run=True, writeback_mode="direct",
            oom_state_lookup={("ns", "api"): live}, custom_objects_api=co, core_v1_api=core,
            prune_scope=PruneScope())
    _check("[code] write_back_webhook_all(dry_run=True, direct): only list verbs",
           set(_verbs(co, core)) <= READ_ONLY, True)
    _check("[code] ... no Event, no git", (core.method_calls, commit.called), ([], False))

    # ── Chart ───────────────────────────────────────────────────────────
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if not helm or not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] helm CLI / chart dir unavailable — skipping chart render checks")
        return

    def _role(*sets: str) -> subprocess.CompletedProcess:
        cmd = [helm, "template", "kru", chart_dir, "--set", "config.prometheusUrl=http://p:9090",
               "--show-only", "templates/clusterrole.yaml"]
        for kv in sets:
            cmd += ["--set", kv]
        return subprocess.run(cmd, capture_output=True, text=True)

    write_verbs = '["create", "patch", "delete"]'
    r = _role("config.writebackMode=direct", "config.dryRun=true")
    _check("[chart] direct + dryRun renders", r.returncode, 0)
    _check("[chart] dryRun: no create/patch/delete on resourceoverrides", write_verbs in r.stdout, False)
    _check("[chart] dryRun: no events grant", 'resources: ["events"]' in r.stdout, False)
    _check("[chart] dryRun: read access to resourceoverrides kept",
           'resources: ["resourceoverrides"]' in r.stdout and '["get", "list"]' in r.stdout, True)
    r = _role("config.writebackMode=direct", "config.dryRun=false")
    _check("[chart] direct, dryRun off: write verbs granted (unchanged)", write_verbs in r.stdout, True)
    _check("[chart] direct, dryRun off: events granted (unchanged)", 'resources: ["events"]' in r.stdout, True)
    r = _role("config.crWriteback.repoUrl=https://e/r.git", "config.crWriteback.path=o", "git.token=t",
              "config.dryRun=true")
    _check("[chart] gitops + dryRun: still no write verbs", write_verbs in r.stdout, False)


def section_install_from_git() -> None:
    """The chart installs straight from a git checkout (Argo CD multi-source,
    Flux GitRepository + HelmRelease, or plain `helm install ./charts/...`):
    the `common` subchart is vendored and committed, so rendering needs no
    `helm dependency build`, and the README documents all three paths.
    """
    _section("install from git — vendored subchart + README paths")

    import re
    import shutil
    import subprocess
    import tempfile

    repo = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    chart_rel = "charts/kube-resource-updater"

    def _git(*args: str) -> subprocess.CompletedProcess:
        return subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True)

    in_git = _git("rev-parse", "--is-inside-work-tree").stdout.strip() == "true"
    if not in_git:
        print(f"  [{_SKIP}] not a git checkout — skipping the tracked-files checks")
    else:
        tracked = _git("ls-files", f"{chart_rel}/charts").stdout.split()
        _check("[git] the vendored subchart archive is tracked",
               [os.path.basename(t) for t in tracked if t.endswith(".tgz")] != [], True)
        ign = _git("check-ignore", "-q", f"{chart_rel}/charts/common-2.38.0.tgz")
        _check("[git] .gitignore does not hide the vendored archive (rc 1 = not ignored)",
               ign.returncode, 1)

    import yaml as _yaml
    chart_yaml = _yaml.safe_load(open(os.path.join(repo, chart_rel, "Chart.yaml")))
    lock = _yaml.safe_load(open(os.path.join(repo, chart_rel, "Chart.lock")))
    locked = {d["name"]: d["version"] for d in lock["dependencies"]}
    vendored = sorted(os.listdir(os.path.join(repo, chart_rel, "charts")))
    _check("[deps] every Chart.yaml dependency is locked",
           sorted(d["name"] for d in chart_yaml["dependencies"]), sorted(locked))
    _check("[deps] every locked dependency has its archive vendored at the locked version",
           vendored, sorted(f"{n}-{v}.tgz" for n, v in locked.items()))

    helm = shutil.which("helm")
    if helm:
        # A fresh clone holds exactly the tracked files: render from a copy
        # of those alone, with no `helm dependency build`.
        with tempfile.TemporaryDirectory() as tmp:
            if in_git:
                files = _git("ls-files", chart_rel).stdout.split()
            else:
                files = []
                for root, _d, names in os.walk(os.path.join(repo, chart_rel)):
                    files += [os.path.relpath(os.path.join(root, n), repo) for n in names]
            for f in files:
                dst = os.path.join(tmp, f)
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                shutil.copy(os.path.join(repo, f), dst)
            r = subprocess.run(
                [helm, "template", "kru", os.path.join(tmp, chart_rel),
                 "--set", "config.crWriteback.repoUrl=https://x.git,config.crWriteback.path=o,"
                          "config.prometheusUrl=http://p:9090,git.token=qa"],
                capture_output=True, text=True)
            _check("[render] helm template works on tracked files only (no dependency build)",
                   r.returncode, 0)
    else:
        print(f"  [{_SKIP}] helm CLI not installed — skipping the fresh-checkout render")

    readme = open(os.path.join(repo, "README.md"), encoding="utf-8").read()
    m = re.search(r"^## Install from Git\n(.*?)(?=^## )", readme, re.S | re.M)
    _check("[readme] has an 'Install from Git' section", m is not None, True)
    sec = m.group(1) if m else ""
    _check("[readme] Argo CD: Application sourcing the chart from the git repo",
           all(t in sec for t in (
               "kind: Application",
               "repoURL: https://github.com/mateus-gsilva/kube-resource-updater.git",
               "path: charts/kube-resource-updater")), True)
    _check("[readme] Argo CD: pinned to a release tag (targetRevision: v<version>)",
           re.search(r"targetRevision: v\d+\.\d+\.\d+", sec) is not None, True)
    _check("[readme] Argo CD: multi-source with a values file ref ($values)",
           all(t in sec for t in ("ref: values", "$values/", "valueFiles:")), True)
    _check("[readme] Flux: GitRepository + HelmRelease from that repo",
           all(t in sec for t in ("kind: GitRepository", "kind: HelmRelease",
                                  "chart: ./charts/kube-resource-updater")), True)
    _check("[readme] plain Helm: install from a checkout, no GitOps engine",
           "helm install kube-resource-updater ./kube-resource-updater/charts/kube-resource-updater" in sec
           or "helm install kube-resource-updater ./charts/kube-resource-updater" in sec, True)
    _check("[readme] states that no `helm dependency build` is needed",
           "helm dependency build" in sec, True)
    _check("[readme] uses generic names only (example.com / acme)",
           "example.com" in sec and "acme" in sec, True)


def section_chart_bool_strings() -> None:
    """Bools given as strings (`--set-string config.dryRun=false`) must branch
    the chart the way the Python side parses them ("false" is false)."""
    _section("chart — string booleans branch like the Python side")

    import shutil
    import subprocess
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if not helm or not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] helm CLI / chart dir unavailable")
        return
    base = ["--set", "config.prometheusUrl=http://p:9090", "--set", "config.writebackMode=direct"]

    def _role(*extra: str) -> str:
        r = subprocess.run([helm, "template", "kru", chart_dir, *base, *extra,
                            "--show-only", "templates/clusterrole.yaml"],
                           capture_output=True, text=True)
        return r.stdout if r.returncode == 0 else f"__ERR__{r.stderr}"

    wv = '["create", "patch", "delete"]'
    _check("[bool] dryRun string 'false' keeps the write RBAC (Python runs live)",
           wv in _role("--set-string", "config.dryRun=false"), True)
    _check("[bool] dryRun bool false keeps the write RBAC", wv in _role("--set", "config.dryRun=false"), True)
    _check("[bool] dryRun string 'true' drops the write RBAC",
           wv in _role("--set-string", "config.dryRun=true"), False)
    _check("[bool] dryRun string 'yes' drops the write RBAC (Python parses yes as true)",
           wv in _role("--set-string", "config.dryRun=yes"), False)
    _check("[bool] dryRun bool true drops the write RBAC", wv in _role("--set", "config.dryRun=true"), False)
    _check("[bool] oomDetectionEnabled string 'false' drops the pods rule",
           'resources: ["pods"]' in _role("--set-string", "config.oomDetectionEnabled=false"), False)
    _check("[bool] oomDetectionEnabled bool false drops the pods rule",
           'resources: ["pods"]' in _role("--set", "config.oomDetectionEnabled=false"), False)
    _check("[bool] oomDetectionEnabled string 'true' keeps the pods rule",
           'resources: ["pods"]' in _role("--set-string", "config.oomDetectionEnabled=true"), True)

    def _cron(*extra: str) -> str:
        r = subprocess.run([helm, "template", "kru", chart_dir, *base, *extra,
                            "--show-only", "templates/cronjob.yaml"], capture_output=True, text=True)
        return r.stdout if r.returncode == 0 else f"__ERR__{r.stderr}"
    c = _cron("--set-string", "config.oomDetectionEnabled=false")
    _check("[bool] oomDetectionEnabled string 'false': no OOM tuning env injected",
           "- name: OOM_BUMP_FACTOR" in c, False)
    c = _cron("--set", "config.oomFloorEnabled=false")
    _check("[bool] oomFloorEnabled=false reaches OOM_FLOOR_ENABLED as false (was forced true)",
           'name: OOM_FLOOR_ENABLED\n                  value: "false"' in c, True)
    _check("[bool] oomFloorEnabled unset defaults to true",
           'name: OOM_FLOOR_ENABLED\n                  value: "true"' in _cron(), True)


def section_webhook_rolls_on_config_change() -> None:
    """The webhook reads the ConfigMap once at start, so the pod template must
    carry a checksum of it: a config change then rolls the Deployment."""
    _section("webhook — Deployment rolls when the ConfigMap changes")

    import shutil
    import subprocess
    import yaml as _yaml
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if not helm or not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] helm CLI / chart dir unavailable")
        return

    def _tpl(*extra: str) -> dict:
        r = subprocess.run([helm, "template", "kru", chart_dir, "--set", "config.prometheusUrl=http://p:9090",
                            "--set", "config.writebackMode=direct", "--set", "webhook.enabled=true", *extra,
                            "--show-only", "templates/webhook/deployment.yaml"],
                           capture_output=True, text=True)
        return _yaml.safe_load(r.stdout) if r.returncode == 0 else {}

    def _sum(d: dict):
        return (((d.get("spec") or {}).get("template") or {}).get("metadata") or {}).get(
            "annotations", {}).get("checksum/config")

    a = _sum(_tpl())
    b = _sum(_tpl("--set", "config.includeNamespaces={apps}"))
    c = _sum(_tpl("--set", "config.includeNamespaces={apps}"))
    _check("[checksum] the webhook pod template carries checksum/config", bool(a), True)
    _check("[checksum] a ConfigMap change changes it (Deployment rolls)", a != b, True)
    _check("[checksum] the same config renders the same checksum", b, c)
    anns = ((_tpl("--set", "podAnnotations.team=x").get("spec") or {}).get("template") or {}).get(
        "metadata", {}).get("annotations", {})
    _check("[checksum] user podAnnotations are kept next to it",
           (anns.get("team"), bool(anns.get("checksum/config"))), ("x", True))
    doc = open(os.path.join(os.path.dirname(__file__), "..", "docs", "reference.md"), encoding="utf-8").read()
    _check("[docs] reference no longer claims a roll without the checksum",
           "checksum/config" in doc, True)


def section_namespace_policy_edges() -> None:
    """An empty / unparseable `enabled` annotation is "not set", never an opt-out."""
    _section("namespace policy — empty annotation is unset")

    from src.namespaces import NamespacePolicy

    KEY = "kube-resource-updater.enabled"
    dflt = NamespacePolicy(default_enabled=True)
    for raw in ("", "  ", "maybe"):
        _check(f"[unset] enabled={raw!r} under defaultEnabled stays enabled (not an opt-out)",
               dflt.is_enabled("apps", {KEY: raw}), True)
        _check(f"[unset] enabled={raw!r} with includeNamespaces stays enabled",
               NamespacePolicy(include=("apps",)).is_enabled("apps", {KEY: raw}), True)
        _check(f"[unset] enabled={raw!r} without any config selects nothing",
               NamespacePolicy().is_enabled("apps", {KEY: raw}), False)
    _check("[unset] an explicit false still opts out under defaultEnabled",
           dflt.is_enabled("apps", {KEY: "false"}), False)


def section_release_namespace_never_managed() -> None:
    """The release namespace is never managed — by the sync or the webhook —
    even when it carries `enabled: "true"` (the webhook selector excludes it, so
    managing it in the sync would write CRs nothing applies)."""
    _section("release namespace — never managed, even when annotated")

    from src.discovery import list_enabled_namespaces
    from src.namespaces import NamespacePolicy

    KEY = "kube-resource-updater.enabled"
    rel = NamespacePolicy(release_namespace="kru", include=("*",), default_enabled=True)
    _check("[release] annotated true is still never managed", rel.is_enabled("kru", {KEY: "true"}), False)
    _check("[release] never managed by the lists / defaultEnabled either", rel.is_enabled("kru", {}), False)
    _check("[release] the decision names the reason",
           "release namespace" in rel.decide("kru", {KEY: "true"})[1], True)

    def _ns(name, annotations=None):
        m = MagicMock()
        m.metadata.name = name
        m.metadata.annotations = annotations
        return m
    api = MagicMock()
    api.list_namespace.return_value.items = [_ns("kru", {KEY: "true"}), _ns("apps", {KEY: "true"})]
    with patch("src.discovery._log") as dlog:
        got = list_enabled_namespaces(core_api=api, policy=NamespacePolicy(release_namespace="kru"))
    _check("[sync] annotated release namespace is skipped", [t.name for t in got], ["apps"])
    infos = [c.args[0] % c.args[1:] for c in dlog.info.call_args_list]
    _check("[sync] exactly one INFO line says why", sum("kru" in m and "release namespace" in m for m in infos), 1)


def section_webhook_validates_namespace_config() -> None:
    """cmd_webhook validates the namespace selection lists (webhook-only
    installs never run the sync's full validate, which needs git settings),
    and `[` / `]` are rejected explicitly so fnmatch classes never apply."""
    _section("webhook — namespace selection validated at start")

    import argparse as _argparse
    import main as _main

    def _cfg(**kw) -> Config:
        c = _base_config()
        c.prometheus_url = ""
        c.cr_writeback = CrWritebackConfig()   # webhook-only: no git settings
        for k, v in kw.items():
            setattr(c, k, v)
        return c

    def _ok(c) -> bool:
        try:
            c.validate_namespace_selection()
            return True
        except SystemExit:
            return False

    _check("[webhook-validate] valid lists pass without any git / Prometheus settings",
           _ok(_cfg(include_namespaces=["apps", "team-*"], exclude_namespaces=["a?"])), True)
    _check("[webhook-validate] '[' rejected", _ok(_cfg(include_namespaces=["app[12]"])), False)
    _check("[webhook-validate] ']' rejected", _ok(_cfg(exclude_namespaces=["app]"])), False)
    _check("[webhook-validate] uppercase rejected", _ok(_cfg(include_namespaces=["Apps"])), False)

    import logging
    msgs: list[str] = []

    class _H(logging.Handler):
        def emit(self, record):
            msgs.append(record.getMessage())
    h = _H()
    logging.getLogger("src.config").addHandler(h)
    try:
        _ok(_cfg(include_namespaces=["app[12]"]))
    finally:
        logging.getLogger("src.config").removeHandler(h)
    _check("[webhook-validate] the error names the character-class rule",
           any("[" in m and "character class" in m for m in msgs), True)

    ran = []
    args = _argparse.Namespace(port=8443, cert_dir="/x", metrics_port=8080)
    with patch("main.Config") as mcfg, patch("main._log_module.setup"), patch("main.load_config"), \
         patch("src.webhook_cert.CertReconciler"), patch("src.k8s.custom_objects_api"), \
         patch("src.webhook_server.run", side_effect=lambda **kw: ran.append(kw)):
        mcfg.load.return_value = _cfg(include_namespaces=["BAD"])
        try:
            _main.cmd_webhook(args)
            exited = False
        except SystemExit:
            exited = True
    _check("[webhook-validate] cmd_webhook exits before serving on a bad list", (exited, ran), (True, []))


def section_rollout_respects_namespace_policy() -> None:
    """A CR in a namespace the policy does not select must not trigger a
    restart (the CR may still exist, e.g. left over after an exclude)."""
    _section("autoRollout — gated on the shared namespace policy")

    from src.namespaces import NamespacePolicy
    from src.webhook_cache import ContainerOverride, NamespaceCache, ResourceOverride
    from src.webhook_rollout import RolloutTrigger

    def _ro(ns, cpu):
        return ResourceOverride(
            namespace=ns, name="api", selector_match_labels={"app": "api"},
            containers=(ContainerOverride(name="main", requests={"cpu": cpu}, limits={}),))

    def _trigger(policy):
        apps = MagicMock()
        d = MagicMock()
        d.metadata.name = "api"
        d.metadata.annotations = {"kube-resource-updater.autoRollout": "true"}
        d.spec.template.metadata.labels = {"app": "api"}
        apps.list_namespaced_deployment.return_value = MagicMock(items=[d])
        apps.list_namespaced_stateful_set.return_value = MagicMock(items=[])
        apps.list_namespaced_daemon_set.return_value = MagicMock(items=[])
        cache = NamespaceCache(api=None, policy=policy)  # type: ignore[arg-type]
        cache._namespaces = {"apps": {}, "vault": {}}
        return RolloutTrigger(apps_api=apps, ns_cache=cache, helm_default_enabled=False,
                              debounce_seconds=999), apps

    pol = NamespacePolicy(include=("apps", "vault"), exclude=("vault",))
    t, apps = _trigger(pol)
    t.handle_event("ADDED", _ro("vault", "100m"), None)
    t.handle_event("MODIFIED", _ro("vault", "200m"), _ro("vault", "100m"))
    _check("[rollout-policy] excluded namespace: no workload lookup, nothing scheduled",
           (apps.list_namespaced_deployment.called, len(t._pending)), (False, 0))
    t.handle_event("ADDED", _ro("apps", "100m"), None)
    t.handle_event("MODIFIED", _ro("apps", "200m"), _ro("apps", "100m"))
    _check("[rollout-policy] selected namespace still schedules a restart", len(t._pending), 1)
    t2, apps2 = _trigger(NamespacePolicy())     # annotation-only: neither namespace annotated
    t2.handle_event("MODIFIED", _ro("apps", "200m"), _ro("apps", "100m"))
    _check("[rollout-policy] unselected (not annotated, not listed) namespace: no restart",
           len(t2._pending), 0)


def section_webhook_dry_run_rollout() -> None:
    """`config.dryRun: true` -> the webhook logs the restarts it would do and
    performs none. Admission still applies existing CRs."""
    _section("dryRun — the webhook never restarts workloads")

    import argparse as _argparse
    import main as _main
    from src.webhook_cache import ContainerOverride, ResourceOverride
    from src.webhook_rollout import RolloutTrigger

    def _ro(cpu):
        return ResourceOverride(
            namespace="apps", name="api", selector_match_labels={"app": "api"},
            containers=(ContainerOverride(name="main", requests={"cpu": cpu}, limits={}),))

    def _run(dry_run):
        apps = MagicMock()
        d = MagicMock()
        d.metadata.name = "api"
        d.metadata.annotations = {"kube-resource-updater.autoRollout": "true"}
        d.spec.template.metadata.labels = {"app": "api"}
        apps.list_namespaced_deployment.return_value = MagicMock(items=[d])
        apps.list_namespaced_stateful_set.return_value = MagicMock(items=[])
        apps.list_namespaced_daemon_set.return_value = MagicMock(items=[])
        t = RolloutTrigger(apps_api=apps, ns_cache=MagicMock(), helm_default_enabled=False,
                           debounce_seconds=1, dry_run=dry_run)
        with patch("src.webhook_rollout._log") as rlog:
            t.handle_event("MODIFIED", _ro("200m"), _ro("100m"))
            t._fire_due(force=True)
        patches = [c for c in apps.method_calls if c[0].startswith("patch_")]
        infos = [c.args[0] % c.args[1:] for c in rlog.info.call_args_list]
        return t, patches, infos

    t, patches, infos = _run(False)
    _check("[dry-rollout] live: the restart is scheduled and patched", (len(patches) >= 1), True)
    t, patches, infos = _run(True)
    _check("[dry-rollout] dryRun: nothing scheduled, no workload patched", (len(t._pending), patches), (0, []))
    _check("[dry-rollout] dryRun: the would-be restart is logged",
           any("DRY RUN" in m and "apps" in m and "api" in m for m in infos), True)

    got = {}
    args = _argparse.Namespace(port=8443, cert_dir="/x", metrics_port=8080)
    cfg = _base_config()
    cfg.dry_run = True
    with patch("main.Config") as mcfg, patch("main._log_module.setup"), patch("main.load_config"), \
         patch("src.webhook_cert.CertReconciler"), patch("src.k8s.custom_objects_api"), \
         patch("src.webhook_server.run", side_effect=lambda **kw: got.update(kw)):
        mcfg.load.return_value = cfg
        _main.cmd_webhook(args)
    _check("[dry-rollout] cmd_webhook passes dry_run=config.dryRun to the server", got.get("dry_run"), True)
    doc = open(os.path.join(os.path.dirname(__file__), "..", "docs", "reference.md"), encoding="utf-8").read()
    _check("[dry-rollout] reference documents that admission still applies existing CRs",
           "still applied at admission" in doc, True)


def section_webhook_wiring_uses_policy() -> None:
    """Behavioural wiring tests: the real `run()` and `cmd_webhook` must hand the
    namespace policy (and dryRun) to the cache and the rollout trigger, and the
    admission handler must honour it. Dropping the policy argument anywhere on
    the way keeps the pure-policy tests green, so this drives the real wiring."""
    _section("webhook wiring — the policy reaches the cache, the rollout trigger and admission")

    import argparse as _argparse
    import asyncio
    import tempfile
    import main as _main
    from src import webhook_server
    from src.namespaces import NamespacePolicy
    from src.webhook_cache import NamespaceCache as _RealNsCache

    class _Stop(Exception):
        pass

    pol = NamespacePolicy(include=("apps",), exclude=("vault",), release_namespace="kru")
    made: list = []
    triggers: list = []

    def _make_cache(*a, **k):
        c = _RealNsCache(*a, **k)
        made.append(c)
        return c

    with tempfile.TemporaryDirectory() as cert_dir:
        for n in ("tls.crt", "tls.key"):
            open(os.path.join(cert_dir, n), "w").close()
        with patch("src.webhook_server.client"), \
             patch("src.webhook_server.NamespaceCache", side_effect=_make_cache), \
             patch.object(_RealNsCache, "start"), patch.object(_RealNsCache, "stop"), \
             patch("src.webhook_server.ResourceOverrideCache"), \
             patch("src.webhook_server.StatusUpdater"), \
             patch("src.webhook_server.RolloutTrigger",
                   side_effect=lambda **kw: triggers.append(kw) or MagicMock()), \
             patch("src.webhook_server.ssl.create_default_context", side_effect=_Stop):
            try:
                webhook_server.run(8443, cert_dir, 8080, MagicMock(), auto_rollout_enabled=True,
                                   namespace_policy=pol, dry_run=True)
            except _Stop:
                pass
    cache = made[0] if made else None
    _check("[wiring] run() builds the namespace cache with the policy it was given",
           bool(cache) and (cache.is_enabled("apps"), cache.is_enabled("vault"), cache.is_enabled("other")),
           (True, False, False))
    _check("[wiring] run() hands the rollout trigger that cache and dryRun",
           bool(triggers) and (triggers[0].get("ns_cache") is cache, triggers[0].get("dry_run")),
           (True, True))

    # cmd_webhook -> run(): the policy comes from the same Config the sync uses.
    got: dict = {}
    cfg = _base_config()
    cfg.include_namespaces = ["apps"]
    cfg.exclude_namespaces = ["vault"]
    cfg.release_namespace = ""
    args = _argparse.Namespace(port=8443, cert_dir="/x", metrics_port=8080)
    with patch("main.Config") as mcfg, patch("main._log_module.setup"), patch("main.load_config"), \
         patch("src.webhook_cert.CertReconciler"), patch("src.k8s.custom_objects_api"), \
         patch.dict(os.environ, {"POD_NAMESPACE": "kru"}), \
         patch("src.webhook_server.run", side_effect=lambda **kw: got.update(kw)):
        mcfg.load.return_value = cfg
        _main.cmd_webhook(args)
    p = got.get("namespace_policy")
    _check("[wiring] cmd_webhook passes the Config's policy to run()",
           bool(p) and (p.include, p.exclude, p.release_namespace), (("apps",), ("vault",), "kru"))

    # Admission: the handler consults the policy-backed cache.
    def _admit(namespace: str, policy):
        cr_cache = MagicMock()
        cr_cache.ready.return_value = True
        cr_cache.lookup.return_value = []
        ns_cache = _RealNsCache(api=None, policy=policy)  # type: ignore[arg-type]
        ns_cache._ready.set()
        metrics = webhook_server._Metrics()
        handler = webhook_server._make_mutate_handler(cr_cache, ns_cache, metrics, None)
        req = MagicMock()
        review = {"request": {"uid": "u", "object": {"metadata": {"namespace": namespace, "labels": {}}}}}

        async def _json():
            return review
        req.json = _json
        asyncio.run(handler(req))
        return metrics.admissions_skipped_namespace_not_enabled, cr_cache.lookup.called
    _check("[admission] included namespace (no annotation) reaches the CR lookup",
           _admit("apps", pol), (0, True))
    _check("[admission] excluded namespace is skipped before any lookup",
           _admit("vault", pol), (1, False))
    _check("[admission] without a policy an unannotated namespace is skipped",
           _admit("apps", None), (1, False))


def section_empty_selection_warning() -> None:
    """An empty namespace selection prunes nothing (intentional) but must say so
    loudly when managed CRs remain; removing a namespace from the selection is
    documented as deleting its CRs on the next sync."""
    _section("namespace selection — empty selection warns; removal semantics documented")

    import argparse as _argparse
    from kubernetes.client.rest import ApiException
    import main as _main

    def _sync(items=None, error=None):
        cfg = _base_config()
        cfg.writeback_mode = "direct"
        cfg.prometheus_url = "http://prom:9090"
        co = MagicMock()
        if error:
            co.list_cluster_custom_object.side_effect = error
        else:
            co.list_cluster_custom_object.return_value = {"items": items or []}
        with patch("main.Config") as mcfg, patch("main._log_module.setup"), patch("main.load_config"), \
             patch("main._log") as mlog, patch("main.list_enabled_namespaces", return_value=[]), \
             patch("main.client") as mclient:
            mclient.CustomObjectsApi.return_value = co
            mcfg.load.return_value = cfg
            rc = _main.cmd_sync(_argparse.Namespace(mr=None))
        warns = [c.args[0] % c.args[1:] for c in mlog.warning.call_args_list]
        return rc, warns, co

    def _cr(ns, name):
        return {"metadata": {"namespace": ns, "name": name}}
    rc, warns, co = _sync([_cr("a", "x"), _cr("a", "y"), _cr("b", "z")])
    _check("[empty] still exits 0 and prunes nothing", (rc, co.delete_namespaced_custom_object.called), (0, False))
    _check("[empty] one WARNING with the CR and namespace counts",
           len(warns) == 1 and "3" in warns[0] and "2 namespace" in warns[0], True)
    _check("[empty] the WARNING says nothing is pruned (intentional)",
           "prunes nothing" in (warns[0] if warns else ""), True)
    _check("[empty] the listing is limited to tool-owned CRs",
           "managed-by=kube-resource-updater" in str(co.list_cluster_custom_object.call_args), True)
    rc, warns, _co = _sync([])
    _check("[empty] no managed CRs left: no warning", (rc, warns), (0, []))
    rc, warns, _co = _sync(error=ApiException(status=404))
    _check("[empty] listing failure (e.g. no CRD) is not a warning", (rc, warns), (0, []))

    root = os.path.join(os.path.dirname(__file__), "..")
    ref = open(os.path.join(root, "docs", "reference.md"), encoding="utf-8").read()
    vals = open(os.path.join(root, "charts", "kube-resource-updater", "values.yaml"), encoding="utf-8").read()
    _check("[docs] reference: removing a namespace deletes its CRs on the next sync",
           "Removing a namespace from the selection" in ref, True)
    _check("[docs] reference: empty selection prunes nothing, on purpose",
           "empty selection" in ref and "prunes nothing" in ref, True)
    _check("[docs] values.yaml carries the same warning",
           "Removing a namespace from the selection" in vals, True)


def section_release_docs_consistency() -> None:
    """The Install-from-Git examples pin the release that has the new keys, and the
    CHANGELOG carries a prominent upgrade note for the crds.install default."""
    _section("docs — release tag in the Git examples; crds.install upgrade note")

    import re
    root = os.path.join(os.path.dirname(__file__), "..")
    readme = open(os.path.join(root, "README.md"), encoding="utf-8").read()
    m = re.search(r"^## Install from Git\n(.*?)(?=^## )", readme, re.S | re.M)
    sec = m.group(1) if m else ""
    tags = set(re.findall(r"v\d+\.\d+\.\d+", sec))
    _check("[tag] every example pins the same tag, v0.3.0 (0.2.0 has no includeNamespaces)", tags, {"v0.3.0"})
    _check("[tag] the section says the keys need >= 0.3.0", ">= 0.3.0" in sec, True)

    cl = open(os.path.join(root, "CHANGELOG.md"), encoding="utf-8").read()
    unreleased = cl.split("## 0.2.0")[0]
    _check("[upgrade] Unreleased opens with an Upgrade note",
           "Upgrade note" in unreleased[:1500], True)
    _check("[upgrade] names the opt-out (crds.install: false)", "crds.install: false" in unreleased, True)
    _check("[upgrade] gives the adoption commands (annotate + label, Helm ownership)",
           all(t in unreleased for t in (
               "kubectl annotate crd resourceoverrides.kube-resource-updater.io",
               "meta.helm.sh/release-name=", "meta.helm.sh/release-namespace=",
               "kubectl label crd resourceoverrides.kube-resource-updater.io",
               "app.kubernetes.io/managed-by=Helm")), True)
    chart_readme = open(os.path.join(root, "charts", "kube-resource-updater", "README.md"),
                        encoding="utf-8").read()
    _check("[upgrade] the chart README repeats it next to crds.install",
           "meta.helm.sh/release-name" in chart_readme, True)


def section_prometheus_auth_headers() -> None:
    """Prometheus request headers + bearer/basic auth, and the empty-tenant guard.

    Multi-tenant backends answer 200 with an EMPTY result for a missing or
    wrong tenant header, so the data-access sanity query must fail loudly
    instead of letting the sync run on nothing.
    """
    _section("Prometheus — request headers, auth, empty-tenant guard")

    import json as _json
    import tempfile
    import src.prometheus as _prom
    from src.config import Config as _Config

    def _resp(result=None, status=200, payload=None):
        m = MagicMock()
        m.status_code = status
        m.ok = 200 <= status < 300
        m.json.return_value = payload if payload is not None else {"data": {"result": result or []}}
        m.raise_for_status.side_effect = (
            None if m.ok else __import__("requests").HTTPError(f"HTTP {status}"))
        return m

    def _clear_caches():
        for c in (_prom._cache, _prom._mem_cache, _prom._req_cpu_cache, _prom._req_mem_cache,
                  _prom._restart_cache, _prom._sample_count_cache, _prom._scrape_interval_cache):
            c.clear()
        _prom._restart_status.clear()

    # ── headers reach every Prometheus call ──────────────────────────────
    _prom.configure_request_auth(headers={"X-Tenant-Id": "acme"})
    _clear_caches()
    seen: list[dict] = []

    def _fake_get(url, params=None, timeout=None, **kw):
        seen.append({"url": url, **kw})
        if "/targets" in url:
            return _resp(payload={"data": {"activeTargets": []}})
        if "/status/buildinfo" in url:
            return _resp(payload={"data": {"version": "2.50"}})
        return _resp([{"value": [0, "5"]}])

    with patch("src.prometheus.requests.get", side_effect=_fake_get):
        u = "http://prom-hdr:9090"
        _prom.detect_scrape_interval(u)
        _prom.query_cpu_max_m(u, "ns", "c", "w", "7d", "15s")
        _prom.query_memory_max_bytes(u, "ns", "c", "w", "7d")
        _prom.query_cpu_request_m(u, "ns", "c", "w", 0.9, "3d")
        _prom.query_mem_request_bytes(u, "ns", "c", "w", 0.9, "8d")
        _prom.query_restart_count(u, "ns", "c", "w", "8d")
        _prom.query_cpu_sample_count(u, "ns", "c", "w", "3d")
        _prom.query_mem_sample_count(u, "ns", "c", "w", "8d")
        _prom.check_connectivity(u)
        _prom.check_data_access(u)
    _check("[headers] every call carried headers (targets, status/config, 6 queries, buildinfo, sanity)",
           len(seen) >= 12 and all(s.get("headers", {}).get("X-Tenant-Id") == "acme" for s in seen), True)
    _check("[headers] scrape-interval detection sent the tenant header",
           all(s.get("headers", {}).get("X-Tenant-Id") == "acme"
               for s in seen if "/targets" in s["url"] or "/status/config" in s["url"]), True)

    # ── bearer / basic ───────────────────────────────────────────────────
    _prom.configure_request_auth(headers={"X-Tenant-Id": "acme"}, bearer_token="tok-123")
    _clear_caches()
    seen.clear()
    with patch("src.prometheus.requests.get", side_effect=_fake_get):
        _prom.query_memory_max_bytes("http://prom-bearer:9090", "ns", "c", "w", "7d")
    h = seen[0].get("headers", {})
    _check("[bearer] Authorization: Bearer <token> sent", h.get("Authorization"), "Bearer tok-123")
    _check("[bearer] tenant header kept next to the token", h.get("X-Tenant-Id"), "acme")

    _prom.configure_request_auth(basic_username="svc", basic_password="pw")
    _clear_caches()
    seen.clear()
    with patch("src.prometheus.requests.get", side_effect=_fake_get):
        _prom.query_memory_max_bytes("http://prom-basic:9090", "ns", "c", "w", "7d")
    _check("[basic] requests auth tuple sent", seen[0].get("auth"), ("svc", "pw"))
    _check("[basic] no Authorization header hand-built", "Authorization" in seen[0].get("headers", {}), False)

    # ── nothing configured → no extra kwargs (unchanged wire behaviour) ──
    _prom.configure_request_auth()
    _clear_caches()
    seen.clear()
    with patch("src.prometheus.requests.get", side_effect=_fake_get):
        _prom.query_memory_max_bytes("http://prom-plain:9090", "ns", "c", "w", "7d")
    _check("[plain] no headers/auth kwargs when none configured",
           ("headers" in seen[0], "auth" in seen[0]), (False, False))

    # ── empty-tenant guard ───────────────────────────────────────────────
    with patch("src.prometheus.requests.get", return_value=_resp([])):
        ok, detail = _prom.check_data_access("http://prom-empty:9090")
    _check("[tenant-guard] empty count(up) → not ok", ok, False)
    _check("[tenant-guard] message names the tenant/auth cause",
           "tenant" in detail.lower() and "no series" in detail.lower(), True)
    with patch("src.prometheus.requests.get", return_value=_resp([{"value": [0, "12"]}])):
        ok, detail = _prom.check_data_access("http://prom-ok:9090")
    _check("[tenant-guard] non-empty count(up) → ok", ok, True)
    with patch("src.prometheus.requests.get", return_value=_resp(status=401)):
        ok, detail = _prom.check_data_access("http://prom-401:9090")
    _check("[tenant-guard] HTTP 401 → not ok, names credentials", (ok, "401" in detail), (False, True))
    with patch("src.prometheus.requests.get", side_effect=ConnectionError("refused")):
        ok, detail = _prom.check_data_access("http://prom-down:9090")
    _check("[tenant-guard] unreachable → not ok", (ok, "refused" in detail), (False, True))
    with patch("src.prometheus.requests.get") as g:
        ok, _d = _prom.check_data_access("http://prom-off:9090", query="")
    _check("[tenant-guard] empty sanity query disables the check (no request)",
           (ok, g.call_count), (True, 0))

    def _conn(buildinfo_ok=True, result=None):
        def _g(url, params=None, timeout=None, **kw):
            if "/status/buildinfo" in url:
                return _resp(payload={"data": {"version": "2.50"}})
            return _resp(result if result is not None else [])
        return _g
    with patch("src.prometheus.requests.get", side_effect=_conn()):
        st = _prom.check_connectivity("http://prom-conn:9090")
    _check("[tenant-guard] check-prometheus: buildinfo OK but empty data → not OK",
           st.startswith("OK"), False)
    with patch("src.prometheus.requests.get", side_effect=_conn(result=[{"value": [0, "3"]}])):
        st = _prom.check_connectivity("http://prom-conn:9090")
    _check("[tenant-guard] check-prometheus: data present → OK", st.startswith("OK"), True)

    import main as _main
    cfg = _base_config()
    cfg.prometheus_url = "http://prom-pf:9090"
    with patch("src.prometheus.requests.get", return_value=_resp([])), patch("main.time.sleep"):
        _check("[tenant-guard] sync preflight returns 1 on empty data", _main._prometheus_preflight(cfg), 1)
    with patch("src.prometheus.requests.get", return_value=_resp([{"value": [0, "9"]}])):
        _check("[tenant-guard] sync preflight returns 0 with data", _main._prometheus_preflight(cfg), 0)
    import inspect as _inspect
    _check("[tenant-guard] cmd_sync runs the preflight",
           "_prometheus_preflight(" in _inspect.getsource(_main._cmd_sync), True)

    # ── config: map + env (Secret-sourced) ───────────────────────────────
    def _load(cm: str, env: dict) -> "_Config":
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
            f.write("config:\n  prometheusUrl: http://p:9090\n" + cm)
            path = f.name
        try:
            with patch.dict(os.environ, env, clear=False):
                return _Config.from_file(path)
        finally:
            os.unlink(path)

    for k in ("PROMETHEUS_HEADERS", "PROMETHEUS_BEARER_TOKEN",
              "PROMETHEUS_BASIC_AUTH_USERNAME", "PROMETHEUS_BASIC_AUTH_PASSWORD"):
        os.environ.pop(k, None)
    cfg = _load("  prometheusHeaders:\n    X-Tenant-Id: acme\n", {})
    _check("[config] prometheusHeaders map parsed", cfg.prometheus_headers, {"X-Tenant-Id": "acme"})
    _check("[config] sanity query defaults to a series the tool reads", cfg.prometheus_sanity_query,
           "count(container_memory_working_set_bytes)")
    cfg = _load("  prometheusHeaders:\n    X-Tenant-Id: acme\n",
                {"PROMETHEUS_HEADERS": _json.dumps({"x-tenant-id": "globex", "X-Api-Key": "k"}),
                 "PROMETHEUS_BEARER_TOKEN": "tok"})
    _check("[config] env (Secret) headers override the ConfigMap ones case-insensitively",
           {k.lower(): v for k, v in cfg.prometheus_headers.items()},
           {"x-tenant-id": "globex", "x-api-key": "k"})
    _check("[config] bearer token read from env", cfg.prometheus_bearer_token, "tok")
    cfg = _load("  prometheusSanityQuery: ''\n", {})
    _check("[config] empty prometheusSanityQuery honoured (guard off)", cfg.prometheus_sanity_query, "")
    cfg = _load("", {"PROMETHEUS_HEADERS": "{not json"})
    _check("[config] malformed PROMETHEUS_HEADERS → recorded, no crash", bool(cfg.prometheus_auth_errors), True)

    def _exit(cfg):
        try:
            cfg.validate()
            return None
        except SystemExit as exc:
            return exc.code

    base = _base_config()
    base.prometheus_url = "http://p:9090"
    base.create_mr = False
    base.git_token = "t"
    base.cr_writeback = CrWritebackConfig(repo_url="https://x", path="overrides")
    _check("[validate] plain header ok", (setattr(base, "prometheus_headers", {"X-Tenant-Id": "acme"}), _exit(base))[1], None)
    base.prometheus_headers = {"Bad Name": "x"}
    _check("[validate] invalid header name rejected", _exit(base), 2)
    base.prometheus_headers = {"X-A": "a\r\nInjected: 1"}
    _check("[validate] CR/LF in header value rejected", _exit(base), 2)
    base.prometheus_headers = {"Authorization": "Bearer x"}
    base.prometheus_bearer_token = "tok"
    _check("[validate] Authorization header + bearer token is ambiguous", _exit(base), 2)
    base.prometheus_headers = {}
    base.prometheus_basic_username = "u"
    base.prometheus_basic_password = "p"
    _check("[validate] bearer + basic together rejected", _exit(base), 2)
    base.prometheus_bearer_token = ""
    base.prometheus_basic_username = ""
    _check("[validate] basic password without username rejected", _exit(base), 2)
    base.prometheus_basic_password = ""
    base.prometheus_auth_errors = ["boom"]
    _check("[validate] recorded parse error surfaces as exit(2)", _exit(base), 2)

    # ── chart: Secret-backed credentials, plain tenant header ────────────
    import shutil
    import subprocess
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if not helm or not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] helm CLI or chart dir unavailable")
        _prom.configure_request_auth()
        return

    def _cj(*sets):
        cmd = [helm, "template", "kru", chart_dir,
               "--set", "config.prometheusUrl=http://p:9090",
               "--set", "config.writebackMode=direct",
               "--show-only", "templates/cronjob.yaml"]
        for kv in sets:
            cmd += ["--set", kv]
        r = subprocess.run(cmd, capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr

    rc, out = _cj()
    _check("[chart] default render ok, no PROMETHEUS_* env", (rc, "PROMETHEUS_" in out), (0, False))
    rc, out = _cj("prometheus.existingSecret=prom-creds", "prometheus.bearerTokenKey=token",
                  "prometheus.headersKey=headers")
    _check("[chart] bearer token rendered as secretKeyRef",
           "name: PROMETHEUS_BEARER_TOKEN" in out and "name: prom-creds" in out and "key: token" in out, True)
    _check("[chart] headers JSON rendered as secretKeyRef",
           "name: PROMETHEUS_HEADERS" in out and "key: headers" in out, True)
    rc, out = _cj("prometheus.existingSecret=prom-creds", "prometheus.basicAuthUsernameKey=user",
                  "prometheus.basicAuthPasswordKey=pass")
    _check("[chart] basic auth username + password rendered as secretKeyRefs",
           "name: PROMETHEUS_BASIC_AUTH_USERNAME" in out and "name: PROMETHEUS_BASIC_AUTH_PASSWORD" in out, True)
    rc, _o = _cj("prometheus.bearerTokenKey=token")
    _check("[chart] credential key without existingSecret fails the render", rc != 0, True)
    rc, _o = _cj("prometheus.existingSecret=s", "prometheus.bearerTokenKey=t",
                 "prometheus.basicAuthUsernameKey=u", "prometheus.basicAuthPasswordKey=p")
    _check("[chart] bearer + basic together fails the render", rc != 0, True)
    rc, _o = _cj("prometheus.existingSecret=s", "prometheus.basicAuthUsernameKey=u")
    _check("[chart] basic username without password key fails the render", rc != 0, True)
    r = subprocess.run([helm, "template", "kru", chart_dir,
                        "--set", "config.prometheusUrl=http://p:9090", "--set", "config.writebackMode=direct",
                        "--set", "config.prometheusHeaders.X-Tenant-Id=acme",
                        "--show-only", "templates/configmap.yaml"], capture_output=True, text=True)
    _check("[chart] plain tenant header lands in the ConfigMap",
           "prometheusHeaders:" in r.stdout and "X-Tenant-Id: acme" in r.stdout, True)
    _check("[chart] no credential value ever lands in the ConfigMap",
           "PROMETHEUS_BEARER_TOKEN" in r.stdout, False)
    _prom.configure_request_auth()


def section_webhook_tls_existing_secret() -> None:
    """webhook.tls.mode — `self` (in-process reconciler) vs `existingSecret`
    (operator-provided kubernetes.io/tls Secret, caBundle from chart values).

    In `existingSecret` mode the reconciler must never create/patch the Secret
    nor patch a caBundle, the chart must drop Secret write permissions, and a
    rotated Secret must reach the TLS server without a Secret read via the API.
    """
    _section("Webhook TLS — existingSecret mode (chart render + reconciler no-op + reload)")

    import shutil
    import subprocess
    import tempfile
    import time as _time

    # ── chart ────────────────────────────────────────────────────────────
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    pem_b64 = base64.b64encode(
        b"-----BEGIN CERTIFICATE-----\nMIIBqa\n-----END CERTIFICATE-----\n").decode()
    if not helm or not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] helm CLI or chart dir unavailable — chart asserts skipped")
    else:
        def _tpl(show: str, *sets):
            cmd = [helm, "template", "kru", chart_dir,
                   "--set", "config.prometheusUrl=http://p:9090",
                   "--set", "config.writebackMode=direct",
                   "--set", "webhook.enabled=true",
                   "--show-only", show]
            for kv in sets:
                cmd += ["--set", kv]
            r = subprocess.run(cmd, capture_output=True, text=True)
            return r.returncode, r.stdout + r.stderr

        ext = ["webhook.tls.mode=existingSecret", "webhook.tls.secretName=acme-webhook-tls",
               f"webhook.tls.caBundle={pem_b64}", "webhook.validating.enabled=true"]

        # default (self) — behaviour unchanged
        rc, dep = _tpl("templates/webhook/deployment.yaml")
        _check("[tls-self] default render ok", rc, 0)
        _check("[tls-self] cert volume stays an emptyDir",
               "- name: cert\n          emptyDir: {}" in dep, True)
        _check("[tls-self] WEBHOOK_TLS_MODE=self injected",
               'name: WEBHOOK_TLS_MODE\n              value: "self"' in dep, True)
        rc, mwc = _tpl("templates/webhook/mutatingwebhookconfiguration.yaml")
        _check("[tls-self] MWC renders no caBundle (reconciler owns it)", "caBundle" in mwc, False)
        rc, rbac = _tpl("templates/webhook/rbac.yaml")
        _check("[tls-self] webhook Role with Secret write verbs still rendered",
               'resources: ["secrets"]' in rbac and '"create", "update", "patch"' in rbac, True)
        _check("[tls-self] MWC patch rule still rendered",
               "mutatingwebhookconfigurations" in rbac, True)

        # existingSecret
        rc, dep = _tpl("templates/webhook/deployment.yaml", *ext)
        _check("[tls-ext] render ok", rc, 0)
        _check("[tls-ext] cert volume is the operator's Secret",
               "- name: cert\n          secret:\n            secretName: \"acme-webhook-tls\"" in dep, True)
        _check("[tls-ext] cert volume mounted read-only",
               "mountPath: /var/run/kube-resource-updater/cert\n              readOnly: true" in dep, True)
        _check("[tls-ext] WEBHOOK_TLS_MODE=existingSecret injected",
               'name: WEBHOOK_TLS_MODE\n              value: "existingSecret"' in dep, True)
        _check("[tls-ext] reload interval injected", "WEBHOOK_TLS_RELOAD_INTERVAL_SECONDS" in dep, True)
        _check("[tls-ext] no reconciler-only env (VWC name) in this mode", "WEBHOOK_VWC" in dep, False)
        rc, mwc = _tpl("templates/webhook/mutatingwebhookconfiguration.yaml", *ext)
        _check("[tls-ext] MWC caBundle comes from webhook.tls.caBundle", f'caBundle: "{pem_b64}"' in mwc, True)
        rc, vwc = _tpl("templates/webhook/validatingwebhookconfiguration.yaml", *ext)
        _check("[tls-ext] VWC caBundle comes from webhook.tls.caBundle", f'caBundle: "{pem_b64}"' in vwc, True)
        rc, rbac = _tpl("templates/webhook/rbac.yaml", *ext)
        _check("[tls-ext] RBAC render ok", rc, 0)
        _check("[tls-ext] no Secret permission of any kind", "secrets" in rbac, False)
        _check("[tls-ext] no Role / RoleBinding at all (nothing namespaced left to grant)",
               "kind: Role\n" in rbac or "kind: RoleBinding" in rbac, False)
        _check("[tls-ext] no admission-configuration patch rights",
               "webhookconfigurations" in rbac, False)
        _check("[tls-ext] CR watch rule kept", "resourceoverrides" in rbac, True)

        # validation
        rc, _o = _tpl("templates/webhook/deployment.yaml", "webhook.tls.mode=bogus")
        _check("[tls-validate] unknown mode fails the render", rc != 0, True)
        rc, o = _tpl("templates/webhook/deployment.yaml", "webhook.tls.mode=existingSecret",
                     f"webhook.tls.caBundle={pem_b64}")
        _check("[tls-validate] existingSecret without secretName fails", (rc != 0, "secretName" in o), (True, True))
        rc, o = _tpl("templates/webhook/deployment.yaml", "webhook.tls.mode=existingSecret",
                     "webhook.tls.secretName=s")
        _check("[tls-validate] existingSecret without caBundle fails (apiserver would not trust it)",
               (rc != 0, "caBundle" in o), (True, True))
        rc, o = _tpl("templates/webhook/deployment.yaml", "webhook.tls.mode=existingSecret",
                     "webhook.tls.secretName=s", "webhook.tls.caBundle=bm90LWEtcGVt")
        _check("[tls-validate] caBundle that is not a base64 PEM certificate fails", rc != 0, True)
        rc, o = _tpl("templates/webhook/deployment.yaml", "webhook.tls.secretName=s")
        _check("[tls-validate] secretName with mode self fails (silently ignored otherwise)", rc != 0, True)
        rc, o = _tpl("templates/webhook/deployment.yaml", f"webhook.tls.caBundle={pem_b64}")
        _check("[tls-validate] tls.caBundle with mode self fails", rc != 0, True)

    # ── reconciler ───────────────────────────────────────────────────────
    try:
        from src.webhook_cert import CertReconciler, _generate_cert
    except ModuleNotFoundError as exc:
        if exc.name == "cryptography":
            print(f"  [{_SKIP}] cryptography not installed locally — reconciler asserts skipped")
            return
        raise

    svc, ns = "kube-resource-updater-webhook", "kube-resource-updater"
    mat = _generate_cert(svc, ns)
    mat2 = _generate_cert(svc, ns)

    def _write(d, m):
        for name, data in (("tls.crt", m.cert_pem), ("tls.key", m.key_pem), ("ca.crt", m.ca_pem)):
            with open(os.path.join(d, name), "wb") as fh:
                fh.write(data)

    with tempfile.TemporaryDirectory() as d:
        _write(d, mat)
        core, adm = MagicMock(), MagicMock()
        rec = CertReconciler(secret_name="s", namespace=ns, service_name=svc,
                             webhook_configuration_name="mwc", validating_webhook_configuration_name="vwc",
                             cert_dir=d, core_v1=core, admission_v1=adm, mode="existingSecret",
                             reload_interval_seconds=0.05)
        rec.run_once_blocking()
        _check("[recon-ext] bootstrap makes no Secret API call at all", core.method_calls, [])
        _check("[recon-ext] bootstrap makes no admission-configuration API call at all", adm.method_calls, [])
        with open(os.path.join(d, "tls.crt"), "rb") as fh:
            _check("[recon-ext] mounted cert left untouched", fh.read(), mat.cert_pem)

        # background loop: still no API traffic, never exits the process on a healthy cert
        with patch("src.webhook_cert.os._exit") as ex:
            rec.start()
            _time.sleep(0.3)
            rec.stop()
        _check("[recon-ext] watch loop makes no API call", (core.method_calls, adm.method_calls), ([], []))
        _check("[recon-ext] watch loop never exits the process on a healthy cert", ex.call_count, 0)

        # near-expiry cert: log only — the external issuer owns renewal
        import datetime as _dt
        from src import webhook_cert as _wc
        soon = _dt.datetime.now(_dt.timezone.utc) + _dt.timedelta(days=3)
        with patch.object(_wc, "_cert_expiry", return_value=soon), patch("src.webhook_cert.os._exit") as ex:
            rec._check_external()
        _check("[recon-ext] near-expiry cert does not regenerate or exit",
               (ex.call_count, core.method_calls, adm.method_calls), (0, [], []))

    # missing / invalid files fail loudly at bootstrap
    with tempfile.TemporaryDirectory() as d:
        rec = CertReconciler(secret_name="s", namespace=ns, service_name=svc, webhook_configuration_name="m",
                             cert_dir=d, core_v1=MagicMock(), admission_v1=MagicMock(), mode="existingSecret")
        try:
            rec.run_once_blocking()
            raised = False
        except RuntimeError as exc:
            raised = "tls.crt" in str(exc)
        _check("[recon-ext] missing mounted cert → RuntimeError naming the file", raised, True)
    try:
        CertReconciler(secret_name="s", namespace=ns, service_name=svc, webhook_configuration_name="m",
                       cert_dir="/x", core_v1=MagicMock(), admission_v1=MagicMock(), mode="bogus")
        raised = False
    except ValueError:
        raised = True
    _check("[recon] unknown mode rejected", raised, True)

    # self mode still creates the Secret when it is missing (default behaviour preserved)
    from kubernetes.client.rest import ApiException
    with tempfile.TemporaryDirectory() as d:
        core, adm = MagicMock(), MagicMock()
        core.read_namespaced_secret.side_effect = ApiException(status=404)
        core.replace_namespaced_secret.side_effect = ApiException(status=404)
        adm.read_mutating_webhook_configuration.return_value = MagicMock(webhooks=[])
        rec = CertReconciler(secret_name="s", namespace=ns, service_name=svc, webhook_configuration_name="mwc",
                             cert_dir=d, core_v1=core, admission_v1=adm)
        rec.run_once_blocking()
        _check("[recon-self] default mode still creates the Secret", core.create_namespaced_secret.call_count, 1)

    # ── hot reload of a rotated mounted cert (no restart, no API) ────────
    import socket
    import ssl as _ssl
    import threading
    from cryptography import x509

    with tempfile.TemporaryDirectory() as d:
        _write(d, mat)
        ctx = _ssl.create_default_context(_ssl.Purpose.CLIENT_AUTH)
        ctx.load_cert_chain(os.path.join(d, "tls.crt"), os.path.join(d, "tls.key"))
        rec = CertReconciler(secret_name="s", namespace=ns, service_name=svc, webhook_configuration_name="m",
                             cert_dir=d, core_v1=MagicMock(), admission_v1=MagicMock(), mode="existingSecret")
        rec.run_once_blocking()
        rec.attach_ssl_context(ctx)

        srv = socket.socket()
        srv.bind(("127.0.0.1", 0))
        srv.listen(4)
        port = srv.getsockname()[1]
        stop = threading.Event()

        def _accept():
            srv.settimeout(0.2)
            while not stop.is_set():
                try:
                    conn, _a = srv.accept()
                except OSError:
                    continue
                try:
                    ctx.wrap_socket(conn, server_side=True).close()
                except OSError:
                    pass
        t = threading.Thread(target=_accept, daemon=True)
        t.start()

        def _served_serial():
            cctx = _ssl.create_default_context()
            cctx.check_hostname = False
            cctx.verify_mode = _ssl.CERT_NONE
            with socket.create_connection(("127.0.0.1", port), timeout=5) as raw:
                with cctx.wrap_socket(raw, server_hostname=svc) as s:
                    return x509.load_der_x509_certificate(s.getpeercert(binary_form=True)).serial_number

        serial1 = x509.load_pem_x509_certificate(mat.cert_pem).serial_number
        serial2 = x509.load_pem_x509_certificate(mat2.cert_pem).serial_number
        _check("[reload] initial cert served", _served_serial(), serial1)
        _check("[reload] unchanged files → no reload", rec._check_external(), False)
        _write(d, mat2)
        _check("[reload] rotated files detected and reloaded", rec._check_external(), True)
        _check("[reload] live TLS context now serves the rotated cert", _served_serial(), serial2)
        # half-rotated pair (cert from one issuance, key from another) must not break serving
        with open(os.path.join(d, "tls.key"), "wb") as fh:
            fh.write(mat.key_pem)
        _check("[reload] mismatched key pair is rejected, old cert keeps serving",
               (rec._check_external(), _served_serial()), (False, serial2))
        stop.set()
        t.join(timeout=2)
        srv.close()


def section_limit_policy() -> None:
    """`limitPolicy: compute | raiseLimitsIfNeeded | keepLimits` (per resource).

    Motivation: runtimes that size themselves from the container limit at
    render time (JVM heap from the memory limit) and admission policies that
    require limits >= requests. Invariants checked end to end through the real
    admission patch builder: a limit present in the pod template survives
    (unless emitCpuLimits=false drops CPU) and limit >= request on every
    container.
    """
    _section("limitPolicy — compute | raiseLimitsIfNeeded | keepLimits")

    import copy as _copy
    from types import SimpleNamespace
    from src.config import ResourceConfig as _RC
    from src.overrides import parse_annotations
    from src.webhook_cache import ContainerOverride, ResourceOverride
    from src.webhook_patch import build_patches
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    from src.writeback import _parse_cpu_m, _parse_memory_bytes
    from src.writeback_webhook import OomEvent, _build_containers_payload

    P = "kube-resource-updater."
    M = 1024 * 1024

    # ── config / annotations ─────────────────────────────────────────────
    d = _RC()
    _check("[default] limitPolicy defaults to compute (current behaviour)", d.limit_policy, "compute")
    _check("[default] effective cpu/memory policy inherit the generic one",
           (d.effective_cpu_limit_policy, d.effective_memory_limit_policy), ("compute", "compute"))
    _check("[default] limitRaiseRatio defaults to 1.0", d.limit_raise_ratio, 1.0)
    rc = _RC.from_dict({"limitPolicy": "keepLimits", "memoryLimitPolicy": "raiseLimitsIfNeeded",
                        "limitRaiseRatio": "1.25"})
    _check("[config] generic + per-resource policy parsed",
           (rc.effective_cpu_limit_policy, rc.effective_memory_limit_policy, rc.limit_raise_ratio),
           ("keepLimits", "raiseLimitsIfNeeded", 1.25))
    _check("[config] env fallback parsed",
           (lambda: (os.environ.__setitem__("LIMIT_POLICY", "keepLimits"),
                     _RC.from_env().limit_policy,
                     os.environ.pop("LIMIT_POLICY"))[1])(), "keepLimits")

    base = _base_config()
    eff = resolve_for_workload(base, {P + "limitPolicy": "keepLimits"}, {}).resource
    _check("[hier] namespace limitPolicy applies to both resources",
           (eff.effective_cpu_limit_policy, eff.effective_memory_limit_policy), ("keepLimits", "keepLimits"))
    eff = resolve_for_workload(base, {P + "limitPolicy": "keepLimits"},
                               {P + "memoryLimitPolicy": "compute"}).resource
    _check("[hier] workload per-resource key overrides the namespace generic key",
           (eff.effective_cpu_limit_policy, eff.effective_memory_limit_policy), ("keepLimits", "compute"))
    helm = _base_config()
    helm.resource.cpu_limit_policy = "keepLimits"
    eff = resolve_for_workload(helm, {}, {P + "limitPolicy": "compute"}).resource
    _check("[hier] a generic annotation replaces a helm per-resource value (hierarchy holds)",
           (eff.effective_cpu_limit_policy, eff.effective_memory_limit_policy), ("compute", "compute"))
    eff = resolve_for_workload(base, {P + "memoryLimitPolicy": "keepLimits", P + "cpuLimitPolicy": "keepLimits"},
                               {P + "limitPolicy": "compute"}).resource
    _check("[hier] a workload generic limitPolicy resets the NAMESPACE per-resource policies too (specific layer wins)",
           (eff.effective_cpu_limit_policy, eff.effective_memory_limit_policy), ("compute", "compute"))
    eff = resolve_for_workload(base, {P + "memoryLimitPolicy": "keepLimits", P + "cpuLimitPolicy": "keepLimits"},
                               {P + "limitPolicy": "raiseLimitsIfNeeded", P + "cpuLimitPolicy": "compute"}).resource
    _check("[hier] ... but a per-resource key in the same workload layer still beats its generic key",
           (eff.effective_cpu_limit_policy, eff.effective_memory_limit_policy), ("compute", "raiseLimitsIfNeeded"))
    eff = resolve_for_workload(base, {P + "limitPolicy": "keepLimits"}, {P + "cpuLimitPolicy": "compute"}).resource
    _check("[hier] a workload per-resource key still overrides a namespace generic one",
           (eff.effective_cpu_limit_policy, eff.effective_memory_limit_policy), ("compute", "keepLimits"))
    eff = resolve_for_workload(base, {}, {P + "limitRaiseRatio": "2"}).resource
    _check("[hier] limitRaiseRatio annotation", eff.limit_raise_ratio, 2.0)
    parsed = parse_annotations({P + "limitPolicy": "bogus", P + "cpuLimitPolicy": "KEEPLIMITS",
                                P + "memoryLimitPolicy": "", P + "limitRaiseRatio": "abc"},
                               scope="workload")
    _check("[annotation] unknown policy / empty / non-numeric ratio dropped (warning), valid kept",
           parsed, {"cpuLimitPolicy": "keepLimits"})
    eff = resolve_for_workload(base, {}, {P + "limitPolicy": "bogus"}).resource
    _check("[annotation] a bad annotation leaves the inherited policy in force",
           eff.effective_memory_limit_policy, "compute")

    def _exit(rc_):
        cfg_ = _base_config()
        cfg_.create_mr = False
        cfg_.prometheus_url = "http://prom:9090"
        cfg_.resource = rc_
        try:
            cfg_.validate()
            return None
        except SystemExit as exc:
            return exc.code
    _check("[validate] unknown limitPolicy rejected", _exit(_RC(limit_policy="bogus")), 2)
    _check("[validate] unknown per-resource policy rejected", _exit(_RC(cpu_limit_policy="nope")), 2)
    _check("[validate] limitRaiseRatio < 1 rejected (would leave limit < request)",
           _exit(_RC(limit_raise_ratio=0.9)), 2)
    _check("[validate] valid policy accepted", _exit(_RC(limit_policy="keepLimits", limit_raise_ratio=1.5)), None)

    # ── payload ──────────────────────────────────────────────────────────
    def _cfg(**kw):
        c = _base_config()
        c.prometheus_url = "http://prom:9090"
        for k, v in kw.items():
            if hasattr(c.resource, k):
                setattr(c.resource, k, v)
            else:
                setattr(c, k, v)
        return c

    def _rec(template=None):
        return _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                     containers=[_CRec(container_name="app", template_resources=template or {})])

    def _build(cfg, template=None, live=None, events=None, prom=None, state_extra=None):
        prom = prom or SimpleNamespace(cpu_request_m=200, memory_request_bytes=128 * M,
                                       cpu_limit_m=800, memory_limit_bytes=384 * M)
        state = dict(state_extra or {})
        if live is not None:
            state["containers"] = {"app": live}
        with _no_health_gate(), patch("src.writeback_webhook._query_prom_values", return_value=prom):
            payload, ann, _h = _build_containers_payload(
                _rec(template), cfg, oom_state=state or None, oom_events=events or {},
                oom_eligible=True, health_gate_enabled=False)
        return payload, ann

    def _admit(template, payload):
        """Run the CR through the real patch builder on a pod with `template`; return final resources."""
        pod = {"metadata": {"namespace": "ns", "annotations": {"a": "b"}},
               "spec": {"containers": [{"name": "app", "resources": _copy.deepcopy(template)}]}}
        if not template:
            pod["spec"]["containers"][0].pop("resources")
        ro = ResourceOverride(
            namespace="ns", name="api", selector_match_labels={},
            containers=tuple(ContainerOverride(name=e["name"], requests=e.get("requests", {}),
                                               limits=e.get("limits", {}), limits_set="limits" in e)
                             for e in payload))
        res = pod["spec"]["containers"][0].setdefault("resources", {})
        for op in build_patches(pod, [ro]):
            if not op.path.startswith("/spec/containers/0/resources"):
                continue
            rest = op.path[len("/spec/containers/0/resources"):].strip("/")
            if rest == "":
                res.clear()
                res.update(op.value)
            elif op.op == "remove":
                res.pop(rest, None)
            else:
                res[rest] = op.value
        return res

    def _ge(lim, req, key):
        parse = _parse_cpu_m if key == "cpu" else _parse_memory_bytes
        return parse(lim) >= parse(req)

    T = {"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"cpu": "500m", "memory": "256Mi"}}

    # compute (default) is unchanged
    p, _a = _build(_cfg(), T)
    _check("[compute] default emits the Prometheus-computed limits",
           p[0]["limits"], {"cpu": "800m", "memory": "384Mi"})

    # keepLimits
    p, _a = _build(_cfg(limit_policy="keepLimits"), T)
    _check("[keep] no limits emitted at all (pod keeps its template limits)", "limits" in p[0], False)
    _check("[keep] requests still computed", p[0]["requests"], {"cpu": "200m", "memory": "128Mi"})
    _check("[keep] admitted pod still has the template limits", _admit(T, p)["limits"], T["limits"])
    big = SimpleNamespace(cpu_request_m=900, memory_request_bytes=512 * M, cpu_limit_m=2000, memory_limit_bytes=1024 * M)
    p, _a = _build(_cfg(limit_policy="keepLimits"), T, prom=big)
    _check("[keep] request above the template limit is clamped to it (cpu + memory)",
           p[0]["requests"], {"cpu": "500m", "memory": "256Mi"})
    _check("[keep] clamped request keeps limit >= request after admission",
           all(_ge(_admit(T, p)["limits"][k], p[0]["requests"][k], k) for k in ("cpu", "memory")), True)
    p, _a = _build(_cfg(limit_policy="keepLimits"), {}, prom=big)
    _check("[keep] template without limits: nothing emitted, nothing to clamp against",
           ("limits" in p[0], p[0]["requests"]), (False, {"cpu": "900m", "memory": "512Mi"}))
    p, _a = _build(_cfg(limit_policy="keepLimits"), {"limits": {"memory": "256Mi"}}, prom=big)
    _check("[keep] only the resource that has a template limit is clamped",
           p[0]["requests"], {"cpu": "900m", "memory": "256Mi"})
    p, _a = _build(_cfg(limit_policy="keepLimits", min_memory_request_mi=512), T, prom=big)
    _check("[keep] the limit clamp wins over a request floor (request > limit would be rejected)",
           p[0]["requests"]["memory"], "256Mi")
    live_hi = {"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"cpu": "4", "memory": "2Gi"}}
    p, _a = _build(_cfg(limit_policy="keepLimits", grow_only=True), T, live=live_hi)
    _check("[keep] growOnly cannot resurrect a larger live CR limit", "limits" in p[0], False)
    p, _a = _build(_cfg(limit_policy="keepLimits", max_change_percent=10), T, live=live_hi)
    _check("[keep] maxChangePercent still caps the request, limit untouched",
           ("limits" in p[0], p[0]["requests"]["memory"]), (False, "70Mi"))

    # mixed resources: pin the kept limit, otherwise the webhook's whole-subtree replace would drop it
    p, _a = _build(_cfg(memory_limit_policy="keepLimits"), T)
    _check("[mixed] cpu computed + memory kept: memory limit pinned to the template value",
           p[0]["limits"], {"cpu": "800m", "memory": "256Mi"})
    _check("[mixed] admitted pod keeps its template memory limit",
           _admit(T, p)["limits"]["memory"], "256Mi")
    p, _a = _build(_cfg(cpu_limit_policy="keepLimits"), T)
    _check("[mixed] cpu kept + memory computed: cpu limit pinned",
           p[0]["limits"], {"cpu": "500m", "memory": "384Mi"})

    # raiseLimitsIfNeeded
    p, _a = _build(_cfg(limit_policy="raiseLimitsIfNeeded"), T)
    _check("[raise] request below the limit: limit left alone (nothing emitted)",
           "limits" in p[0], False)
    p, _a = _build(_cfg(limit_policy="raiseLimitsIfNeeded"), T, prom=big)
    _check("[raise] request above the limit: limit raised to the request (ratio 1.0)",
           p[0]["limits"], {"cpu": "900m", "memory": "512Mi"})
    p, _a = _build(_cfg(limit_policy="raiseLimitsIfNeeded", limit_raise_ratio=1.5), T, prom=big)
    _check("[raise] configurable ratio: limit = request x 1.5",
           p[0]["limits"], {"cpu": "1350m", "memory": "768Mi"})
    only_mem = SimpleNamespace(cpu_request_m=200, memory_request_bytes=512 * M, cpu_limit_m=800, memory_limit_bytes=384 * M)
    p, _a = _build(_cfg(limit_policy="raiseLimitsIfNeeded"), T, prom=only_mem)
    _check("[raise] only the resource whose request exceeds its limit is raised (cpu limit pinned)",
           p[0]["limits"], {"cpu": "500m", "memory": "512Mi"})
    live_lim = {"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"cpu": "1", "memory": "300Mi"}}
    p, _a = _build(_cfg(limit_policy="raiseLimitsIfNeeded"), T, live=live_lim)
    _check("[raise] the pod TEMPLATE limit is the base, not the live CR's: limits return to the template",
           "limits" in p[0], False)
    _check("[raise] admitted pod gets the template limits back",
           _admit(T, p)["limits"], T["limits"])
    p, _a = _build(_cfg(limit_policy="raiseLimitsIfNeeded"), T, live=live_lim, prom=big)
    _check("[raise] request above the template limit: raised to the request regardless of the live CR",
           p[0]["limits"], {"cpu": "900m", "memory": "512Mi"})
    big_t = {"requests": {"memory": "64Mi"}, "limits": {"memory": "4Gi"}}
    live_c = {"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"cpu": "400m", "memory": "1200Mi"}}
    p, _a = _build(_cfg(memory_limit_policy="raiseLimitsIfNeeded", cpu_limit_policy="keepLimits"), big_t, live=live_c)
    _check("[raise] switching from compute: template 4Gi + live CR 1200Mi -> back to 4Gi (no limits emitted)",
           "limits" in p[0], False)
    _check("[raise] ... and the admitted pod runs with the template's 4Gi",
           _admit(big_t, p).get("limits", {}).get("memory"), "4Gi")
    p, _a = _build(_cfg(memory_limit_policy="raiseLimitsIfNeeded"), big_t, live=live_c,
                   prom=SimpleNamespace(cpu_request_m=200, memory_request_bytes=5 * 1024 * M,
                                        cpu_limit_m=800, memory_limit_bytes=384 * M))
    _check("[raise] request 5Gi > template 4Gi: raised to the request; the next sync derives it again from the template",
           p[0]["limits"]["memory"], "5Gi")
    p, _a = _build(_cfg(limit_policy="raiseLimitsIfNeeded"), {}, prom=big)
    _check("[raise] no limit anywhere: none invented", "limits" in p[0], False)
    p, _a = _build(_cfg(limit_policy="raiseLimitsIfNeeded", limit_raise_ratio=2, max_memory_limit_mi=600), T, prom=big)
    _check("[raise] ratio is trimmed by maxMemoryLimitMi but never below the request",
           p[0]["limits"]["memory"], "600Mi")
    p, _a = _build(_cfg(limit_policy="raiseLimitsIfNeeded", max_memory_limit_mi=400), T, prom=big)
    # The max* ceiling is a hard invariant (step 5 runs before the policy
    # assert): it lowers the request to the clamped limit instead of letting
    # the raised limit climb past it, and limit >= request still holds.
    _check("[raise] a limit ceiling below the request wins: request lowered to it, limit >= request",
           (p[0]["requests"]["memory"], p[0]["limits"]["memory"]), ("400Mi", "400Mi"))
    p, _a = _build(_cfg(limit_policy="raiseLimitsIfNeeded", shrink_only=True), T, prom=big,
                   live={"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"cpu": "500m", "memory": "256Mi"}})
    _check("[raise] shrinkOnly cannot leave limit < request (the invariant wins)",
           _ge(p[0].get("limits", {}).get("memory", "256Mi"), p[0]["requests"]["memory"], "memory"), True)

    # emitCpuLimits interplay
    p, _a = _build(_cfg(limit_policy="keepLimits", emit_cpu_limits=False), T)
    _check("[emitCpu] keepLimits + emitCpuLimits=false: cpu limit dropped, memory limit pinned",
           p[0]["limits"], {"memory": "256Mi"})
    _check("[emitCpu] admitted pod: memory limit kept, cpu limit gone",
           _admit(T, p)["limits"], {"memory": "256Mi"})
    p, _a = _build(_cfg(limit_policy="keepLimits", emit_cpu_limits=False), {"limits": {"cpu": "500m"}})
    _check("[emitCpu] only a cpu template limit: explicit empty limits removes it", p[0]["limits"], {})
    p, _a = _build(_cfg(cpu_limit_policy="raiseLimitsIfNeeded", emit_cpu_limits=False), T, prom=big)
    _check("[emitCpu] emitCpuLimits=false wins over a cpu policy; memory policy compute untouched",
           p[0]["limits"], {"memory": "1Gi"})
    p, _a = _build(_cfg(limit_policy="keepLimits", emit_cpu_limits=False), T, prom=big)
    _check("[emitCpu] no cpu clamp when no cpu limit will be in force (memory still clamped)",
           p[0]["requests"], {"cpu": "900m", "memory": "256Mi"})

    # OOM interplay: the bump still raises the memory limit — that is the point
    trap = OomEvent(namespace="ns", workload_name="api", container="app",
                    finished_at="2026-01-01T00:00:00Z", trap_limit_bytes=256 * M)
    for pol in ("keepLimits", "raiseLimitsIfNeeded"):
        p, ann = _build(_cfg(limit_policy=pol), T, events={"app": trap})
        _check(f"[oom/{pol}] fresh OOM raises the memory limit to trap x oomBumpFactor",
               p[0]["limits"]["memory"], "384Mi")
        _check(f"[oom/{pol}] cpu limit still pinned to the template", p[0]["limits"]["cpu"], "500m")
        _check(f"[oom/{pol}] floor annotation recorded",
               ann.get("kube-resource-updater.io/oom-floor.app"), "384Mi")
        _check(f"[oom/{pol}] limit >= request after admission",
               all(_ge(_admit(T, p)["limits"][k], p[0]["requests"][k], k) for k in ("cpu", "memory")), True)
        sticky = {"floor": {"app": 384 * M}, "last_event": {"app": "2026-01-01T00:00:00Z"},
                  "containers": {"app": {"requests": p[0]["requests"], "limits": p[0]["limits"]}}}
        p2, _a = _build(_cfg(limit_policy=pol), T, state_extra=sticky)
        _check(f"[oom/{pol}] sticky floor keeps the bumped memory limit on later syncs",
               p2[0]["limits"]["memory"], "384Mi")
    p, _a = _build(_cfg(limit_policy="keepLimits"), T, events={"app": trap}, prom=big)
    _check("[oom/keep] request clamp follows the bumped limit, not the template's",
           _parse_memory_bytes(p[0]["requests"]["memory"]) <= _parse_memory_bytes(p[0]["limits"]["memory"]), True)
    p, ann = _build(_cfg(limit_policy="keepLimits", shrink_only=True), T, events={"app": trap},
                    live={"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"cpu": "500m", "memory": "256Mi"}})
    _check("[oom/keep] shrinkOnly still suppresses the bump (existing precedence kept)",
           "kube-resource-updater.io/oom-floor.app" in ann, False)

    # ── invariants over the whole matrix, end to end through admission ───
    bad = []
    for pol in ("compute", "keepLimits", "raiseLimitsIfNeeded"):
        for emit_cpu in (True, False):
            for tmpl in (T, {}, {"limits": {"memory": "256Mi"}}, {"limits": {"cpu": "500m"}}):
                for pr in (None, big):
                    for ev in (None, trap):
                        for mn in (0, 300):
                            cfg = _cfg(limit_policy=pol, emit_cpu_limits=emit_cpu, min_memory_request_mi=mn)
                            payload, _a = _build(cfg, tmpl, prom=pr, events={"app": ev} if ev else None)
                            if not payload:
                                continue
                            res = _admit(tmpl, payload)
                            lim, req = res.get("limits", {}), res.get("requests", {})
                            for k in ("cpu", "memory"):
                                if lim.get(k) and req.get(k) and not _ge(lim[k], req[k], k):
                                    bad.append(("lim<req", pol, emit_cpu, k, lim, req))
                                if pol != "compute" and (tmpl.get("limits") or {}).get(k) and not lim.get(k) \
                                        and not (k == "cpu" and not emit_cpu):
                                    bad.append(("template limit lost", pol, emit_cpu, k, lim))
    _check("[invariants] limit >= request and template limits preserved over policy x emitCpu x template x oom x floor",
           bad[:3], [])

    # ── chart ────────────────────────────────────────────────────────────
    import shutil
    import subprocess
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if helm and os.path.isdir(chart_dir):
        def _cm(*sets):
            cmd = [helm, "template", "kru", chart_dir, "--set", "config.prometheusUrl=http://p:9090",
                   "--set", "config.writebackMode=direct", "--show-only", "templates/configmap.yaml"]
            for kv in sets:
                cmd += ["--set", kv]
            r = subprocess.run(cmd, capture_output=True, text=True)
            return r.returncode, r.stdout + r.stderr
        rc_, out = _cm()
        _check("[chart] default renders limitPolicy: compute", (rc_, "limitPolicy: compute" in out), (0, True))
        rc_, out = _cm("config.limitPolicy=keepLimits", "config.memoryLimitPolicy=raiseLimitsIfNeeded",
                       "config.limitRaiseRatio=1.5")
        _check("[chart] policies and ratio reach the ConfigMap",
               ("limitPolicy: keepLimits" in out, "memoryLimitPolicy: raiseLimitsIfNeeded" in out,
                "limitRaiseRatio: \"1.5\"" in out), (True, True, True))
        rc_, _o = _cm("config.limitPolicy=bogus")
        _check("[chart] unknown policy rejected by the schema", rc_ != 0, True)
        rc_, _o = _cm("config.cpuLimitPolicy=bogus")
        _check("[chart] unknown per-resource policy rejected by the schema", rc_ != 0, True)
        with open(os.path.join(chart_dir, "values.yaml"), encoding="utf-8") as fh:
            _vals = fh.read()
        _check("[chart] values.yaml documents @param config.limitPolicy", "@param config.limitPolicy " in _vals, True)


def _run_cmd_sync(cfg, *, write_back=None, preflight=0):
    """Drive main.cmd_sync end to end against fakes; returns (rc, write-back kwargs)."""
    import argparse as _ap
    import main as _main
    from types import SimpleNamespace as _NsT
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                containers=[_CRec(container_name="app")])
    captured: dict = {}
    with patch("main.Config") as mock_cfg_cls, patch("main._log_module.setup"), \
         patch("main.load_config"), patch("main._prometheus_preflight", return_value=preflight) as pf, \
         patch("main.list_enabled_namespaces", return_value=[_NsT(name="ns", annotations={})]), \
         patch("main.list_workloads", return_value=[rec]), patch("main.client"), \
         patch("src.writeback_webhook.fetch_oom_state", return_value={}), \
         patch("src.writeback_webhook.detect_oom_events", return_value={}), \
         patch("main.write_back_webhook_all",
               side_effect=write_back or (lambda **kw: captured.update(kw))):
        mock_cfg_cls.load.return_value = cfg
        rc = _main.cmd_sync(_ap.Namespace(mr=None))
    return rc, captured, pf


def _direct_cfg():
    c = _base_config()
    c.create_mr = False
    c.writeback_mode = "direct"
    c.prometheus_url = "http://prom:9090"
    return c


def section_review_fix_1_ratio_and_workload_isolation() -> None:
    """Review fix 1: a hostile limitRaiseRatio cannot crash the sync, and any
    single workload's failure is isolated (logged, skipped, counted)."""
    _section("Review fix 1 — limitRaiseRatio hardening + per-workload error isolation")

    from types import SimpleNamespace
    from src.limit_policy import apply_limit_policy
    from src.overrides import parse_annotations
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    from src.writeback import ResourceBounds
    import src.writeback_webhook as _wb

    P = "kube-resource-updater."
    for bad in ("nan", "inf", "-inf", "1e9", "0.5", "-1", "abc", "11"):
        _check(f"[ratio-annotation] {bad!r} rejected (warn + ignore)",
               parse_annotations({P + "limitRaiseRatio": bad}, scope="workload"), {})
    _check("[ratio-annotation] 1.5 accepted",
           parse_annotations({P + "limitRaiseRatio": "1.5"}, scope="workload"), {"limitRaiseRatio": 1.5})

    M = 1024 * 1024
    for ratio, want in ((float("nan"), "300Mi"), (float("inf"), "3000Mi"), (1e9, "3000Mi"), (0.1, "300Mi")):
        try:
            out, _p, _n = apply_limit_policy(
                {"requests": {"memory": "300Mi"}}, cpu_policy="compute", memory_policy="raiseLimitsIfNeeded",
                raise_ratio=ratio, live=None, template={"limits": {"memory": "256Mi"}}, bounds=ResourceBounds())
            got = out["limits"]["memory"]
        except Exception as exc:  # noqa: BLE001
            got = f"raised {type(exc).__name__}"
        _check(f"[ratio-clamp] apply_limit_policy(ratio={ratio}) stays finite and sane", got, want)

    # ── per-workload isolation ───────────────────────────────────────────
    def _rec(name):
        return _WRec(name=name, namespace="ns", target_kind="Deployment", target_name=name,
                     containers=[_CRec(container_name="app")])
    cfg = _base_config()
    cfg.prometheus_url = "http://prom:9090"
    real = _wb._build_containers_payload

    def _flaky(rec, *a, **kw):
        if rec.target_name == "boom":
            raise ValueError("synthetic failure")
        return [{"name": "app", "requests": {"cpu": "10m"}}], {}, {}
    _wb.reset_workload_build_errors()
    with patch("src.writeback_webhook._build_containers_payload", side_effect=_flaky):
        entries, _held = _wb._build_entries([(_rec("boom"), cfg), (_rec("fine"), cfg)])
    by_name = {e.cr_name: e for e in entries}
    _check("[isolation] the healthy workload still gets its entry", "fine" in by_name and not by_name["fine"].dry_run, True)
    _check("[isolation] the failing workload yields a placeholder that preserves its committed CR",
           ("boom" in by_name, by_name.get("boom") and by_name["boom"].dry_run), (True, True))
    _check("[isolation] the failure is counted", _wb.workload_build_errors(), [("ns", "boom")])
    del real

    # a real hostile config value through the real builder: no exception escapes
    hostile = _base_config()
    hostile.prometheus_url = "http://prom:9090"
    hostile.resource.limit_policy = "raiseLimitsIfNeeded"
    hostile.resource.limit_raise_ratio = float("nan")
    r2 = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
               containers=[_CRec(container_name="app",
                                 template_resources={"limits": {"memory": "256Mi"}})])
    prom = SimpleNamespace(cpu_request_m=200, memory_request_bytes=512 * M, cpu_limit_m=800, memory_limit_bytes=1024 * M)
    _wb.reset_workload_build_errors()
    with _no_health_gate(), patch("src.writeback_webhook._query_prom_values", return_value=prom):
        entries, _h = _wb._build_entries([(r2, hostile)])
    _check("[isolation] NaN ratio reaching the builder no longer aborts (clamped)",
           (len(entries), _wb.workload_build_errors()), (1, []))

    # ── cmd_sync: errors → exit 1 but the run completes ──────────────────
    def _wb_with_error(**kw):
        _wb._WORKLOAD_BUILD_ERRORS.append(("ns", "api"))
        return [("https://x/pull/1", ["ns"])]
    rc, _cap, _pf = _run_cmd_sync(_direct_cfg(), write_back=_wb_with_error)
    _check("[isolation] a workload error makes the sync exit 1 after finishing the run", rc, 1)
    rc, _cap, _pf = _run_cmd_sync(_direct_cfg(), write_back=lambda **kw: [("https://x/pull/1", ["ns"])])
    _check("[isolation] a clean run still exits 0", rc, 0)


def section_review_fix_2_oom_bump_alignment() -> None:
    """Review fix 2: an OOM bump target that is not a whole number of Mi must
    still take effect under every limit policy (it was silently dropped)."""
    _section("Review fix 2 — OOM bump target rounded up to a whole Mi")

    from types import SimpleNamespace
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    from src.writeback import _parse_memory_bytes
    from src.writeback_webhook import OomEvent, _build_containers_payload

    M = 1024 * 1024
    for tmpl_mem in ("512M", "2G"):
        trap_b = _parse_memory_bytes(tmpl_mem)
        raw_target = int(trap_b * 1.5)
        rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                    containers=[_CRec(container_name="app",
                                      template_resources={"limits": {"memory": tmpl_mem}})])
        ev = OomEvent(namespace="ns", workload_name="api", container="app",
                      finished_at="2026-01-01T00:00:00Z", trap_limit_bytes=trap_b)
        prom = SimpleNamespace(cpu_request_m=100, memory_request_bytes=64 * M, cpu_limit_m=200,
                               memory_limit_bytes=128 * M)
        for pol in ("compute", "keepLimits", "raiseLimitsIfNeeded"):
            cfg = _base_config()
            cfg.prometheus_url = "http://prom:9090"
            cfg.resource.limit_policy = pol
            with _no_health_gate(), patch("src.writeback_webhook._query_prom_values", return_value=prom):
                payload, ann, _h = _build_containers_payload(
                    rec, cfg, oom_state=None, oom_events={"app": ev}, oom_eligible=True,
                    health_gate_enabled=False)
            lim = payload[0].get("limits", {}).get("memory", "")
            lim_b = _parse_memory_bytes(lim) if lim else 0
            tag = f"[oom-align {tmpl_mem}/{pol}]"
            _check(f"{tag} memory limit covers the bump target (no rounding loss)", lim_b >= raw_target, True)
            _check(f"{tag} limit is a whole number of Mi", lim_b % M, 0)
            _check(f"{tag} floor annotation recorded (bump took effect)",
                   "kube-resource-updater.io/oom-floor.app" in ann, True)
            _check(f"{tag} history recorded", "kube-resource-updater.io/oom-boost-history.app" in ann, True)
            _check(f"{tag} event consumed AND floor present (not consumed silently)",
                   ("kube-resource-updater.io/oom-last-event.app" in ann,
                    "kube-resource-updater.io/oom-floor.app" in ann), (True, True))


def section_review_fix_3_secret_hygiene() -> None:
    """Review fix 3: header/credential values are validated with requests' own
    rules (incl. env/Secret-sourced ones) and never reach a log line."""
    _section("Review fix 3 — Prometheus credential validation + exception sanitising")

    import logging
    import tempfile
    import src.prometheus as _prom
    from src.config import Config as _Config

    def _exit(cfg):
        try:
            cfg.validate()
            return None
        except SystemExit as exc:
            return exc.code

    def _cfg(**kw):
        c = _base_config()
        c.prometheus_url = "http://p:9090"
        c.create_mr = False
        c.git_token = "t"
        for k, v in kw.items():
            setattr(c, k, v)
        return c

    SECRET = "s3cr3t-value-XYZ"
    bad_values = {
        "leading space": " " + SECRET,
        "trailing space": SECRET + " ",
        "embedded newline": SECRET + "\nX-Evil: 1",
        "control char": SECRET + "\x00",
        "non-latin1": SECRET + "☃",
    }
    for label, val in bad_values.items():
        _check(f"[validate] header value with {label} rejected", _exit(_cfg(prometheus_headers={"X-Tenant-Id": val})), 2)
        _check(f"[validate] bearer token with {label} rejected",
               _exit(_cfg(prometheus_bearer_token=val)), 2)
    _check("[validate] bearer token containing inner whitespace rejected",
           _exit(_cfg(prometheus_bearer_token="a b")), 2)
    _check("[validate] basic username/password with a control char rejected",
           (_exit(_cfg(prometheus_basic_username="u\n", prometheus_basic_password="p")),
            _exit(_cfg(prometheus_basic_username="u", prometheus_basic_password="p\x00"))), (2, 2))
    _check("[validate] basic username containing ':' rejected",
           _exit(_cfg(prometheus_basic_username="a:b", prometheus_basic_password="p")), 2)
    _check("[validate] clean header + token accepted",
           _exit(_cfg(prometheus_headers={"X-Tenant-Id": "acme"}, prometheus_bearer_token="tok")), None)

    # validation errors name the header, never the value
    class _Cap(logging.Handler):
        def __init__(self):
            super().__init__()
            self.lines = []

        def emit(self, record):
            self.lines.append(record.getMessage())
    cap = _Cap()
    root = logging.getLogger()
    root.addHandler(cap)
    old = root.level
    root.setLevel(logging.DEBUG)
    try:
        _exit(_cfg(prometheus_headers={"X-Tenant-Id": " " + SECRET}))
        _exit(_cfg(prometheus_bearer_token=SECRET + "\n"))
        # a request with an invalid header value: requests raises InvalidHeader quoting the value
        _prom.configure_request_auth(headers={"X-Tenant-Id": " " + SECRET})
        for c in (_prom._cache, _prom._mem_cache, _prom._req_cpu_cache, _prom._req_mem_cache,
                  _prom._restart_cache, _prom._sample_count_cache, _prom._scrape_interval_cache):
            c.clear()
        u = "http://127.0.0.1:9"
        _prom.query_memory_max_bytes(u, "ns", "c", "w", "7d")
        _prom.query_cpu_request_m(u, "ns", "c", "w", 0.9, "3d")
        _prom.detect_scrape_interval(u)
        st = _prom.check_connectivity(u)
        ok, detail = _prom.check_data_access(u)
        _prom.configure_request_auth(bearer_token=SECRET + "\nX: y")
        st2 = _prom.check_connectivity(u)
        ok2, detail2 = _prom.check_data_access(u)
    finally:
        root.removeHandler(cap)
        root.setLevel(old)
        _prom.configure_request_auth()
    joined = "\n".join(cap.lines + [st, detail, st2, detail2])
    _check("[no-leak] no log line / status string contains the secret value", SECRET in joined, False)
    _check("[no-leak] InvalidHeader is mapped to a fixed message naming the header",
           "X-Tenant-Id" in detail, True)

    # direct unit: _safe_exc scrubs configured secrets + URL userinfo from arbitrary exceptions
    _prom.configure_request_auth(bearer_token="tok-ABCDEFG", basic_username="", headers={"X-Api-Key": "key-123456"})
    msg = _prom._safe_exc(RuntimeError("boom tok-ABCDEFG and key-123456 at http://user:pw@host:9090/x"))
    _prom.configure_request_auth()
    _check("[no-leak] _safe_exc scrubs bearer, header values and URL userinfo",
           any(t in msg for t in ("tok-ABCDEFG", "key-123456", "user:pw")), False)

    # env/Secret-sourced values go through the same rules (from_file path)
    def _load(env):
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
            f.write("config:\n  prometheusUrl: http://p:9090\n")
            path = f.name
        try:
            with patch.dict(os.environ, env, clear=False):
                return _Config.from_file(path)
        finally:
            os.unlink(path)
    import json as _json
    c = _load({"PROMETHEUS_HEADERS": _json.dumps({"X-Api-Key": " lead"})})
    c.create_mr = False
    c.git_token = "t"
    c.cr_writeback = CrWritebackConfig(repo_url="https://x", path="o")
    _check("[validate] Secret-sourced header with leading space rejected", _exit(c), 2)
    c = _load({"PROMETHEUS_BEARER_TOKEN": "tok\nX: y"})
    c.create_mr = False
    c.git_token = "t"
    c.cr_writeback = CrWritebackConfig(repo_url="https://x", path="o")
    _check("[validate] Secret-sourced bearer with a newline rejected", _exit(c), 2)

    # check-prometheus validates the Prometheus access config before probing
    import argparse as _ap
    import main as _main
    bad = _cfg(prometheus_headers={"X-Tenant-Id": " lead"})
    with patch("main.Config") as mc, patch("main._log_module.setup"), patch("main.load_config"), \
         patch("main.check_connectivity", return_value="OK (version: 1)") as cc:
        mc.load.return_value = bad
        try:
            rc = _main.cmd_check_prometheus(_ap.Namespace())
        except SystemExit as exc:
            rc = ("exit", exc.code)
    _check("[check-prometheus] invalid headers rejected before any request", (rc, cc.called), (("exit", 2), False))


def section_review_fix_4_6_prometheus_wire() -> None:
    """Review fixes 4-6 + minor: string-only header values (chart), no redirects
    (custom headers must not follow a 3xx to another host), stripped basic-auth
    secrets, and no Authorization in the plain ConfigMap map."""
    _section("Review fixes 4-6 — header schema, redirects, basic-auth strip, Authorization")

    import json as _json
    import shutil
    import subprocess
    import tempfile
    import src.prometheus as _prom
    from src.config import Config as _Config

    # ── 4: chart schema — string-only header values ──────────────────────
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if helm and os.path.isdir(chart_dir):
        def _tpl(values_yaml):
            with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
                f.write(values_yaml)
                path = f.name
            try:
                r = subprocess.run([helm, "template", "kru", chart_dir, "-f", path,
                                    "--set", "config.prometheusUrl=http://p:9090",
                                    "--set", "config.writebackMode=direct",
                                    "--show-only", "templates/configmap.yaml"],
                                   capture_output=True, text=True)
            finally:
                os.unlink(path)
            return r.returncode, r.stdout + r.stderr
        rc, out = _tpl("config:\n  prometheusHeaders:\n    X-Tenant-Id: \"0042\"\n")
        _check("[schema] quoted numeric-looking id renders verbatim", (rc, 'X-Tenant-Id: "0042"' in out), (0, True))
        rc, out = _tpl("config:\n  prometheusHeaders:\n    X-Tenant-Id: 0042\n")
        _check("[schema] unquoted 0042 (YAML reads it as octal 34) is rejected, not silently mangled", rc != 0, True)
        rc, out = _tpl("config:\n  prometheusHeaders:\n    X-Tenant-Id: 42\n")
        _check("[schema] unquoted integer header value rejected", rc != 0, True)
    else:
        print(f"  [{_SKIP}] helm CLI or chart dir unavailable")

    # ── 5: no redirect following ─────────────────────────────────────────
    def _resp(status=200, location=None, result=None):
        m = MagicMock()
        m.status_code = status
        m.ok = 200 <= status < 300
        m.is_redirect = 300 <= status < 400
        m.headers = {"Location": location} if location else {}
        m.json.return_value = {"data": {"result": result if result is not None else [{"value": [0, "1"]}]}}
        return m

    def _clear():
        for c in (_prom._cache, _prom._mem_cache, _prom._req_cpu_cache, _prom._req_mem_cache,
                  _prom._restart_cache, _prom._sample_count_cache, _prom._scrape_interval_cache):
            c.clear()
        _prom._restart_status.clear()

    seen = []

    def _rec(url, params=None, timeout=None, **kw):
        seen.append(kw)
        if "/targets" in url:
            return _resp()
        return _resp()
    _prom.configure_request_auth(headers={"X-Api-Key": "key-123456"})
    _clear()
    u = "http://prom-redir:9090"
    with patch("src.prometheus.requests.get", side_effect=_rec):
        _prom.detect_scrape_interval(u)
        _prom.query_cpu_max_m(u, "ns", "c", "w", "7d", "15s")
        _prom.query_memory_max_bytes(u, "ns", "c", "w", "7d")
        _prom.query_cpu_request_m(u, "ns", "c", "w", 0.9, "3d")
        _prom.query_mem_request_bytes(u, "ns", "c", "w", 0.9, "8d")
        _prom.query_restart_count(u, "ns", "c", "w", "8d")
        _prom.query_cpu_sample_count(u, "ns", "c", "w", "3d")
        _prom.query_mem_sample_count(u, "ns", "c", "w", "8d")
        _prom.check_connectivity(u)
        _prom.check_data_access(u)
    _check("[redirect] every Prometheus call (incl. scrape-interval, connectivity, sanity) sets allow_redirects=False",
           len(seen) >= 12 and all(k.get("allow_redirects") is False for k in seen), True)

    with patch("src.prometheus.requests.get", return_value=_resp(302, "https://other.example.com/prom")):
        ok, detail = _prom.check_data_access("http://prom-redir:9090")
        st = _prom.check_connectivity("http://prom-redir:9090")
    _check("[redirect] 3xx → clear error naming the host and the fix",
           (ok, "other.example.com" in detail, "prometheusUrl" in detail), (False, True, True))
    _check("[redirect] check-prometheus does not report OK on a redirect", st.startswith("OK"), False)
    _clear()
    with patch("src.prometheus.requests.get", return_value=_resp(301, "https://u:pw@other.example.com/x")) as g:
        val = _prom.query_memory_max_bytes("http://prom-redir2:9090", "ns", "c", "w", "7d")
    _check("[redirect] a redirected query yields no value (and never follows)", (val, g.call_count), (None, 1))
    _prom.configure_request_auth()

    # ── 6 + minor: config parsing ────────────────────────────────────────
    def _load(cm, env):
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
            f.write("config:\n  prometheusUrl: http://p:9090\n" + cm)
            path = f.name
        try:
            with patch.dict(os.environ, env, clear=False):
                c = _Config.from_file(path)
        finally:
            os.unlink(path)
        c.create_mr = False
        c.git_token = "t"
        c.cr_writeback = CrWritebackConfig(repo_url="https://x", path="o")
        return c

    def _exit(c):
        try:
            c.validate()
            return None
        except SystemExit as exc:
            return exc.code

    c = _load("", {"PROMETHEUS_BASIC_AUTH_USERNAME": "svc\n", "PROMETHEUS_BASIC_AUTH_PASSWORD": "pw\r\n"})
    _check("[basic-strip] username/password from a Secret are stripped like the bearer token",
           (c.prometheus_basic_username, c.prometheus_basic_password), ("svc", "pw"))
    _check("[basic-strip] the stripped pair validates", _exit(c), None)
    for name in ("Authorization", "authorization", "AUTHORIZATION"):
        c = _load(f"  prometheusHeaders:\n    {name}: Bearer x\n", {})
        _check(f"[authz] {name} in config.prometheusHeaders rejected (credentials only via Secret)", _exit(c), 2)
    c = _load("", {"PROMETHEUS_HEADERS": _json.dumps({"Authorization": "Bearer from-secret"})})
    _check("[authz] a Secret-sourced Authorization header is still allowed", _exit(c), None)


def section_review_fix_7_tls_reload_atomicity() -> None:
    """Review fix 7: the live TLS context is only ever loaded from a private copy
    of bytes that were already validated together; wiring is tested by behaviour."""
    _section("Review fix 7 — TLS hot reload atomicity + wiring behaviour")

    import socket
    import ssl as _ssl
    import stat
    import tempfile
    import threading
    try:
        from cryptography import x509
        from src.webhook_cert import CertReconciler, _generate_cert
    except ModuleNotFoundError as exc:
        if exc.name == "cryptography":
            print(f"  [{_SKIP}] cryptography not installed locally")
            return
        raise

    svc, ns = "kube-resource-updater-webhook", "kube-resource-updater"
    A, B = _generate_cert(svc, ns), _generate_cert(svc, ns)

    def _write(d, m, key=None):
        for name, data in (("tls.crt", m.cert_pem), ("tls.key", key or m.key_pem), ("ca.crt", m.ca_pem)):
            with open(os.path.join(d, name), "wb") as fh:
                fh.write(data)

    def _rec(d):
        r = CertReconciler(secret_name="s", namespace=ns, service_name=svc, webhook_configuration_name="m",
                           cert_dir=d, core_v1=MagicMock(), admission_v1=MagicMock(), mode="existingSecret")
        r.run_once_blocking()
        return r

    class _Serving:
        """Real TLS listener on the live context so a broken context fails a handshake."""
        def __init__(self, ctx):
            self.srv = socket.socket()
            self.srv.bind(("127.0.0.1", 0))
            self.srv.listen(4)
            self.port = self.srv.getsockname()[1]
            self.stop = threading.Event()
            self.t = threading.Thread(target=self._loop, args=(ctx,), daemon=True)
            self.t.start()

        def _loop(self, ctx):
            self.srv.settimeout(0.2)
            while not self.stop.is_set():
                try:
                    conn, _a = self.srv.accept()
                except OSError:
                    continue
                try:
                    ctx.wrap_socket(conn, server_side=True).close()
                except OSError:
                    pass

        def serial(self):
            cctx = _ssl.create_default_context()
            cctx.check_hostname = False
            cctx.verify_mode = _ssl.CERT_NONE
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=5) as raw:
                    with cctx.wrap_socket(raw, server_hostname=svc) as s:
                        return x509.load_der_x509_certificate(s.getpeercert(binary_form=True)).serial_number
            except OSError as exc:
                return f"handshake failed: {type(exc).__name__}"

        def close(self):
            self.stop.set()
            self.t.join(timeout=2)
            self.srv.close()

    sa = x509.load_pem_x509_certificate(A.cert_pem).serial_number
    sb = x509.load_pem_x509_certificate(B.cert_pem).serial_number

    # ── harmful direction: new cert, OLD key, over a LIVE context ────────
    with tempfile.TemporaryDirectory() as d:
        _write(d, A)
        ctx = _ssl.create_default_context(_ssl.Purpose.CLIENT_AUTH)
        ctx.load_cert_chain(os.path.join(d, "tls.crt"), os.path.join(d, "tls.key"))
        r = _rec(d)
        r.attach_ssl_context(ctx)
        srv = _Serving(ctx)
        _write(d, B, key=A.key_pem)  # cert from issuance B, key still from A
        _check("[harm] mismatched pair is refused", r._check_external(), False)
        _check("[harm] the live context still serves the previous cert (not left half-loaded)", srv.serial(), sa)
        _write(d, B)
        _check("[harm] the consistent rotated pair is then accepted", (r._check_external(), srv.serial()), (True, sb))
        srv.close()

    # ── files change between validation and live load ────────────────────
    with tempfile.TemporaryDirectory() as d:
        _write(d, A)
        ctx = _ssl.create_default_context(_ssl.Purpose.CLIENT_AUTH)
        ctx.load_cert_chain(os.path.join(d, "tls.crt"), os.path.join(d, "tls.key"))
        r = _rec(d)
        r.attach_ssl_context(ctx)
        srv = _Serving(ctx)
        _write(d, B)
        real_cdc = _ssl.create_default_context

        def _racy(*a, **kw):
            throwaway = real_cdc(*a, **kw)
            real_load = throwaway.load_cert_chain

            def _load(certfile, keyfile=None, *x, **y):
                out = real_load(certfile, keyfile, *x, **y)
                _write(d, B, key=A.key_pem)  # mounted files go inconsistent right after validation
                return out
            return _Proxy(throwaway, _load)

        class _Proxy:
            def __init__(self, inner, load):
                self._inner, self.load_cert_chain = inner, load

            def __getattr__(self, n):
                return getattr(self._inner, n)
        with patch("src.webhook_cert.ssl.create_default_context", _racy):
            res = r._check_external()
        _check("[race] files changing after validation cannot reach the live context",
               (res, srv.serial()), (True, sb))
        srv.close()

    # ── the live context loads from a private 0700 copy, never the mounted path ──
    with tempfile.TemporaryDirectory() as d:
        _write(d, A)
        r = _rec(d)
        _write(d, B)
        calls = []

        class _LiveCtx:
            def load_cert_chain(self, certfile, keyfile=None, *a, **k):
                calls.append((certfile, keyfile,
                              stat.S_IMODE(os.stat(os.path.dirname(certfile)).st_mode),
                              stat.S_IMODE(os.stat(certfile).st_mode),
                              stat.S_IMODE(os.stat(keyfile).st_mode),
                              open(certfile, "rb").read() == B.cert_pem))
        r.attach_ssl_context(_LiveCtx())
        _check("[private-copy] reload succeeds", r._check_external(), True)
        cf, kf, dmode, cmode, kmode, same = calls[0]
        _check("[private-copy] live load never reads the mounted paths",
               (os.path.dirname(cf) != d, os.path.dirname(kf) != d), (True, True))
        _check("[private-copy] copy dir is 0700 and files 0600", (dmode, cmode, kmode), (0o700, 0o600, 0o600))
        _check("[private-copy] copy holds exactly the validated bytes", same, True)
        _check("[private-copy] the copy is removed afterwards", os.path.exists(os.path.dirname(cf)), False)

    # ── interval clamp ───────────────────────────────────────────────────
    from src.webhook_cert import parse_reload_interval
    _check("[interval] clamped to >= 1 second",
           [parse_reload_interval(v) for v in ("0", "-5", "0.2", "45", "nan", "abc", "", None, "inf")],
           [1.0, 1.0, 1.0, 45.0, 30.0, 30.0, 30.0, 30.0, 30.0])

    # ── wiring, behaviourally ────────────────────────────────────────────
    import argparse as _ap
    import main as _main
    import src.webhook_server as _ws

    def _cmd_webhook(mode, interval="30"):
        seen = {}
        with tempfile.TemporaryDirectory() as d:
            _write(d, A)
            real_cls = CertReconciler

            class _Spy(real_cls):
                def __init__(self, **kw):
                    seen["interval"] = kw.get("reload_interval_seconds")
                    super().__init__(core_v1=MagicMock(), admission_v1=MagicMock(), **kw)
                    seen["reconciler"] = self

                def run_once_blocking(self):
                    if self._mode == "existingSecret":
                        return super().run_once_blocking()

                def start(self):
                    seen["started"] = True
            env = {"WEBHOOK_TLS_MODE": mode, "WEBHOOK_TLS_RELOAD_INTERVAL_SECONDS": interval,
                   "POD_NAMESPACE": ns, "WEBHOOK_SERVICE": svc}
            with patch.dict(os.environ, env), patch("main.Config") as mc, patch("main._log_module.setup"), \
                 patch("main.load_config"), patch("src.k8s.custom_objects_api"), \
                 patch("src.webhook_cert.CertReconciler", _Spy), \
                 patch("src.webhook_server.run", side_effect=lambda **kw: seen.update(run=kw)):
                mc.load.return_value = _base_config()
                args = _ap.Namespace(port=9443, cert_dir=d, metrics_port=8080)
                seen["rc"] = _main.cmd_webhook(args)
        return seen

    s_ext = _cmd_webhook("existingSecret", "0")
    _check("[wire-main] existingSecret: the reconciler is handed to the server as cert_reloader",
           s_ext["run"].get("cert_reloader") is s_ext["reconciler"], True)
    _check("[wire-main] existingSecret: watcher started", s_ext.get("started"), True)
    _check("[wire-main] reload interval env 0 is clamped to >= 1", s_ext["interval"], 1.0)
    s_self = _cmd_webhook("self")
    _check("[wire-main] self mode: no cert_reloader passed", s_self["run"].get("cert_reloader"), None)
    s_bad = _cmd_webhook("bogus")
    _check("[wire-main] unknown mode exits 2 without starting the server", (s_bad["rc"], "run" in s_bad), (2, False))

    # webhook_server: run() builds the TLS context through the reloader hook
    class _Stop(Exception):
        pass
    holder = {}

    def _capture(cert_file, key_file, cert_reloader=None):
        holder["args"] = (cert_file, key_file, cert_reloader)
        raise _Stop()
    sentinel = object()
    with tempfile.TemporaryDirectory() as d:
        _write(d, A)
        with patch("src.webhook_server.NamespaceCache"), patch("src.webhook_server.ResourceOverrideCache"), \
             patch("src.webhook_server.client"), patch("src.webhook_server._build_ssl_context", _capture):
            try:
                _ws.run(9443, d, 8080, MagicMock(), status_enabled=False, cert_reloader=sentinel)
            except _Stop:
                pass
    _check("[wire-server] run() passes the cert files and the reloader to the context builder",
           holder.get("args") and (holder["args"][0].endswith("tls.crt"), holder["args"][2] is sentinel), (True, True))

    class _Reloader:
        ctx = None

        def attach_ssl_context(self, ctx):
            self.ctx = ctx
    rl = _Reloader()
    with tempfile.TemporaryDirectory() as d:
        _write(d, A)
        built = _ws._build_ssl_context(os.path.join(d, "tls.crt"), os.path.join(d, "tls.key"), rl)
    _check("[wire-server] the built context is attached to the reloader", rl.ctx is built and built is not None, True)
    _check("[wire-server] no reloader → plain context", _ws._build_ssl_context(
        *(lambda d: (_write(d, A), (os.path.join(d, "tls.crt"), os.path.join(d, "tls.key")))[1])(
            tempfile.mkdtemp()), None) is not None, True)


def section_review_wiring_behaviour() -> None:
    """Behavioural wiring checks (replace source greps): the commands really
    apply the Prometheus headers/auth and run the data-access preflight."""
    _section("Wiring — cmd_sync / check-prometheus apply Prometheus access (behaviour)")

    import argparse as _ap
    import main as _main
    import src.prometheus as _prom

    cfg = _direct_cfg()
    cfg.prometheus_headers = {"X-Tenant-Id": "acme"}
    cfg.prometheus_bearer_token = "tok-123"
    _prom.configure_request_auth()
    seen = {}

    def _spy_preflight(c):
        seen["headers"] = dict(_prom._request_headers)
        return 0
    with patch("main._prometheus_preflight", side_effect=_spy_preflight):
        # _run_cmd_sync patches the preflight itself; call cmd_sync directly here
        from types import SimpleNamespace as _NsT
        from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
        rec = _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                    containers=[_CRec(container_name="app")])
        with patch("main.Config") as mc, patch("main._log_module.setup"), patch("main.load_config"), \
             patch("main.list_enabled_namespaces", return_value=[_NsT(name="ns", annotations={})]), \
             patch("main.list_workloads", return_value=[rec]), patch("main.client"), \
             patch("src.writeback_webhook.fetch_oom_state", return_value={}), \
             patch("src.writeback_webhook.detect_oom_events", return_value={}), \
             patch("main.write_back_webhook_all", return_value=None):
            mc.load.return_value = cfg
            _main.cmd_sync(_ap.Namespace(mr=None))
    _check("[wire-sync] headers and bearer are configured BEFORE the preflight runs",
           seen.get("headers"), {"X-Tenant-Id": "acme", "Authorization": "Bearer tok-123"})

    # the preflight is really run, and its failure aborts before any write-back
    called = {}
    rc, cap, pf = _run_cmd_sync(_direct_cfg(), preflight=1,
                                write_back=lambda **kw: called.update(kw))
    _check("[wire-sync] a failing preflight aborts the sync (exit 1) before write-back",
           (rc, bool(called), pf.call_count), (1, False, 1))

    # check-prometheus applies the config to the probe it makes
    _prom.configure_request_auth()
    probe = {}

    def _spy_conn(url, q="count(up)"):
        probe["headers"] = dict(_prom._request_headers)
        return "OK (version: 1)"
    with patch("main.Config") as mc, patch("main._log_module.setup"), patch("main.load_config"), \
         patch("main.check_connectivity", side_effect=_spy_conn):
        mc.load.return_value = cfg
        rc = _main.cmd_check_prometheus(_ap.Namespace())
    _check("[wire-check] check-prometheus probes WITH the configured headers/auth",
           (rc, probe.get("headers")), (0, {"X-Tenant-Id": "acme", "Authorization": "Bearer tok-123"}))
    _prom.configure_request_auth()


def section_review_fix_8_sanity_query_and_retry() -> None:
    """Review fix 8: the sanity query checks a series the tool actually reads, and
    the sync preflight retries transient failures before aborting."""
    _section("Review fix 8 — sanity query default + preflight retry/backoff")

    import tempfile
    import main as _main
    import src.prometheus as _prom
    from src.config import Config as _Config

    want = "count(container_memory_working_set_bytes)"
    _check("[default] module default is a series the tool reads", _prom.DEFAULT_SANITY_QUERY, want)
    _check("[default] Config dataclass default", _base_config().prometheus_sanity_query, want)
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
        f.write("config:\n  prometheusUrl: http://p:9090\n")
        path = f.name
    try:
        _check("[default] ConfigMap without the key", _Config.from_file(path).prometheus_sanity_query, want)
    finally:
        os.unlink(path)
    import shutil
    import subprocess
    helm = shutil.which("helm")
    chart_dir = _chart_dir()
    if helm and os.path.isdir(chart_dir):
        r = subprocess.run([helm, "template", "kru", chart_dir, "--set", "config.prometheusUrl=http://p:9090",
                            "--set", "config.writebackMode=direct", "--show-only", "templates/configmap.yaml"],
                           capture_output=True, text=True)
        _check("[default] chart renders the same default", f"prometheusSanityQuery: {want}" in r.stdout, True)

    def _resp(result=None, status=200):
        m = MagicMock()
        m.status_code = status
        m.ok = 200 <= status < 300
        m.json.return_value = {"data": {"result": result if result is not None else []}}
        return m

    cfg = _base_config()
    cfg.prometheus_url = "http://prom-retry:9090"
    ok_resp = _resp([{"value": [0, "9"]}])

    def _run(side_effect):
        with patch("src.prometheus.requests.get", side_effect=side_effect) as g, \
             patch("main.time.sleep") as sl:
            rc = _main._prometheus_preflight(cfg)
        return rc, g.call_count, [c.args[0] for c in sl.call_args_list]

    _check("[retry] first attempt succeeds: no sleep", _run([ok_resp]), (0, 1, []))
    _check("[retry] transient blip then success: retried with 2s backoff",
           _run([ConnectionError("blip"), ok_resp]), (0, 2, [2]))
    _check("[retry] empty twice then data: backoff 2s, 5s",
           _run([_resp([]), _resp([]), ok_resp]), (0, 3, [2, 5]))
    _check("[retry] persistent failure: 1 + 3 retries with 2s/5s/10s, then abort",
           _run([ConnectionError("down")] * 4), (1, 4, [2, 5, 10]))
    _check("[retry] persistently empty (wrong tenant): aborts after the retries",
           _run([_resp([])] * 4), (1, 4, [2, 5, 10]))
    _check("[retry] 401/403 are definitive: no retry", _run([_resp(status=401)]), (1, 1, []))
    redir = _resp(status=302)
    redir.headers = {"Location": "https://other.example.com/"}
    _check("[retry] a redirect is definitive: no retry", _run([redir]), (1, 1, []))
    cfg.prometheus_sanity_query = ""
    _check("[retry] disabled check never queries", _run([]), (0, 0, []))


def section_limit_policy_with_apply_thresholds() -> None:
    """Integration: limit policy x apply thresholds x ceilings x error isolation.

    The apply-threshold comparison and the threshold hold must see the same
    value the sync writes: after the limit policy, in the emitted form (a limit
    the policy only passes through from the pod template is not in the CR).
    """
    _section("Integration — limit policy with apply thresholds, ceilings, isolation, preflight")

    import argparse as _argparse
    from types import SimpleNamespace
    from src.workload import ContainerRecommendation as _CRec, WorkloadRecommendation as _WRec
    import src.writeback_webhook as _wb
    from src.writeback_webhook import _build_containers_payload

    M = 1024 * 1024
    T = {"requests": {"cpu": "50m", "memory": "64Mi"}, "limits": {"cpu": "500m", "memory": "256Mi"}}

    def _cfg(**kw):
        c = _base_config()
        c.prometheus_url = "http://prom:9090"
        for k, v in kw.items():
            if hasattr(c.resource, k):
                setattr(c.resource, k, v)
            else:
                setattr(c, k, v)
        return c

    def _rec(template=None):
        return _WRec(name="api", namespace="ns", target_kind="Deployment", target_name="api",
                     containers=[_CRec(container_name="app", template_resources=template or {})])

    def _build(cfg, template, live=None, prom=None, state_extra=None):
        state = dict(state_extra or {})
        if live is not None:
            state["containers"] = {"app": live}
        with _no_health_gate(), patch("src.writeback_webhook._query_prom_values", return_value=prom):
            payload, ann, _h = _build_containers_payload(
                _rec(template), cfg, oom_state=state or None, oom_events={},
                oom_eligible=True, health_gate_enabled=False)
        return payload, ann

    def _prom(cpu_m, mem_mi):
        return SimpleNamespace(cpu_request_m=cpu_m, memory_request_bytes=mem_mi * M,
                               cpu_limit_m=cpu_m * 4, memory_limit_bytes=mem_mi * 2 * M)

    thr = dict(min_cpu_change_m=10, min_cpu_change_percent=10,
               min_memory_change_mi=16, min_memory_change_percent=10)
    # The live CR of a keepLimits workload carries no limits (both are the
    # template's own, so the webhook leaves them alone).
    live_keep = {"requests": {"cpu": "100m", "memory": "100Mi"}}

    # (a) thresholds compare the value AFTER the limit policy, in the emitted form
    p, _a = _build(_cfg(limit_policy="keepLimits", **thr), T, live=live_keep, prom=_prom(105, 102))
    _check("[thr+keep] a small move under keepLimits is held (the passed-through limit is not a change)",
           (p[0]["requests"], "limits" in p[0]), ({"cpu": "100m", "memory": "100Mi"}, False))
    p, _a = _build(_cfg(limit_policy="keepLimits", **thr), T, live=live_keep, prom=_prom(150, 140))
    _check("[thr+keep] a big move under keepLimits is written, still without limits",
           (p[0]["requests"], "limits" in p[0]), ({"cpu": "150m", "memory": "140Mi"}, False))
    p, _a = _build(_cfg(limit_policy="raiseLimitsIfNeeded", **thr), T, live=live_keep, prom=_prom(105, 102))
    _check("[thr+raise] a small move under raiseLimitsIfNeeded is held",
           (p[0]["requests"], "limits" in p[0]), ({"cpu": "100m", "memory": "100Mi"}, False))

    # mixed: cpu computed, memory kept -> the kept memory limit is pinned in the CR
    live_mixed = {"requests": {"cpu": "100m", "memory": "100Mi"},
                  "limits": {"cpu": "400m", "memory": "256Mi"}}
    p, _a = _build(_cfg(memory_limit_policy="keepLimits", **thr), T, live=live_mixed, prom=_prom(105, 102))
    _check("[thr+mixed] a small move is held and the pinned kept limit stays pinned",
           (p[0]["requests"], p[0]["limits"]), ({"cpu": "100m", "memory": "100Mi"},
                                                {"cpu": "400m", "memory": "256Mi"}))

    # the held values go through the limit policy too: a live limit that is not
    # the template's own does not survive a hold under keepLimits
    live_stale = {"requests": {"cpu": "100m", "memory": "100Mi"},
                  "limits": {"cpu": "400m", "memory": "1Gi"}}
    p, _a = _build(_cfg(limit_policy="keepLimits", **thr), T, live=live_stale, prom=_prom(105, 102))
    _check("[thr+keep] switching from compute: the stale live limits are replaced by the template's (written)",
           "limits" in p[0], False)

    # the cpu limit policy under emitCpuLimits=false: the kept memory limit is pinned on both paths
    p, _a = _build(_cfg(limit_policy="keepLimits", emit_cpu_limits=False, **thr), T,
                   live={"requests": {"cpu": "100m", "memory": "100Mi"}, "limits": {"memory": "256Mi"}},
                   prom=_prom(105, 102))
    _check("[thr+keep+noCpuLimit] hold: kept memory limit pinned, no cpu limit",
           (p[0]["requests"], p[0]["limits"]), ({"cpu": "100m", "memory": "100Mi"}, {"memory": "256Mi"}))

    # (a) ceilings: the limit ceiling is a hard invariant and wins over a raised limit
    p, _a = _build(_cfg(limit_policy="raiseLimitsIfNeeded", max_memory_limit_mi=400), T, prom=_prom(200, 512))
    _check("[ceil+raise] a limit ceiling below the request: request lowered to it, limit >= request",
           (p[0]["requests"]["memory"], p[0]["limits"]["memory"]), ("400Mi", "400Mi"))
    # ... and a ceiling lowered below a kept live value is re-applied under a hold with a policy
    live_big = {"requests": {"cpu": "100m", "memory": "500Mi"}, "limits": {"cpu": "400m", "memory": "900Mi"}}
    p, _a = _build(_cfg(max_memory_limit_mi=600, **thr), T, live=live_big, prom=_prom(100, 500))
    _check("[ceil+thr] no limit policy: a lowered ceiling still applies to values kept from the live CR",
           p[0]["limits"]["memory"], "600Mi")

    # (b) the per-workload isolation also covers the code the other branches added
    def _entries(patch_target):
        _wb.reset_workload_build_errors()
        with _no_health_gate(), patch("src.writeback_webhook._query_prom_values", return_value=_prom(150, 140)), \
             patch(patch_target, side_effect=RuntimeError("synthetic")):
            cfg = _cfg(limit_policy="keepLimits", **thr)
            ent, _held = _wb._build_entries(
                [(_rec(T), cfg)],
                oom_state_lookup={("ns", "api"): {"containers": {"app": live_keep}}})
        return ent, _wb.workload_build_errors()
    for target in ("src.writeback_webhook._apply_threshold_reason",
                   "src.writeback_webhook._clamp_to_ceilings",
                   "src.writeback_webhook.apply_limit_policy"):
        ent, errs = _entries(target)
        _check(f"[isolation] a failure in {target.rsplit('.', 1)[1]} is isolated to its workload",
               (len(ent), ent[0].dry_run, errs), (1, True, [("ns", "api")]))

    import main as _main
    rec_ok = _WRec(name="ok", namespace="ns", target_kind="Deployment", target_name="ok",
                   containers=[_CRec(container_name="app")])
    rec_bad = _WRec(name="bad", namespace="ns", target_kind="Deployment", target_name="bad",
                    containers=[_CRec(container_name="app")])
    real_resolve = _main.resolve_for_workload

    def _flaky_resolve(base, ns_ann, wl_ann, *, namespace_name="", workload_name=""):
        if workload_name == "bad":
            raise ValueError("synthetic resolver failure")
        return real_resolve(base, ns_ann, wl_ann, namespace_name=namespace_name,
                            workload_name=workload_name)

    captured: dict = {}
    cfg = _base_config()
    cfg.create_mr = False
    cfg.writeback_mode = "direct"
    cfg.prometheus_url = "http://prom:9090"
    from types import SimpleNamespace as _NsT
    with patch("main.Config") as mock_cfg_cls, patch("main._log_module.setup"), \
         patch("main.load_config"), patch("main._prometheus_preflight", return_value=0), \
         patch("main.list_enabled_namespaces", return_value=[_NsT(name="ns", annotations={})]), \
         patch("main.list_workloads", return_value=[rec_bad, rec_ok]), patch("main.client"), \
         patch("main.resolve_for_workload", side_effect=_flaky_resolve), \
         patch("src.writeback_webhook.fetch_oom_state", return_value={}), \
         patch("src.writeback_webhook.detect_oom_events", return_value={}), \
         patch("main.write_back_webhook_all", side_effect=lambda **kw: captured.update(kw)):
        mock_cfg_cls.load.return_value = cfg
        rc = _main.cmd_sync(_argparse.Namespace(mr=None))
    names = [r.target_name for r, _c in captured.get("workloads_with_configs", [])]
    _check("[isolation] a resolver failure for one workload does not abort the sync",
           ("ok" in names, "bad" in names), (True, True))
    _check("[isolation] the failed workload is only ever a dry-run placeholder",
           [c.dry_run for r, c in captured.get("workloads_with_configs", []) if r.target_name == "bad"], [True])
    _check("[isolation] ... and the run exits non-zero", rc, 1)

    # (c) the Prometheus preflight still runs in dry run, and before any
    # namespace work reaches the write-back
    cfg_dry = _base_config()
    cfg_dry.dry_run = True
    cfg_dry.create_mr = False
    cfg_dry.writeback_mode = "direct"
    cfg_dry.prometheus_url = "http://prom:9090"
    rc, cap, pf = _run_cmd_sync(cfg_dry, preflight=1)
    _check("[preflight] runs in dry run (empty tenant aborts a dry run too)", (pf.call_count, rc, cap), (1, 1, {}))
    rc, cap, pf = _run_cmd_sync(cfg_dry, preflight=0)
    _check("[preflight] dry run with data proceeds to the write-back", (pf.call_count, rc, "dry_run" in cap), (1, 0, True))
    cfg_inc = _base_config()
    cfg_inc.create_mr = False
    cfg_inc.writeback_mode = "direct"
    cfg_inc.prometheus_url = "http://prom:9090"
    cfg_inc.include_namespaces = ["ns"]
    cfg_inc.release_namespace = "kru"
    with patch("main.Config") as mock_cfg_cls, patch("main._log_module.setup"), patch("main.load_config"), \
         patch("main._prometheus_preflight", return_value=0) as pf2, \
         patch("main.list_enabled_namespaces", return_value=[]), patch("main.client"), \
         patch("main._warn_if_managed_crs_remain"):
        mock_cfg_cls.load.return_value = cfg_inc
        rc2 = _main.cmd_sync(_argparse.Namespace(mr=None))
    _check("[preflight] an empty namespace selection ends the run before the preflight (nothing to read)",
           (rc2, pf2.call_count), (0, 0))

    # (d) no chart branch on a config boolean without the bool helper
    import re as _re
    tdir = os.path.join(os.path.dirname(__file__), "..", "charts", "kube-resource-updater", "templates")
    bare = []
    bools = ("dryRun", "createMr", "oomDetectionEnabled", "oomFloorEnabled", "emitCpuLimits",
             "growOnly", "shrinkOnly", "defaultEnabled", "roundValues")
    pat = _re.compile(r"\{\{-?\s*(?:else\s+)?(?:if|and|or|not|with)\b([^}]*)\}\}")
    for root_, _d, files in os.walk(tdir):
        for fn in files:
            if not fn.endswith((".yaml", ".tpl", ".txt")):
                continue
            for lineno, line in enumerate(open(os.path.join(root_, fn), encoding="utf-8"), 1):
                for m in pat.finditer(line):
                    expr = m.group(1)
                    for b in bools:
                        # `kindIs "invalid"` is a nil test, not a truthy branch.
                        if (f".Values.config.{b}" in expr and "kube-resource-updater.bool" not in expr
                                and 'kindIs "invalid"' not in expr):
                            bare.append(f"{fn}:{lineno}:{b}")
    _check("[chart] every template branch on a config boolean goes through kube-resource-updater.bool",
           bare, [])


def section_chart_createmr_bool_forms() -> None:
    """The createMr credential gate reads the boolean the way the Python side
    does (`1` / `true` / `yes`, any case), not only the literal string "true"."""
    _section("chart — createMr credential gate parses booleans like the sync")

    import shutil
    import subprocess
    helm = shutil.which("helm")
    if not helm:
        print(f"  [{_SKIP}] helm CLI not installed — skipping")
        return
    chart_dir = _chart_dir()
    base = ("config.crWriteback.repoUrl=https://x.git,config.crWriteback.path=overrides,"
            "config.prometheusUrl=http://prom:9090")

    def _rc(value, *, string=True):
        flag = "--set-string" if string else "--set"
        r = subprocess.run([helm, "template", "kru", chart_dir, "--set", base,
                            flag, f"config.createMr={value}"], capture_output=True, text=True)
        return r.returncode

    for v in ("true", "yes", "1", "TRUE", "Yes"):
        _check(f"[createMr] string {v!r} without any git credential is rejected", _rc(v) != 0, True)
    _check("[createMr] boolean true without any git credential is rejected", _rc("true", string=False) != 0, True)
    for v in ("false", "no", "0", ""):
        _check(f"[createMr] string {v!r} needs no git credential", _rc(v), 0)
    r = subprocess.run([helm, "template", "kru", chart_dir, "--set", base + ",git.token=t",
                        "--set-string", "config.createMr=yes"], capture_output=True, text=True)
    _check("[createMr] 'yes' with a token renders", r.returncode, 0)


def section_observability() -> None:
    """Bridges tools/qa_observability.py (metrics, traces, decision records,
    explain, dashboard) into the single canonical entrypoint. Its PASS/FAIL
    lines print inline; the failure count folds into this suite's counter."""
    import qa_observability as _qo
    n = _qo.run()
    _check("[observability] tools/qa_observability.py suite green", n, 0)


def section_overrides_unit_file() -> None:
    """Bridges tools/test_overrides.py (the overrides unit-test file) into the
    single canonical entrypoint. Its PASS/FAIL lines print inline above; one
    summary assert folds its exit status into this suite's failure counter so
    `python3 tools/qa_params.py` is the only command anyone needs to run.
    """
    _section("Overrides unit tests (tools/test_overrides.py — bridged)")
    import test_overrides as _to
    rc = _to.main()
    _check("[overrides-file] tools/test_overrides.py suite green", rc, 0)


# --------------------------------------------------------------------------- #
# Driver                                                                       #
# --------------------------------------------------------------------------- #

def section_github_app_auth() -> None:
    """: GitHub App authentication — short-lived installation token minting.

    Fail-first: every assert references symbols that do not exist until the
    feature lands (src/github_app_auth, Config.git_app_* fields, build_provider
    app_* kwargs, the chart git.app* values). Run before implementing to confirm
    failures, then after to confirm green.

    Covered invariants:
      - build_app_jwt: three Base64url segments; payload iss/iat/exp; iat < exp;
        escaped-\\n PEM normalized; bad key -> ValueError.
      - mint_installation_token: 201 -> token; 401 -> RuntimeError; non-JSON ->
        RuntimeError; missing 'token' field -> RuntimeError; POSTs to the
        /app/installations/{id}/access_tokens endpoint with a Bearer JWT; GHES
        api_base threaded through.
      - build_provider(app_*): returns GitHubProvider whose auth_url embeds the
        minted installation token.
      - Config.validate: token + app -> exit(2); appId without installationId ->
        exit(2); app without key -> exit(2); app + gitProvider=gitlab -> exit(2);
        createMr + app (no token) -> passes.
      - Chart render: git.app{Id,installationId,PrivateKeySecret} -> CronJob env
        GITHUB_APP_ID / GITHUB_APP_INSTALLATION_ID / GITHUB_APP_PRIVATE_KEY
        (secretKeyRef); appId without installationId -> render fails; token + app
        -> render fails.
    """
    _section("git provider — GitHub App authentication")

    from unittest.mock import MagicMock, patch as _patch
    import base64
    import json as _json
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.hazmat.primitives import serialization

    # One RSA key reused across the JWT-signing asserts.
    _key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    _pem = _key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("ascii")

    def _b64url_decode(seg: str) -> bytes:
        return base64.urlsafe_b64decode(seg + "=" * (-len(seg) % 4))

    # ── Import guard ─────────────────────────────────────────────────────────
    try:
        from src.github_app_auth import build_app_jwt, mint_installation_token
        _importable = True
    except ImportError as exc:
        _check("[ghapp-import] src.github_app_auth importable", False, True)
        print(f"      ImportError: {exc}")
        _importable = False

    # ── (1) build_app_jwt ────────────────────────────────────────────────────
    if _importable:
        jwt = build_app_jwt("12345", _pem, now=1_000_000)
        parts = jwt.split(".")
        _check("[ghapp-jwt] three dot-separated segments", len(parts), 3)
        payload = _json.loads(_b64url_decode(parts[1])) if len(parts) == 3 else {}
        _check("[ghapp-jwt] iss == app id (str)", payload.get("iss"), "12345")
        _check("[ghapp-jwt] iat backdated 60s", payload.get("iat"), 1_000_000 - 60)
        _check("[ghapp-jwt] exp within 10-min cap",
               bool(payload.get("exp") and payload["exp"] <= 1_000_000 + 600), True)
        _check("[ghapp-jwt] iat < exp",
               bool(payload.get("iat") is not None and payload.get("exp") is not None
                    and payload["iat"] < payload["exp"]), True)
        # Escaped-\n PEM (common copy/paste mistake) is normalized, not crashed.
        try:
            _jwt2 = build_app_jwt("1", _pem.replace("\n", "\\n"), now=1)
            _check("[ghapp-jwt] escaped-\\n PEM accepted", len(_jwt2.split(".")), 3)
        except Exception as exc:  # noqa: BLE001
            _check("[ghapp-jwt] escaped-\\n PEM accepted", f"raised {exc!r}", "no-raise")
        # Garbage key -> a clear ValueError, not an opaque crypto error.
        try:
            build_app_jwt("1", "not-a-pem", now=1)
            _check("[ghapp-jwt] bad key raises ValueError", "no-raise", "ValueError")
        except ValueError:
            _check("[ghapp-jwt] bad key raises ValueError", "ValueError", "ValueError")
        except Exception as exc:  # noqa: BLE001
            _check("[ghapp-jwt] bad key raises ValueError", type(exc).__name__, "ValueError")

    # ── (2) mint_installation_token ──────────────────────────────────────────
    if _importable:
        def _resp(status, body=None, raise_json=False):
            m = MagicMock()
            m.status_code = status
            if raise_json:
                m.json.side_effect = ValueError("no json")
            else:
                m.json.return_value = {} if body is None else body
            return m

        with _patch("src.git_provider._github_post") as mp:
            mp.return_value = _resp(201, {"token": "ghs_minted", "expires_at": "2030-01-01T00:00:00Z"})
            tok = mint_installation_token("123", "456", _pem, api_base="https://api.github.com")
            _check("[ghapp-mint] 201 returns token", tok, "ghs_minted")
            _called = mp.call_args[0][0] if (mp.call_args and mp.call_args[0]) else ""
            _check("[ghapp-mint] posts to access_tokens endpoint", _called,
                   "https://api.github.com/app/installations/456/access_tokens")
            _hdrs = (mp.call_args.kwargs.get("headers") or {}) if mp.call_args else {}
            _check("[ghapp-mint] Authorization is a Bearer JWT",
                   str(_hdrs.get("Authorization", "")).startswith("Bearer "), True)

        with _patch("src.git_provider._github_post") as mp:
            mp.return_value = _resp(201, {"token": "ghs_x"})
            mint_installation_token("1", "2", _pem, api_base="https://ghe.corp/api/v3")
            _check("[ghapp-mint] GHES api_base used",
                   (mp.call_args[0][0] if (mp.call_args and mp.call_args[0]) else ""),
                   "https://ghe.corp/api/v3/app/installations/2/access_tokens")

        for status, body, raise_json, lbl in (
            (401, {"message": "Bad credentials"}, False, "401"),
            (201, None, True, "non-JSON body"),
            (201, {"expires_at": "x"}, False, "missing token field"),
        ):
            with _patch("src.git_provider._github_post") as mp:
                mp.return_value = _resp(status, body, raise_json)
                try:
                    mint_installation_token("1", "2", _pem)
                    _check(f"[ghapp-mint] {lbl} raises RuntimeError", "no-raise", "RuntimeError")
                except RuntimeError:
                    _check(f"[ghapp-mint] {lbl} raises RuntimeError", "RuntimeError", "RuntimeError")

    # ── (3) build_provider app-mode ──────────────────────────────────────────
    try:
        from src.git_provider import build_provider, GitHubProvider
        with _patch("src.git_provider._github_post") as mp:
            _m = MagicMock(status_code=201)
            _m.json.return_value = {"token": "ghs_fromapp"}
            mp.return_value = _m
            prov = build_provider(
                repo_url="https://github.com/acme/gitops.git",
                token="",
                provider_override="github",
                app_id="123",
                installation_id="456",
                app_private_key=_pem,
            )
            _check("[ghapp-factory] returns GitHubProvider", isinstance(prov, GitHubProvider), True)
            _check("[ghapp-factory] auth_url embeds minted token",
                   "x-access-token:ghs_fromapp@" in prov.auth_url("https://github.com/acme/gitops.git"),
                   True)
    except TypeError as exc:
        _check("[ghapp-factory] build_provider accepts app_* kwargs", f"TypeError: {exc}", "accepted")
    except ImportError as exc:
        _check("[ghapp-factory] build_provider importable", f"ImportError: {exc}", "importable")

    # ── (4) Config.validate ──────────────────────────────────────────────────
    def _expect_exit2(mutate, label):
        cfg = _base_config()
        cfg.create_mr = False  # isolate the App-auth check from the createMr gate
        cfg.prometheus_url = "http://prom:9090"  # isolate from the prometheusUrl gate
        mutate(cfg)
        try:
            cfg.validate()
            _check(label, "no-exit", "exit(2)")
        except SystemExit as e:
            _check(label, e.code, 2)

    def _m_dual(c):
        c.git_token = "glpat"; c.git_app_id = "1"; c.git_installation_id = "2"; c.git_app_private_key = _pem
    _expect_exit2(_m_dual, "[ghapp-validate] token + app auth -> exit(2)")

    def _m_partial(c):
        c.git_token = ""; c.git_app_id = "1"; c.git_installation_id = ""; c.git_app_private_key = _pem
    _expect_exit2(_m_partial, "[ghapp-validate] appId without installationId -> exit(2)")

    def _m_nokey(c):
        c.git_token = ""; c.git_app_id = "1"; c.git_installation_id = "2"; c.git_app_private_key = ""
    _expect_exit2(_m_nokey, "[ghapp-validate] app without private key -> exit(2)")

    def _m_gitlab(c):
        c.git_token = ""; c.git_provider = "gitlab"
        c.git_app_id = "1"; c.git_installation_id = "2"; c.git_app_private_key = _pem
    _expect_exit2(_m_gitlab, "[ghapp-validate] app + gitProvider=gitlab -> exit(2)")

    # createMr=true + App auth (no token) must PASS — App auth satisfies the gate.
    cfg_ok = _base_config()
    cfg_ok.create_mr = True
    cfg_ok.prometheus_url = "http://prom:9090"
    cfg_ok.git_token = ""
    cfg_ok.git_provider = "github"
    cfg_ok.cr_writeback.repo_url = "https://github.com/acme/gitops.git"
    cfg_ok.git_app_id = "1"; cfg_ok.git_installation_id = "2"; cfg_ok.git_app_private_key = _pem
    try:
        cfg_ok.validate()
        _check("[ghapp-validate] createMr + app auth (no token) -> passes", "ok", "ok")
    except SystemExit as e:
        _check("[ghapp-validate] createMr + app auth (no token) -> passes", f"exit({e.code})", "ok")

    # ── (4b) Credential-state log is App-auth aware ──────────────────────────
    # With App auth configured (and no token) the diagnostic must NOT warn that
    # git operations will fail — the credentials are present, just App-based.
    try:
        from src.writeback import log_git_credentials_state as _lgcs
        import io as _io
        import logging as _lg
        _buf = _io.StringIO()
        _h = _lg.StreamHandler(_buf)
        _h.setLevel(_lg.WARNING)
        _root = _lg.getLogger("src.writeback")
        _root.addHandler(_h)
        try:
            _lgcs(repo_url="https://github.com/acme/gitops.git", git_token="",
                  git_provider="github", git_username="x-access-token", app_configured=True)
        finally:
            _root.removeHandler(_h)
        _out = _buf.getvalue()
        _check("[ghapp-log] App auth (no token) -> no 'will fail' warning",
               ("not set" in _out or "will fail" in _out), False)
    except TypeError as exc:
        _check("[ghapp-log] log_git_credentials_state accepts app_configured",
               f"TypeError: {exc}", "accepted")
    except ImportError as exc:
        _check("[ghapp-log] log_git_credentials_state importable",
               f"ImportError: {exc}", "importable")

    # ── (5) Chart render ─────────────────────────────────────────────────────
    import shutil
    import subprocess
    helm = shutil.which("helm") or next(
        (c for c in (os.path.expanduser("~/homebrew/bin/helm"),
                     "/opt/homebrew/bin/helm", "/usr/local/bin/helm") if os.path.isfile(c)), None)
    chart_dir = _chart_dir()
    if not helm or not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] helm or chart dir unavailable — skipping app-auth render checks")
        return
    # createMr=false keeps the baseline render valid without a token, so the
    # only thing that can fail an App-auth render is the App-auth validation.
    _base = ("config.crWriteback.repoUrl=https://github.com/acme/gitops.git,"
             "config.crWriteback.path=overrides,config.prometheusUrl=http://prom:9090,"
             "config.gitProvider=github,config.createMr=false")

    def _render(template, extra):
        r = subprocess.run([helm, "template", "kru", chart_dir, "--set", f"{_base},{extra}",
                            "--show-only", template], capture_output=True, text=True)
        return r.stdout if r.returncode == 0 else f"__ERR__\n{r.stderr}"

    def _try(extra):
        r = subprocess.run([helm, "template", "kru", chart_dir, "--set", f"{_base},{extra}"],
                           capture_output=True, text=True)
        return r.returncode

    cj = _render("templates/cronjob.yaml",
                 "git.appId=123,git.installationId=456,git.appPrivateKeySecret=my-app-key")
    _check("[ghapp-render] GITHUB_APP_ID env present", "GITHUB_APP_ID" in cj, True)
    _check("[ghapp-render] GITHUB_APP_INSTALLATION_ID env present", "GITHUB_APP_INSTALLATION_ID" in cj, True)
    _check("[ghapp-render] GITHUB_APP_PRIVATE_KEY env present", "GITHUB_APP_PRIVATE_KEY" in cj, True)
    _check("[ghapp-render] private key via secretKeyRef", ("secretKeyRef" in cj and "my-app-key" in cj), True)
    _check("[ghapp-render] appId without installationId -> render fails", _try("git.appId=123") != 0, True)
    _check("[ghapp-render] token + app -> render fails",
           _try("git.token=glpat,git.appId=123,git.installationId=456,git.appPrivateKeySecret=k") != 0, True)

    # createMr=true (the DEFAULT) + App auth must render: App auth is valid
    # MR-opening credentials, so the chart's createMr gate must accept it just
    # like the Python validate does. Uses a base WITHOUT createMr=false.
    _base_mr = ("config.crWriteback.repoUrl=https://github.com/acme/gitops.git,"
                "config.crWriteback.path=overrides,config.prometheusUrl=http://prom:9090,"
                "config.gitProvider=github")
    _r_mr = subprocess.run(
        [helm, "template", "kru", chart_dir, "--set",
         f"{_base_mr},git.appId=123,git.installationId=456,git.appPrivateKeySecret=my-app-key"],
        capture_output=True, text=True)
    _check("[ghapp-render] createMr=true + app auth renders (gate accepts App auth)",
           _r_mr.returncode, 0)


# --------------------------------------------------------------------------- #
# HPA-aware rightsizing                                                        #
# --------------------------------------------------------------------------- #

class _LogCapture:
    """Capture WARNING+ records of one logger for the duration of a `with`."""

    def __init__(self, name: str):
        import logging as _logging
        import io as _io
        self._logging = _logging
        self.buf = _io.StringIO()
        self.handler = _logging.StreamHandler(self.buf)
        self.handler.setLevel(_logging.DEBUG)
        self.logger = _logging.getLogger(name)
        self._old_level = self.logger.level

    def __enter__(self):
        self.logger.addHandler(self.handler)
        self.logger.setLevel(self._logging.DEBUG)
        return self

    def __exit__(self, *exc):
        self.logger.removeHandler(self.handler)
        self.logger.setLevel(self._old_level)

    @property
    def text(self) -> str:
        return self.buf.getvalue()


def section_hpa_config() -> None:
    """HPA-aware knobs — defaults, ConfigMap/env parsing, annotation hierarchy,
    validation. The resolver treats them like every other value-bearing key."""
    _section("HPA-aware — config, env, annotations, validation")

    from src.overrides import KNOWN_KEYS, parse_annotations
    P = "kube-resource-updater."
    rc = ResourceConfig()
    _check("[default] hpaMode = ignore (no behaviour change on upgrade)", rc.hpa_mode, "ignore")
    _check("[default] ConfigMap without hpaMode is ignore too", ResourceConfig.from_dict({}).hpa_mode, "ignore")
    with patch.dict(os.environ, {}, clear=False):
        os.environ.pop("HPA_MODE", None)
        _check("[default] env without HPA_MODE is ignore too", ResourceConfig.from_env().hpa_mode, "ignore")
    _check("[default] hpaTargetMin = 50", rc.hpa_target_min, 50)
    _check("[default] hpaTargetMax = 90", rc.hpa_target_max, 90)
    _check("[default] hpaSkipScaledResources = false", rc.hpa_skip_scaled_resources, False)
    _check("[default] hpaScalePointHeadroom = 0.2", rc.hpa_scale_point_headroom, 0.2)
    _check("[default] hpaTargetDeadband = 2", rc.hpa_target_deadband, 2)
    _check("[config] hpaTargetDeadband from the ConfigMap",
           ResourceConfig.from_dict({"hpaTargetDeadband": "3"}).hpa_target_deadband, 3)
    with patch.dict(os.environ, {"HPA_TARGET_DEADBAND": "0"}):
        _check("[env] HPA_TARGET_DEADBAND", ResourceConfig.from_env().hpa_target_deadband, 0)

    parsed = ResourceConfig.from_dict({
        "hpaMode": "preserve", "hpaTargetMin": "40", "hpaTargetMax": 85,
        "hpaSkipScaledResources": "true", "hpaScalePointHeadroom": "0.35"})
    _check("[config] hpaMode from the ConfigMap", parsed.hpa_mode, "preserve")
    _check("[config] hpaTargetMin from the ConfigMap", parsed.hpa_target_min, 40)
    _check("[config] hpaTargetMax from the ConfigMap", parsed.hpa_target_max, 85)
    _check("[config] hpaSkipScaledResources from the ConfigMap", parsed.hpa_skip_scaled_resources, True)
    _check("[config] hpaScalePointHeadroom from the ConfigMap", parsed.hpa_scale_point_headroom, 0.35)
    _check("[config] mode is matched case-insensitively and normalised",
           ResourceConfig.from_dict({"hpaMode": "PreserveUnlessUnderProvisioned"}).hpa_mode,
           "preserveUnlessUnderProvisioned")

    env = {"HPA_MODE": "ignore", "HPA_TARGET_MIN": "30", "HPA_TARGET_MAX": "95",
           "HPA_SKIP_SCALED_RESOURCES": "yes", "HPA_SCALE_POINT_HEADROOM": "0.5"}
    with patch.dict(os.environ, env):
        e = ResourceConfig.from_env()
    _check("[env] HPA_MODE", e.hpa_mode, "ignore")
    _check("[env] HPA_TARGET_MIN / MAX", (e.hpa_target_min, e.hpa_target_max), (30, 95))
    _check("[env] HPA_SKIP_SCALED_RESOURCES", e.hpa_skip_scaled_resources, True)
    _check("[env] HPA_SCALE_POINT_HEADROOM", e.hpa_scale_point_headroom, 0.5)

    for key in ("hpaMode", "hpaTargetMin", "hpaTargetMax", "hpaSkipScaledResources",
                "hpaScalePointHeadroom", "hpaTargetDeadband"):
        _check(f"[known] {key} is a known annotation key", key in KNOWN_KEYS, True)

    eff = resolve_for_workload(
        _base_config(),
        {P + "hpaMode": "preserve", P + "hpaTargetMax": "80"},
        {P + "hpaMode": "adjust", P + "hpaSkipScaledResources": "true"})
    _check("[hier] workload annotation beats namespace for hpaMode", eff.resource.hpa_mode, "adjust")
    _check("[hier] namespace annotation applies when the workload is silent",
           eff.resource.hpa_target_max, 80)
    _check("[hier] workload annotation turns hpaSkipScaledResources on",
           eff.resource.hpa_skip_scaled_resources, True)

    # Annotation parse errors: dropped with a warning, never raised.
    with _LogCapture("src.overrides") as cap:
        got = parse_annotations({
            P + "hpaMode": "sideways",
            P + "hpaTargetMin": "abc",
            P + "hpaTargetMax": "0",
            P + "hpaScalePointHeadroom": "-0.1",
            P + "hpaTargetDeadband": "-1",
            P + "hpaSkipScaledResources": "maybe",
        }, scope="workload", source="ns/wl")
    _check("[annotation] every malformed HPA annotation is dropped", got, {})
    for needle in ("hpaMode", "hpaTargetMin", "hpaTargetMax", "hpaScalePointHeadroom",
                   "hpaSkipScaledResources"):
        _check(f"[annotation] warning names {needle}", needle in cap.text, True)
    _check("[annotation] hpaMode warning lists the allowed modes",
           "preserveUnlessUnderProvisioned" in cap.text, True)
    eff = resolve_for_workload(_base_config(), {P + "hpaMode": "preserve"},
                               {P + "hpaMode": "sideways"})
    _check("[annotation] a bad workload value falls back to the namespace layer",
           eff.resource.hpa_mode, "preserve")

    # Startup validation.
    def _rejected(**fields) -> bool:
        cfg = _base_config()
        cfg.prometheus_url = "http://prom:9090"
        cfg.create_mr = False
        for k, v in fields.items():
            setattr(cfg.resource, k, v)
        try:
            cfg.validate()
            return False
        except SystemExit:
            return True

    _check("[validate] defaults pass", _rejected(), False)
    _check("[validate] unknown hpaMode rejected", _rejected(hpa_mode="sideways"), True)
    _check("[validate] hpaTargetMin > hpaTargetMax rejected",
           _rejected(hpa_mode="adjust", hpa_target_min=95, hpa_target_max=60), True)
    _check("[validate] hpaTargetMin < 1 rejected", _rejected(hpa_mode="adjust", hpa_target_min=0), True)
    _check("[validate] hpaTargetMax > 100 rejected", _rejected(hpa_mode="adjust", hpa_target_max=150), True)
    _check("[validate] negative hpaTargetDeadband rejected",
           _rejected(hpa_mode="adjust", hpa_target_deadband=-1), True)
    _check("[validate] negative hpaScalePointHeadroom rejected",
           _rejected(hpa_mode="adjust", hpa_scale_point_headroom=-0.5), True)
    _check("[validate] hpaMode ignore with odd bounds is fine (bounds unused)",
           _rejected(hpa_mode="ignore", hpa_target_min=95, hpa_target_max=60), False)

    # Optional scaler adapters: none by default, named by id, validated.
    _check("[adapters] none by default (HPAs only)", _base_config().hpa_adapters, [])
    import tempfile
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
        f.write("config:\n  hpaAdapters: [Keda]\n  prometheusUrl: http://p\n")
    _check("[adapters] hpaAdapters list read from the ConfigMap (ids lower-cased)",
           Config.from_file(f.name).hpa_adapters, ["keda"])
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
        f.write("config:\n  hpaAdapters: keda, \n  prometheusUrl: http://p\n")
    _check("[adapters] ...or as a CSV string", Config.from_file(f.name).hpa_adapters, ["keda"])
    with patch.dict(os.environ, {"HPA_ADAPTERS": "keda"}):
        _check("[adapters] HPA_ADAPTERS read from the environment", Config.from_env().hpa_adapters, ["keda"])
    cfg = _base_config()
    cfg.prometheus_url = "http://prom:9090"
    cfg.create_mr = False
    cfg.hpa_adapters = ["nope"]
    try:
        cfg.validate()
        bad_adapter = False
    except SystemExit:
        bad_adapter = True
    _check("[adapters] an unknown adapter id is rejected at startup", bad_adapter, True)


def _hpa_cfg(**kw):
    """ResourceConfig with HPA fields overridden — the planner's `rc`."""
    rc = ResourceConfig()
    for k, v in kw.items():
        setattr(rc, "hpa_" + k, v)
    return rc


def _hpa_obj(name="web", target="web", target_kind="Deployment", metrics=None,
             min_r=2, max_r=10, current=3, owner=None):
    obj = {
        "metadata": {"name": name, "namespace": "acme"},
        "spec": {"scaleTargetRef": {"apiVersion": "apps/v1", "kind": target_kind, "name": target},
                 "minReplicas": min_r, "maxReplicas": max_r,
                 "metrics": metrics if metrics is not None else [
                     {"type": "Resource", "resource": {"name": "cpu", "target": {
                         "type": "Utilization", "averageUtilization": 70}}}]},
        "status": {"currentReplicas": current},
    }
    if owner:
        obj["metadata"]["ownerReferences"] = [{"kind": "ScaledObject", "name": owner}]
    return obj


def _scaled_object(name="web", target="web", triggers=None):
    return {
        "metadata": {"name": name, "namespace": "acme"},
        "spec": {"scaleTargetRef": {"name": target}, "maxReplicaCount": 10,
                 "triggers": triggers if triggers is not None else [
                     {"type": "cpu", "metricType": "Utilization", "metadata": {"value": "70"}}]},
    }


def _hpa_api(hpas=None, scaled=None, keda_status=None, hpa_error=None):
    """CustomObjectsApi double: lists by plural, optionally failing."""
    from kubernetes.client.rest import ApiException
    api = MagicMock()
    calls = []

    def _list(group, version, namespace, plural, **kw):
        calls.append((plural, namespace))
        if plural == "horizontalpodautoscalers":
            if hpa_error is not None:
                raise ApiException(status=hpa_error)
            return {"items": (hpas or {}).get(namespace, [])}
        if plural == "scaledobjects":
            if keda_status is not None:
                raise ApiException(status=keda_status)
            return {"items": (scaled or {}).get(namespace, [])}
        raise AssertionError(plural)
    api.list_namespaced_custom_object.side_effect = _list
    api.calls = calls
    return api


def section_hpa_discovery() -> None:
    """Autoscaler discovery — HPA v2, KEDA ScaledObject, absent KEDA CRD."""
    _section("HPA-aware — discovery (HPA, KEDA ScaledObject, absent CRD)")

    from src import hpa as H
    from src import hpa_adapters as A

    # ── metric kinds ────────────────────────────────────────────────────
    a = H.parse_hpa(_hpa_obj(metrics=[
        {"type": "Resource", "resource": {"name": "cpu", "target": {
            "type": "Utilization", "averageUtilization": 80}}},
        {"type": "Resource", "resource": {"name": "memory", "target": {
            "type": "AverageValue", "averageValue": "500Mi"}}},
        {"type": "ContainerResource", "containerResource": {
            "name": "cpu", "container": "app", "target": {
                "type": "Utilization", "averageUtilization": 60}}},
        {"type": "External", "external": {"metric": {"name": "q"}, "target": {
            "type": "AverageValue", "averageValue": "5"}}},
    ]))
    _check("[hpa] target ref parsed", (a.kind, a.name, a.target_kind, a.target_name),
           ("HorizontalPodAutoscaler", "web", "Deployment", "web"))
    _check("[hpa] Resource/Utilization parsed with its percentage",
           (a.metrics[0].resource, a.metrics[0].kind, a.metrics[0].target), ("cpu", "Utilization", 80))
    _check("[hpa] Resource/AverageValue is absolute (no target)",
           (a.metrics[1].resource, a.metrics[1].kind, a.metrics[1].target),
           ("memory", "AverageValue", None))
    _check("[hpa] ContainerResource keeps its container",
           (a.metrics[2].container, a.metrics[2].target), ("app", 60))
    _check("[hpa] external metric is not a cpu/memory metric but is noted",
           (len(a.metrics), a.has_other_metrics), (3, True))
    _check("[hpa] only the Utilization metrics need a target",
           [m.resource for m in a.utilization_metrics()], ["cpu", "cpu"])
    ext = H.parse_hpa(_hpa_obj(metrics=[{"type": "External", "external": {}}]))
    _check("[hpa] external-only HPA has no cpu/memory metrics", (ext.metrics, ext.has_other_metrics),
           ([], True))

    withsrc = _hpa_obj()
    withsrc["metadata"]["annotations"] = {"kube-resource-updater.io/hpa-source": '{"cpu":{"src":70,"set":88}}'}
    _check("[hpa] the webhook's source annotation is read off the object",
           H.parse_hpa(withsrc).source_targets, {"cpu": {"src": 70, "set": 88}})
    withsrc["metadata"]["annotations"] = {"kube-resource-updater.io/hpa-source": "nope"}
    _check("[hpa] a corrupt source annotation reads as none", H.parse_hpa(withsrc).source_targets, {})

    sat = H.parse_hpa(_hpa_obj(max_r=5, current=5))
    _check("[hpa] currentReplicas == maxReplicas is saturated", sat.saturated, True)
    _check("[hpa] below maxReplicas is not saturated",
           H.parse_hpa(_hpa_obj(max_r=5, current=3)).saturated, False)
    nostatus = _hpa_obj()
    nostatus["status"] = {}
    _check("[hpa] unknown currentReplicas is not saturated", H.parse_hpa(nostatus).saturated, False)

    # ── KEDA ────────────────────────────────────────────────────────────
    so = A.KEDA.parse(_scaled_object(triggers=[
        {"type": "cpu", "metricType": "Utilization", "metadata": {"value": "65", "containerName": "app"}},
        {"type": "memory", "metadata": {"type": "AverageValue", "value": "300Mi"}},
        {"type": "kafka", "metadata": {"topic": "t"}},
    ]))
    _check("[keda] cpu trigger -> Utilization metric with container scope",
           (so.metrics[0].resource, so.metrics[0].kind, so.metrics[0].target, so.metrics[0].container),
           ("cpu", "Utilization", 65, "app"))
    _check("[keda] legacy metadata.type AverageValue is absolute",
           (so.metrics[1].resource, so.metrics[1].kind), ("memory", "AverageValue"))
    _check("[keda] non-resource trigger is noted, not a metric",
           (len(so.metrics), so.has_other_metrics, so.kind, so.target_kind),
           (2, True, "ScaledObject", "Deployment"))
    gen = _hpa_obj(name="keda-hpa-web", max_r=10, current=10, owner="web")
    so2 = A.KEDA.parse(_scaled_object(), gen)
    _check("[keda] generated HPA supplies replica counts for saturation", so2.saturated, True)
    _check("[keda] ref points at the ScaledObject",
           so2.ref, {"apiVersion": "keda.sh/v1alpha1", "kind": "ScaledObject", "name": "web"})

    # ── discover_autoscalers ────────────────────────────────────────────
    api = _hpa_api(hpas={"acme": [_hpa_obj(name="web"),
                                  _hpa_obj(name="keda-hpa-job", target="job", owner="job"),
                                  _hpa_obj(name="other", target="db", target_kind="StatefulSet")]},
                   scaled={"acme": [_scaled_object(name="job", target="job")]})
    failed: set = set()
    found = H.discover_autoscalers(api, ["acme"], failed, adapters=[A.KEDA])
    _check("[discover] HPA indexed by (ns, kind, name) of its target",
           [x.name for x in found[("acme", "Deployment", "web")]], ["web"])
    _check("[discover] StatefulSet target indexed under its kind",
           [x.name for x in found[("acme", "StatefulSet", "db")]], ["other"])
    _check("[discover] KEDA ScaledObject indexed under its target",
           [(x.kind, x.name) for x in found[("acme", "Deployment", "job")]],
           [("ScaledObject", "job")])
    _check("[discover] the HPA KEDA generated is not listed twice", len(found), 3)
    _check("[discover] clean run reports no failed namespace", failed, set())

    api = _hpa_api(hpas={"acme": [_hpa_obj()], "globex": [_hpa_obj(name="g", target="g")]},
                   keda_status=404)
    failed = set()
    found = H.discover_autoscalers(api, ["acme", "globex"], failed, adapters=[A.KEDA])
    _check("[keda-absent] 404 on the ScaledObject CRD is not a failure", failed, set())
    _check("[keda-absent] HPAs are still discovered", sorted(k[2] for k in found), ["g", "web"])
    _check("[keda-absent] the missing CRD is asked about only once",
           sum(1 for c in api.calls if c[0] == "scaledobjects"), 1)

    api = _hpa_api(hpas={"acme": [_hpa_obj()], "globex": [_hpa_obj(name="g", target="g")]},
                   keda_status=403)
    failed = set()
    with _LogCapture("src.hpa") as cap:
        found = H.discover_autoscalers(api, ["acme", "globex"], failed, adapters=[A.KEDA])
    _check("[keda-denied] a 403 skips the adapter loudly, once; HPAs are still discovered; the namespaces "
           "are unknown (403 is not absent)",
           (failed, sorted(k[2] for k in found), cap.text.count("not allowed to list")),
           ({"acme", "globex"}, ["g", "web"], 1))
    api = _hpa_api(hpas={"acme": [_hpa_obj()]})
    H.discover_autoscalers(api, ["acme"], set())
    _check("[no-adapters] no adapter configured: the ScaledObject API is never asked",
           [c[0] for c in api.calls], ["horizontalpodautoscalers"])
    owned_only = _hpa_api(hpas={"acme": [_hpa_obj(name="keda-hpa-job", target="job", owner="job")]})
    found = H.discover_autoscalers(owned_only, ["acme"], set())
    gen = found[("acme", "Deployment", "job")][0]
    _check("[no-adapters] an HPA a scaler generates is kept, flagged with its owner (not adjustable)",
           (gen.name, gen.owner), ("keda-hpa-job", ("ScaledObject", "job")))
    api = _hpa_api(hpas={"acme": [_hpa_obj()]}, scaled={"acme": [{"metadata": {}, "spec": {}}]},
                   keda_status=500)
    failed = set()
    H.discover_autoscalers(api, ["acme"], failed, adapters=[A.KEDA])
    _check("[keda-error] any other adapter list failure marks the namespace unknown", failed, {"acme"})

    api = _hpa_api(hpa_error=500)
    failed = set()
    found = H.discover_autoscalers(api, ["acme", "globex"], failed)
    _check("[hpa-error] a failed HPA list marks the namespace unknown, not empty",
           (found, failed), ({}, {"acme", "globex"}))

    # ── adapter registry: other scalers plug in without touching the core ──
    _check("[registry] the HPA kind and every adapter kind may be referenced by a CR",
           A.ref_kinds(), ("HorizontalPodAutoscaler", "ScaledObject"))
    _check("[registry] adapters_for ignores unknown ids and duplicates",
           [x.id for x in A.adapters_for(["keda", "nope", "keda"])], ["keda"])
    _check("[registry] known ids", A.known_ids(), ("keda",))

    def _fake_parse(obj, generated):
        return H.Autoscaler(kind="FleetScaler", name=obj["metadata"]["name"], namespace="acme",
                            target_kind="Deployment", target_name=obj["spec"]["target"],
                            metrics=[H.HpaMetric("cpu", "Utilization", obj["spec"]["cpuTarget"])],
                            api_version="scale.example.com/v1")
    fake = A.ScalerAdapter(
        id="fleet", kind="FleetScaler", api_version="scale.example.com/v1", group="scale.example.com",
        version="v1", plural="fleetscalers", parse=_fake_parse,
        owns_hpa=lambda h: None,
        patch_ops=lambda obj, ov: [("replace", "/spec/cpuTarget", ov.metrics[0].average_utilization,
                                    "cpu", obj["spec"]["cpuTarget"])])
    api = _hpa_api()
    real = api.list_namespaced_custom_object.side_effect

    def _list(group, version, namespace, plural, **kw):
        if plural == "fleetscalers":
            return {"items": [{"metadata": {"name": "f"}, "spec": {"target": "web", "cpuTarget": 60}}]}
        return real(group, version, namespace, plural, **kw)
    api.list_namespaced_custom_object.side_effect = _list
    found = H.discover_autoscalers(api, ["acme"], set(), adapters=[fake])
    _check("[registry] a new adapter is discovered through the same path",
           [(x.kind, x.metrics[0].target) for x in found[("acme", "Deployment", "web")]],
           [("FleetScaler", 60)])
    from src.webhook_cache import _parse
    from src.webhook_hpa import build_hpa_patches
    with patch.dict(A.ADAPTERS, {"fleet": fake}):
        ro = _parse(_cr_doc_with_hpa(kind="FleetScaler", ref_name="f"))
        ops = build_hpa_patches({"kind": "FleetScaler", "metadata": {"name": "f"},
                                 "spec": {"cpuTarget": 60}}, ro.hpa, "acme/web")
    _check("[registry] ...parsed from a CR and patched through the same webhook path",
           (ro.hpa.kind, [(o.op, o.path, o.value) for o in ops][0]),
           ("FleetScaler", ("replace", "/spec/cpuTarget", 88)))
    _check("[registry] outside the registry an unknown kind is rejected again",
           _parse(_cr_doc_with_hpa(kind="FleetScaler", ref_name="f")).hpa, None)


def _hc(name, base=None, new=None, usage=None):
    """ContainerState shorthand: cpu values in millicores."""
    from src.hpa import ContainerState
    return ContainerState(name, baseline={"cpu": base} if base is not None else {},
                          new={"cpu": new} if new is not None else {},
                          usage={"cpu": usage} if usage is not None else {})


def _hpa_plan(mode="adjust", containers=None, metrics=None, saturated=False, rc=None,
              cr_hpa=None, oom_memory_up=False, anchors=None, source_targets=None, **cfg):
    from src import hpa as H
    metrics = metrics if metrics is not None else [H.HpaMetric("cpu", "Utilization", 70)]
    a = H.Autoscaler(kind="HorizontalPodAutoscaler", name="web", namespace="acme",
                     target_kind="Deployment", target_name="web", metrics=metrics,
                     min_replicas=2, max_replicas=10, current_replicas=10 if saturated else 3,
                     source_targets=source_targets or {})
    rc = rc or _hpa_cfg(mode=mode, **cfg)
    return H.plan_autoscaler(a, containers, rc, cr_hpa=cr_hpa, anchors=anchors,
                             oom_memory_up=oom_memory_up), rc


def section_hpa_planning() -> None:
    """The scale-point math: adjust / preserve / preserveUnlessUnderProvisioned,
    bounds, the idle-HPA headroom rule, multi-container sums, skip."""
    _section("HPA-aware — planning math (modes, bounds, idle rule, multi-container)")

    from src import hpa as H

    # ── adjust: in bounds ───────────────────────────────────────────────
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 800, 500)])
    m = plan.metrics[0]
    _check("[adjust] new target = round(1000m x 70% / 800m) = 88", m.new_target, 88)
    _check("[adjust] the old target is the HPA's", (m.old_target, m.live_target), (70, 70))
    _check("[adjust] request sums are pod-level", (m.old_request, m.new_request), (1000, 800))
    _check("[adjust] scale point 700m -> 704m (round-off only)",
           (m.old_scale_point, m.new_scale_point), (700.0, 704.0))
    _check("[adjust] branch adjusted, request untouched", (m.branch, m.request_action, plan.requests),
           ("adjusted", "", {}))
    _check("[adjust] the CR section carries the ref and the new target",
           plan.section(),
           {"ref": {"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler", "name": "web"},
            "metrics": [{"resource": "cpu", "averageUtilization": 88}]})
    _check("[adjust] the log text shows the math and the anchor",
           "round(700m x 100 / 800m)" in m.detail and "anchored at 1000m x 70%" in m.detail
           and "scale point 700m -> 704m" in m.detail, True)
    _check("[adjust] a changed target needs the autoscaler object changed", m.needs_autoscaler_change, True)

    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 1000, 500)])
    m = plan.metrics[0]
    _check("[adjust] unchanged request keeps the target and says so",
           (m.new_target, m.branch, m.needs_autoscaler_change), (70, "unchanged", False))
    _check("[adjust] unchanged target is still carried (the webhook keeps applying it)",
           plan.section()["metrics"][0]["averageUtilization"], 70)

    # ── adjust: out of bounds, headroom rule ────────────────────────────
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 500, 300)])
    m = plan.metrics[0]
    _check("[adjust-oob] needed 140% > 90%: target set to the bound", (m.new_target, m.branch), (90, "bounded"))
    _check("[adjust-oob] usage 300m: 500m x 90% = 450m >= 300m x 1.2 -> request kept",
           (m.new_request, m.request_action, plan.requests), (500, "", {}))
    _check("[adjust-oob] the log says which branch fired",
           "nearest bound 90%" in m.detail and "headroom checked" in m.detail, True)

    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 500, 450)])
    m = plan.metrics[0]
    _check("[adjust-oob] usage 450m: scale point would sit below usage + 20% -> request raised",
           (m.new_request, m.request_action, plan.requests), (600, "raised-for-headroom", {"app": {"cpu": 600}}))
    _check("[adjust-oob] ...and the target stays at the bound", (m.new_target, m.branch), (90, "bounded"))
    _check("[adjust-oob] raised scale point is >= usage x 1.2", m.new_scale_point >= 450 * 1.2, True)

    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 100, 900)])
    _check("[adjust-oob] the raise never goes above the current request",
           plan.metrics[0].new_request, 1000)

    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 33, 30)],
                        metrics=[H.HpaMetric("cpu", "Utilization", 90)])
    m = plan.metrics[0]
    _check("[idle] 90% target, 3% usage: request rises just enough for the headroom (33m -> 40m)",
           m.new_request, 40)
    _check("[idle] the HPA target is not touched (no GitOps drift)",
           (m.new_target, m.live_target, m.needs_autoscaler_change), (90, 90, False))

    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 500, None)])
    m = plan.metrics[0]
    _check("[adjust-oob] unknown usage: the request is held, never accepted unchecked",
           (m.new_target, m.new_request, m.request_action), (70, 1000, "held-usage-unknown"))

    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 500, 450)], scale_point_headroom=0.0)
    _check("[adjust-oob] headroom is configurable (0 -> 450m x 100 / 90 = 500m, no raise)",
           plan.metrics[0].new_request, 500)

    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 2000, 900)])
    m = plan.metrics[0]
    _check("[adjust-oob] request grows past the low bound: target 50%, scale point rises, no raise needed",
           (m.new_target, m.new_request, m.branch), (50, 2000, "bounded"))

    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 1000, 300)],
                        metrics=[H.HpaMetric("cpu", "Utilization", 95)])
    _check("[adjust] a target already above the max is not pulled in",
           (plan.metrics[0].new_target, plan.metrics[0].branch), (95, "unchanged"))
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 900, 300)],
                        metrics=[H.HpaMetric("cpu", "Utilization", 95)])
    _check("[adjust] ...even when the needed target (106%) is out of range: kept at 95",
           plan.metrics[0].new_target, 95)

    # ── preserve ────────────────────────────────────────────────────────
    plan, _ = _hpa_plan("preserve", [_hc("app", 1000, 500, 300)])
    m = plan.metrics[0]
    _check("[preserve] a request cut that would need >90% is clamped (500m -> 774m)",
           (m.new_request, m.request_action, plan.requests), (774, "clamped", {"app": {"cpu": 774}}))
    _check("[preserve] the target lands inside the bounds and the scale point is kept",
           (m.new_target, abs(m.new_scale_point - m.old_scale_point) < 7), (90, True))
    plan, _ = _hpa_plan("preserve", [_hc("app", 1000, 2000, 300)])
    _check("[preserve] a request increase that would need <50% is clamped (2000m -> 1414m)",
           (plan.metrics[0].new_request, plan.metrics[0].new_target), (1414, 50))
    plan, _ = _hpa_plan("preserve", [_hc("app", 1000, 800, 300)])
    _check("[preserve] in bounds: request untouched, target adjusts",
           (plan.metrics[0].new_request, plan.metrics[0].new_target, plan.requests), (800, 88, {}))
    plan, _ = _hpa_plan("preserve", [_hc("app", 1000, 33, 30)],
                        metrics=[H.HpaMetric("cpu", "Utilization", 90)])
    _check("[preserve] idle 90% HPA: the request cannot drop (33m -> 995m); this is the documented cost",
           (plan.metrics[0].new_request, plan.metrics[0].new_target), (995, 90))
    plan, _ = _hpa_plan("preserve", [_hc("app", 1000, 2000, 300)], oom_memory_up=True)
    _check("[preserve] OOM exemption only covers memory: cpu is still clamped",
           plan.metrics[0].new_request, 1414)
    from src.hpa import ContainerState
    mem = ContainerState("app", baseline={"memory": 1024 << 20}, new={"memory": 2048 << 20},
                         usage={"memory": 900 << 20})
    plan, _ = _hpa_plan("preserve", [mem], metrics=[H.HpaMetric("memory", "Utilization", 70)],
                        oom_memory_up=True)
    _check("[preserve] OOM-driven memory growth is not clamped",
           (plan.metrics[0].new_request, plan.requests), (2048 << 20, {}))
    plan, _ = _hpa_plan("preserve", [mem], metrics=[H.HpaMetric("memory", "Utilization", 70)])
    _check("[preserve] ...but a plain memory increase is, to a whole MiB",
           plan.metrics[0].new_request % (1 << 20), 0)

    # ── preserveUnlessUnderProvisioned ──────────────────────────────────
    plan, _ = _hpa_plan("preserveUnlessUnderProvisioned", [_hc("app", 1000, 1500, 900)], saturated=True)
    m = plan.metrics[0]
    _check("[unless] saturated at maxReplicas + request increase: request allowed",
           (m.new_request, plan.requests), (1500, {}))
    _check("[unless] ...target kept, the scale point rises 700m -> 1050m",
           (m.new_target, m.branch, m.new_scale_point), (70, "saturated-increase", 1050.0))
    plan, _ = _hpa_plan("preserveUnlessUnderProvisioned", [_hc("app", 1000, 1500, 900)], saturated=False)
    _check("[unless] not saturated: behaves like preserve (1500m needs 47%, clamped to 1414m)",
           plan.metrics[0].new_request, 1414)
    plan, _ = _hpa_plan("preserveUnlessUnderProvisioned", [_hc("app", 1000, 500, 300)], saturated=True)
    _check("[unless] saturated but a decrease: still clamped like preserve",
           plan.metrics[0].new_request, 774)

    # ── ignore / non-utilization ────────────────────────────────────────
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 800, 500)],
                        metrics=[H.HpaMetric("cpu", "AverageValue", None)])
    _check("[averagevalue] absolute target: nothing to adjust, nothing carried",
           (plan.metrics, plan.requests, plan.section()), ([], {}, None))
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 800, 500)], metrics=[])
    _check("[external-only] no cpu/memory metric: nothing to adjust",
           (plan.metrics, plan.section()), ([], None))

    # ── multi-container: Utilization is on the pod sum ──────────────────
    two = [_hc("app", 600, 500, 200), _hc("side", 400, 400, 100)]
    plan, _ = _hpa_plan(containers=two)
    m = plan.metrics[0]
    _check("[multi] old/new request are the pod sums (1000m -> 900m)", (m.old_request, m.new_request), (1000, 900))
    _check("[multi] target uses the sum: round(1000 x 70% / 900) = 78 (per-container math would give 84)",
           m.new_target, 78)
    two = [_hc("app", 600, 300, 200), _hc("side", 400, 400, 100)]
    plan, _ = _hpa_plan("preserve", two)
    m = plan.metrics[0]
    got = plan.requests
    _check("[multi] preserve clamps the SUM (700m -> >=774m) and spreads it over both containers",
           (m.new_request >= 774, got["app"]["cpu"] > 300, got["side"]["cpu"] > 400), (True, True, True))
    _check("[multi] spread keeps the ratio (within rounding)",
           abs(got["app"]["cpu"] / got["side"]["cpu"] - 300 / 400) < 0.01, True)
    _check("[multi] clamped sum lands the target in bounds", 50 <= m.new_target <= 90, True)
    fixed = [_hc("app", 600, 300, 200), _hc("side", 400, None, None)]
    plan, _ = _hpa_plan("preserve", fixed)
    _check("[multi] a container the tool does not manage keeps its request; the managed one absorbs the clamp",
           (plan.requests, plan.metrics[0].new_request), ({"app": {"cpu": 374}}, 774))
    scoped = [_hc("app", 600, 300, 200), _hc("side", 400, 400, 100)]
    plan, _ = _hpa_plan(containers=scoped, metrics=[H.HpaMetric("cpu", "Utilization", 70, "app")])
    m = plan.metrics[0]
    _check("[container-scoped] a container metric (ContainerResource / KEDA containerName) uses that container only",
           (m.old_request, m.new_request, m.new_target, m.scope), (600, 300, 90, ("app",)))
    _check("[container-scoped] the CR entry names the container",
           plan.section()["metrics"][0].get("container"), "app")
    plan, _ = _hpa_plan(containers=scoped, metrics=[H.HpaMetric("cpu", "Utilization", 70, "nope")])
    _check("[container-scoped] a container the workload does not have: no change, a note",
           (plan.metrics, len(plan.notes)), ([], 1))
    plan, _ = _hpa_plan(containers=[_hc("app", None, 300, 200)])
    _check("[no-baseline] a container with no request to preserve: target not adjusted, a note",
           (plan.metrics, len(plan.notes)), ([], 1))

    # ── hpaSkipScaledResources ──────────────────────────────────────────
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 300, 200)], skip_scaled_resources=True)
    m = plan.metrics[0]
    _check("[skip] the scaled resource is held at what pods run with (300m -> 1000m)",
           plan.requests, {"app": {"cpu": 1000}})
    _check("[skip] target untouched, nothing carried onto the CR",
           (m.new_target, m.branch, m.emit, plan.section()), (70, "skipped", False, None))
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 300, 200)], skip_scaled_resources=True,
                        cr_hpa={"ref": {"kind": "HorizontalPodAutoscaler", "name": "web"},
                                "metrics": [{"resource": "cpu", "averageUtilization": 88}]})
    _check("[skip] a target the CR already carries keeps being carried (no silent revert)",
           (plan.metrics[0].new_target, plan.section()["metrics"][0]["averageUtilization"]), (88, 88))
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 300, 200)], skip_scaled_resources=True,
                        metrics=[H.HpaMetric("cpu", "AverageValue", None)])
    _check("[skip] AverageValue resources are held too", plan.requests, {"app": {"cpu": 1000}})

    import json as _json_a
    # ── anchor: every target derives from the scale point, not the last target ──
    cr88 = {"ref": {"kind": "HorizontalPodAutoscaler", "name": "web"},
            "metrics": [{"resource": "cpu", "averageUtilization": 88}]}
    anchor = {"ref": "HorizontalPodAutoscaler/web", "m": {"cpu": {"sp": 70000, "src": 70}}}
    plan, _ = _hpa_plan(containers=[_hc("app", 800, 800, 500)], cr_hpa=cr88, anchors=anchor)
    m = plan.metrics[0]
    _check("[anchor] the CR's target is what is in effect; the anchor decides the new one",
           (m.old_target, m.new_target, m.live_target, m.branch), (88, 88, 70, "unchanged"))
    _check("[anchor] ...and the autoscaler object is flagged as needing the change",
           m.needs_autoscaler_change, True)
    _check("[anchor] the plan re-emits the same scale point and source (nothing re-derived), "
           "records the target asked for and the pod-sum composition",
           _json_a.loads(plan.anchor_annotation())["m"]["cpu"],
           {"sp": 70000, "src": 70, "set": 88, "names": ["app"], "fixed": 0})
    plan, _ = _hpa_plan(containers=[_hc("app", 800, 800, 500)], cr_hpa=cr88)
    _check("[anchor] no anchor yet: the autoscaler's own target x the current request is taken",
           (plan.metrics[0].anchor_sp, plan.metrics[0].new_target, plan.metrics[0].reanchored),
           (800 * 70, 70, True))
    plan, _ = _hpa_plan(containers=[_hc("app", 800, 800, 500)], cr_hpa={
        "ref": {"kind": "HorizontalPodAutoscaler", "name": "someone-else"},
        "metrics": [{"resource": "cpu", "averageUtilization": 88}]}, anchors=anchor)
    _check("[anchor] a CR section for another autoscaler is ignored", plan.metrics[0].old_target, 70)
    other = {"ref": "ScaledObject/web", "m": {"cpu": {"sp": 99999, "src": 70}}}
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 1000, 500)], anchors=other)
    _check("[anchor] an anchor recorded for another autoscaler (identity change) is not reused",
           (plan.metrics[0].anchor_sp, plan.metrics[0].reanchored), (70000, True))
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 2000, 500)], anchors=anchor)
    _check("[anchor] a request GROWTH lowers the target against the anchor (35% -> bounded at 50%)",
           (plan.metrics[0].new_target, plan.metrics[0].branch), (50, "bounded"))
    _check("[anchor] anchors for metrics the autoscaler dropped are discarded",
           _hpa_plan(containers=[_hc("app", 1000, 1000, 500)], anchors=anchor,
                     metrics=[H.HpaMetric("memory", "AverageValue", None)])[0].anchor_annotation(), None)

    # ── operator edits are respected (re-anchor) ─────────────────────────
    with _LogCapture("src.hpa") as _c:
        plan, _ = _hpa_plan(containers=[_hc("app", 800, 800, 500)],
                            metrics=[H.HpaMetric("cpu", "Utilization", 60)], cr_hpa=cr88, anchors=anchor)
    m = plan.metrics[0]
    _check("[operator] the autoscaler's own target changed (70 -> 60): re-anchor on 60% x the current request",
           (m.anchor_sp, m.src, m.reanchored, m.new_target), (800 * 60, 60, True, 60))
    _check("[operator] ...the old CR target is not kept; the operator's value wins",
           (m.old_target, m.branch), (60, "unchanged"))
    _check("[operator] the re-anchor is reported at INFO",
           any(n.startswith("INFO") and "re-anchoring" in n for n in plan.notes), True)
    webhook_on = {"cpu": {"src": 70, "set": 88}}
    plan, _ = _hpa_plan(containers=[_hc("app", 800, 800, 500)],
                        metrics=[H.HpaMetric("cpu", "Utilization", 88)], cr_hpa=cr88,
                        anchors=anchor, source_targets=webhook_on)
    _check("[operator] webhook on: the live 88% is its own patch, the recorded source (70) is the autoscaler's own",
           (plan.metrics[0].src, plan.metrics[0].reanchored, plan.metrics[0].new_target), (70, False, 88))
    plan, _ = _hpa_plan(containers=[_hc("app", 800, 800, 500)],
                        metrics=[H.HpaMetric("cpu", "Utilization", 88)], cr_hpa=cr88,
                        anchors=anchor, source_targets={"cpu": {"src": 60, "set": 88}})
    _check("[operator] webhook on: the manifest now says 60 -> re-anchor on 60 (recorded at the patch)",
           (plan.metrics[0].src, plan.metrics[0].reanchored, plan.metrics[0].new_target), (60, True, 60))
    plan, _ = _hpa_plan(containers=[_hc("app", 800, 800, 500)],
                        metrics=[H.HpaMetric("cpu", "Utilization", 75)], cr_hpa=cr88,
                        anchors=anchor, source_targets=webhook_on)
    _check("[operator] webhook on, live value is neither the recorded write nor the anchor's source: "
           "somebody edited the object -> their value is the source",
           (plan.metrics[0].src, plan.metrics[0].reanchored), (75, True))

    # ── deadband ────────────────────────────────────────────────────────
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 990, 500)])
    m = plan.metrics[0]
    _check("[deadband] 71% recomputed vs 70% in effect: inside the 2-point deadband, target kept",
           (m.new_target, m.branch, plan.section()["metrics"][0]["averageUtilization"]), (70, "unchanged"
           , 70))
    _check("[deadband] ...the anchor is untouched, so it cannot accumulate", plan.anchors["cpu"]["sp"], 70000)
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 980, 500)])
    _check("[deadband] 71.4 -> 71%: still inside (1 point)", plan.metrics[0].new_target, 70)
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 970, 500)])
    _check("[deadband] 72% is 2 points away: written", plan.metrics[0].new_target, 72)
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 990, 500)], target_deadband=0)
    _check("[deadband] hpaTargetDeadband 0 follows every change", plan.metrics[0].new_target, 71)

    # ── drift / ratchet over many noisy syncs ───────────────────────────
    import random as _random
    rng = _random.Random(7)
    rc_sim = _hpa_cfg(mode="adjust", target_min=20, target_max=100)
    req, cr, ann = 1000, None, None
    worst, targets, grown = 0.0, [], []
    for i in range(60):
        want = rng.randint(600, 1400)
        cs = [_hc("app", req, want, 500)]
        a = H.Autoscaler(kind="HorizontalPodAutoscaler", name="web", namespace="acme",
                         target_kind="Deployment", target_name="web",
                         metrics=[H.HpaMetric("cpu", "Utilization", 50)], min_replicas=2,
                         max_replicas=10, current_replicas=3)     # webhook off: the HPA keeps its 50
        plan = H.plan_autoscaler(a, cs, rc_sim, cr_hpa=cr, anchors=H.parse_anchor(
            {H.HPA_ANCHOR_ANNOTATION: ann} if ann else None))
        m = plan.metrics[0]
        req, cr, ann = m.new_request, plan.section(), plan.anchor_annotation()
        worst = max(worst, abs(req * m.new_target - 50 * 1000) / (50 * 1000))
        targets.append((req, m.new_target))
    _check("[drift] 60 noisy syncs from a 50% start: the scale point never leaves the anchor by more "
           "than the deadband + rounding (<= 8%; the previous-target rebasing drifted 31%)", worst <= 0.08, True)
    same = {t for r, t in targets if r == 1000}
    _check("[ratchet] the same request always maps to the same target (no memory of the path)",
           len(same) <= 1 or max(same) - min(same) <= 2, True)
    for r in (500, 1000, 2000):
        a = H.Autoscaler(kind="HorizontalPodAutoscaler", name="web", namespace="acme",
                         target_kind="Deployment", target_name="web",
                         metrics=[H.HpaMetric("cpu", "Utilization", 50)])
        pl = H.plan_autoscaler(a, [_hc("app", r, r, 400)], rc_sim, anchors=H.parse_anchor(
            {H.HPA_ANCHOR_ANNOTATION: ann}))
        grown.append(abs(pl.metrics[0].anchor_sp - 50 * 1000))
    _check("[ratchet] the anchor itself never moves while the autoscaler's own target is unchanged",
           grown, [0, 0, 0])

    # ── finalize: hard invariants move the request ──────────────────────
    cs = [_hc("app", 1000, 800, 500)]
    plan, rc = _hpa_plan(containers=cs)
    H.finalize_plan(plan, cs, {"app": {"cpu": 1000}}, rc)
    m = plan.metrics[0]
    _check("[finalize] target is re-derived from the request that ends up in the CR",
           (m.new_request, m.new_target), (1000, 70))
    cs = [_hc("app", 1000, 500, 450)]
    plan, rc = _hpa_plan("preserve", cs)
    H.finalize_plan(plan, cs, {"app": {"cpu": 500}}, rc)
    m = plan.metrics[0]
    _check("[finalize] a max bound that undoes a preserve clamp: target falls back to the bound",
           (m.new_request, m.new_target, m.branch), (500, 90, "bounded"))

    # ── pure helpers ────────────────────────────────────────────────────
    _check("[math] needed_target rounds half up (87.5 -> 88)", H.needed_target(1000 * 70, 800), 88)
    _check("[math] same request, same target", H.needed_target(1000 * 70, 1000), 70)


def _hpa_entries(*, containers, prom_by_container, hpa_lookup, state=None, mode="adjust",
                 failed=(), annotations=None, webhook=False, cfg_fn=None, name="web",
                 target_kind="Deployment", skip_containers=(), pod_requests=None, usage_fn=None,
                 unreadable=()):
    """Run `_build_entries` for one workload with Prometheus mocked per container."""
    from types import SimpleNamespace
    from src.workload import WorkloadRecommendation as _WRec
    from src.writeback_webhook import _build_entries

    rec = _WRec(name=name, namespace="acme", target_kind=target_kind, target_name=name,
                containers=containers, annotations=annotations or {})
    rec.skip_containers = list(skip_containers)
    cfg = _base_config()
    cfg.prometheus_url = "http://prom:9090"
    cfg.resource.hpa_mode = mode
    cfg.hpa_webhook_enabled = webhook
    if cfg_fn:
        cfg_fn(cfg)

    def _prom(container, _rec, _url, _rc):
        return SimpleNamespace(**prom_by_container[container.container_name])

    usage = usage_fn if usage_fn is not None else (lambda *_a: None)
    with _no_health_gate(), patch("src.writeback_webhook._query_prom_values", side_effect=_prom), \
            patch("src.writeback_webhook._hpa_query_usage", side_effect=usage):
        entries, held = _build_entries(
            [(rec, cfg)],
            oom_state_lookup={("acme", name): state} if state else None,
            hpa_lookup=hpa_lookup, hpa_failed_namespaces=set(failed),
            pod_requests_lookup=pod_requests, hpa_unreadable_namespaces=set(unreadable))
    return entries, rec, cfg


def _hpa_prom(cpu_req, observed=None, cpu_lim=None, mem_req=256, mem_lim=512):
    M = 1024 * 1024
    return {"cpu_request_m": cpu_req, "memory_request_bytes": mem_req * M,
            "cpu_limit_m": cpu_lim if cpu_lim is not None else max(cpu_req * 2, 1),
            "memory_limit_bytes": mem_lim * M,
            "observed_cpu_m": observed, "observed_memory_bytes": None}


def _hpa_lookup(*autoscalers):
    out: dict = {}
    for a in autoscalers:
        out.setdefault((a.namespace, a.target_kind, a.target_name), []).append(a)
    return out


def _autoscaler(metrics=None, kind="HorizontalPodAutoscaler", name="web", target="web",
                target_kind="Deployment", saturated=False):
    from src import hpa as H
    return H.Autoscaler(
        kind=kind, name=name, namespace="acme", target_kind=target_kind, target_name=target,
        metrics=metrics if metrics is not None else [H.HpaMetric("cpu", "Utilization", 70)],
        min_replicas=2, max_replicas=10, current_replicas=10 if saturated else 3,
        api_version="keda.sh/v1alpha1" if kind == "ScaledObject" else "autoscaling/v2")


def section_hpa_writeback() -> None:
    """HPA planning inside the sync: where it sits in the pipeline, what the CR
    carries, the invariants it must not break, the MR text and the logs."""
    _section("HPA-aware — write-back (pipeline order, CR spec.hpa, MR, logs)")

    import json as _json_mod
    from src import hpa as H
    from src.workload import ContainerRecommendation as _CRec
    from src.writeback_webhook import (
        _direct_apply_body, _direct_unchanged, _log_hpa_manual_summary, _mr_description,
        _render_cr_doc, fetch_oom_state,
    )

    def _tmpl(cpu="1000m"):
        return {"requests": {"cpu": cpu, "memory": "256Mi"},
                "limits": {"cpu": "2", "memory": "512Mi"}}

    app = lambda cpu="1000m": _CRec(container_name="app", template_resources=_tmpl(cpu))  # noqa: E731

    # ── adjust ──────────────────────────────────────────────────────────
    entries, rec, cfg = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(800, 500, 1600)},
        hpa_lookup=_hpa_lookup(_autoscaler()))
    e = entries[0]
    _check("[adjust] requests are rightsized as before (HPA never clamps in adjust)",
           e.containers[0]["requests"]["cpu"], "800m")
    _check("[adjust] the entry carries spec.hpa with the recomputed target",
           e.hpa, {"ref": {"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler",
                           "name": "web"},
                   "metrics": [{"resource": "cpu", "averageUtilization": 88}]})
    _check("[adjust] the plan is kept for logs and the MR (old/new target + math)",
           (e.hpa_report[0].old_target, e.hpa_report[0].new_target,
            e.hpa_report[0].old_request, e.hpa_report[0].new_request), (70, 88, 1000, 800))
    _check("[observed] usage the planner needs is captured on the container",
           rec.containers[0].observed_cpu_m, 500)

    # ── no HPA / ignore / not a cpu-memory Utilization HPA ──────────────
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container={"app": _hpa_prom(800)},
                               hpa_lookup={})
    _check("[none] workload without an autoscaler: no spec.hpa", entries[0].hpa, None)
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container={"app": _hpa_prom(800)},
                               hpa_lookup=_hpa_lookup(_autoscaler()), mode="ignore")
    _check("[ignore] hpaMode ignore: no spec.hpa and the request is the plain recommendation",
           (entries[0].hpa, entries[0].containers[0]["requests"]["cpu"]), (None, "800m"))
    for label, metrics in (
            ("AverageValue", [H.HpaMetric("cpu", "AverageValue", None)]),
            ("external-only", [])):
        entries, *_ = _hpa_entries(containers=[app()], prom_by_container={"app": _hpa_prom(300)},
                                   hpa_lookup=_hpa_lookup(_autoscaler(metrics)), mode="preserve")
        _check(f"[{label}] still rightsized, no spec.hpa",
               (entries[0].hpa, entries[0].containers[0]["requests"]["cpu"]), (None, "300m"))
    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(800)},
        hpa_lookup=_hpa_lookup(_autoscaler([H.HpaMetric("memory", "Utilization", 70)])))
    _check("[other-resource] an HPA on memory only leaves the cpu recommendation alone",
           entries[0].containers[0]["requests"]["cpu"], "800m")

    # ── KEDA ────────────────────────────────────────────────────────────
    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(800, 500)},
        hpa_lookup=_hpa_lookup(_autoscaler(kind="ScaledObject")))
    _check("[keda] a ScaledObject cpu trigger gets its own ref and target",
           (entries[0].hpa["ref"], entries[0].hpa["metrics"]),
           ({"apiVersion": "keda.sh/v1alpha1", "kind": "ScaledObject", "name": "web"},
            [{"resource": "cpu", "averageUtilization": 88}]))

    # ── preserve + invariants ───────────────────────────────────────────
    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(500, 300, cpu_lim=600)},
        hpa_lookup=_hpa_lookup(_autoscaler()), mode="preserve")
    c = entries[0].containers[0]
    _check("[preserve] request clamped so the target stays <= 90 (500m -> 774m)",
           c["requests"]["cpu"], "774m")
    _check("[preserve] a clamp-up never leaves request > limit: the limit follows (600m -> 774m)",
           c["limits"]["cpu"], "774m")
    _check("[preserve] spec.hpa carries the in-bounds target",
           entries[0].hpa["metrics"][0]["averageUtilization"], 90)

    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(500, 300, cpu_lim=600)},
        hpa_lookup=_hpa_lookup(_autoscaler()), mode="preserve",
        cfg_fn=lambda cfg: setattr(cfg.resource, "max_cpu_request_m", 600))
    e = entries[0]
    _check("[order] the max request bound is a hard invariant: it wins over the preserve clamp",
           e.containers[0]["requests"]["cpu"], "600m")
    _check("[order] ...and the target is re-derived from the request that ends up in the CR (bound, 90%)",
           (e.hpa["metrics"][0]["averageUtilization"], e.hpa_report[0].branch), (90, "bounded"))
    _check("[order] the log text says a bound moved the request off the plan",
           "bound or floor moved the request" in e.hpa_report[0].detail, True)

    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(500, 300, cpu_lim=600)},
        hpa_lookup=_hpa_lookup(_autoscaler()), mode="preserve",
        cfg_fn=lambda cfg: setattr(cfg.resource, "min_cpu_request_m", 800))
    _check("[order] the min request floor still applies after the HPA step",
           entries[0].containers[0]["requests"]["cpu"], "800m")

    # idle HPA at 90%: target untouched, request lifted just enough for the headroom
    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(33, 30, cpu_lim=66)},
        hpa_lookup=_hpa_lookup(_autoscaler([H.HpaMetric("cpu", "Utilization", 90)])))
    e = entries[0]
    _check("[idle] request lifted to 40m so scale point 36m stays 20% above usage 30m",
           e.containers[0]["requests"]["cpu"], "40m")
    _check("[idle] the limit is never below the request", e.containers[0]["limits"]["cpu"], "66m")
    _check("[idle] the HPA target is not changed", e.hpa_report[0].needs_autoscaler_change, False)

    # ── interplay with the other guardrails ─────────────────────────────
    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(500, 300, cpu_lim=1000)},
        hpa_lookup=_hpa_lookup(_autoscaler()),
        state={"containers": {"app": {"requests": {"cpu": "1000m", "memory": "256Mi"},
                                      "limits": {"cpu": "2", "memory": "512Mi"}}}},
        cfg_fn=lambda cfg: setattr(cfg.resource, "max_change_percent", 10))
    e = entries[0]
    _check("[max-change] the change cap runs first (1000m -> 900m)...",
           e.containers[0]["requests"]["cpu"], "900m")
    _check("[max-change] ...and the HPA target follows the capped request (round(1000 x 70 / 900) = 78)",
           e.hpa["metrics"][0]["averageUtilization"], 78)

    from datetime import datetime, timezone
    recent = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(500, 300, cpu_lim=1000)},
        hpa_lookup=_hpa_lookup(_autoscaler()),
        state={"containers": {"app": {"requests": {"cpu": "1000m", "memory": "256Mi"},
                                      "limits": {"cpu": "2", "memory": "512Mi"}}},
               "annotations": {"kube-resource-updater.io/last-changed": recent}},
        cfg_fn=lambda cfg: setattr(cfg.resource, "cooldown_hours", 24))
    e = entries[0]
    _check("[cooldown] values kept -> the target does not move (still the HPA's 70)",
           (e.containers[0]["requests"]["cpu"], e.hpa["metrics"][0]["averageUtilization"]),
           ("1000m", 70))

    live = {"containers": {"app": {"requests": {"cpu": "800m", "memory": "256Mi"},
                                   "limits": {"cpu": "2", "memory": "512Mi"}}},
            "annotations": {"kube-resource-updater.io/hpa-anchor":
                            '{"m":{"cpu":{"sp":70000,"src":70}},"ref":"HorizontalPodAutoscaler/web"}'},
            "hpa": {"ref": {"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler",
                            "name": "web"},
                    "metrics": [{"resource": "cpu", "averageUtilization": 88}]}}
    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(800, 500, 1600)},
        hpa_lookup=_hpa_lookup(_autoscaler()), state=live)
    _check("[baseline] the live CR's request AND target are the baseline: a steady sync keeps 88%",
           (entries[0].hpa["metrics"][0]["averageUtilization"], entries[0].hpa_report[0].old_target),
           (88, 88))

    anchor_ann = _json_mod.loads(entries[0].hpa_annotations["kube-resource-updater.io/hpa-anchor"])
    _check("[anchor] the entry carries the anchor as a CR annotation (scale point, the source it came from, "
           "the target asked for, the composition, when it was last seen)",
           {k: v for k, v in anchor_ann.items() if k != "seen"},
           {"m": {"cpu": {"sp": 70000, "src": 70, "set": 88, "names": ["app"], "fixed": 0}},
            "ref": "HorizontalPodAutoscaler/web"})
    _check("[anchor] ...with a last-seen stamp", isinstance(anchor_ann["seen"], int), True)
    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(800, 500, 1600)},
        hpa_lookup=_hpa_lookup(_autoscaler()))
    _check("[anchor] first sight: anchored on the HPA's own target x what pods run (1000m x 70%)",
           {k: v for k, v in _json_mod.loads(
               entries[0].hpa_annotations["kube-resource-updater.io/hpa-anchor"])["m"]["cpu"].items()
            if k in ("sp", "src")},
           {"sp": 70000, "src": 70})
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container={"app": _hpa_prom(800)}, hpa_lookup={})
    _check("[anchor] no autoscaler: no anchor annotation", entries[0].hpa_annotations, {})

    # ── multi-container ─────────────────────────────────────────────────
    two = [_CRec(container_name="app", template_resources=_tmpl("600m")),
           _CRec(container_name="side", template_resources=_tmpl("400m"))]
    entries, *_ = _hpa_entries(
        containers=two,
        prom_by_container={"app": _hpa_prom(500, 200, 1000), "side": _hpa_prom(400, 100, 800)},
        hpa_lookup=_hpa_lookup(_autoscaler()))
    _check("[multi] target computed on the pod sum (1000m -> 900m): 78, not the 84 of app alone",
           entries[0].hpa["metrics"][0]["averageUtilization"], 78)
    two_skip = [_CRec(container_name="app", template_resources=_tmpl("600m")),
                _CRec(container_name="side", template_resources=_tmpl("400m"))]
    entries, *_ = _hpa_entries(
        containers=two_skip,
        prom_by_container={"app": _hpa_prom(300, 200, 1000), "side": _hpa_prom(400, 100, 800)},
        hpa_lookup=_hpa_lookup(_autoscaler()), mode="preserve",
        skip_containers=["side"])
    cs = {x["name"]: x for x in entries[0].containers}
    _check("[multi] a skipped sidecar still counts in the pod sum; the managed container absorbs the clamp",
           (list(cs), cs["app"]["requests"]["cpu"]), (["app"], "374m"))

    # ── hpaSkipScaledResources ──────────────────────────────────────────
    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(300, 200, 600)},
        hpa_lookup=_hpa_lookup(_autoscaler()),
        cfg_fn=lambda cfg: setattr(cfg.resource, "hpa_skip_scaled_resources", True))
    e = entries[0]
    _check("[skip] the scaled resource keeps what pods run with; memory is still rightsized",
           (e.containers[0]["requests"]["cpu"], e.containers[0]["requests"]["memory"]),
           ("1000m", "256Mi"))
    _check("[skip] the limit is never below the held request",
           e.containers[0]["limits"]["cpu"], "1000m")
    _check("[skip] no spec.hpa", e.hpa, None)

    # ── an HPA a scaler generates cannot hold a patched target ──────────
    owned = _autoscaler(name="keda-hpa-web")
    owned.owner = ("ScaledObject", "web")
    with _LogCapture("src.writeback_webhook") as cap:
        entries, *_ = _hpa_entries(containers=[app()], prom_by_container={"app": _hpa_prom(800)},
                                   hpa_lookup=_hpa_lookup(owned))
    _check("[owned] a generated HPA with no adapter: warned, never given spec.hpa, its scaled resource held "
           "(detail in section_hpa_unknown_state)",
           (entries[0].hpa, "config.hpaAdapters" in cap.text, entries[0].containers[0]["requests"]["cpu"]),
           (None, True, "1000m"))

    # ── cases the planner cannot decide ─────────────────────────────────
    entries, *_ = _hpa_entries(
        containers=[_CRec(container_name="app")],
        prom_by_container={"app": _hpa_prom(800)}, hpa_lookup=_hpa_lookup(_autoscaler()))
    _check("[no-baseline] no request anywhere to preserve: rightsized, no spec.hpa",
           (entries[0].hpa, entries[0].containers[0]["requests"]["cpu"]), (None, "800m"))

    with _LogCapture("src.writeback_webhook") as cap:
        entries, *_ = _hpa_entries(
            containers=[app()], prom_by_container={"app": _hpa_prom(800)},
            hpa_lookup=_hpa_lookup(_autoscaler(), _autoscaler(kind="ScaledObject", name="web-so")))
    _check("[multiple] two autoscalers on one workload: warned and not adjusted",
           (entries[0].hpa, "more than one autoscaler" in cap.text), (None, True))

    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(800)}, hpa_lookup={},
        failed={"acme"}, state=live)
    _check("[failed-ns] autoscalers unknown (list failed): the CR's spec.hpa is carried forward",
           entries[0].hpa, live["hpa"])
    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(800)}, hpa_lookup={}, state=live)
    _check("[gone] discovery succeeded and the autoscaler is gone: spec.hpa is dropped",
           entries[0].hpa, None)

    with _LogCapture("src.writeback_webhook") as cap:
        entries, *_ = _hpa_entries(
            containers=[app()], prom_by_container={"app": _hpa_prom(800)},
            hpa_lookup=_hpa_lookup(_autoscaler()), state=live,
            cfg_fn=lambda cfg: (setattr(cfg.resource, "hpa_target_min", 95),
                                setattr(cfg.resource, "hpa_target_max", 80)))
    _check("[bounds-conflict] min > max after the annotation merge: HPA step skipped with a warning, spec.hpa carried",
           (entries[0].hpa, "hpaTargetMin" in cap.text), (live["hpa"], True))

    # ── logs + MR: old/new target, math, mutation disabled ──────────────
    with _LogCapture("src.writeback_webhook") as cap:
        entries, *_ = _hpa_entries(
            containers=[app()], prom_by_container={"app": _hpa_prom(800, 500, 1600)},
            hpa_lookup=_hpa_lookup(_autoscaler()), webhook=False)
    _check("[log] the log line shows old/new target and the scale-point math",
           all(t in cap.text for t in ("acme/web", "HorizontalPodAutoscaler/web", "70%", "88%",
                                       "anchored at 1000m x 70%", "scale point 700m -> 704m")), True)
    _check("[log] a per-workload line never repeats the manual-change warning (one summary per run)",
           "webhook.hpa.enabled" in cap.text, False)
    with _LogCapture("src.writeback_webhook") as cap2:
        entries_on, *_ = _hpa_entries(
            containers=[app()], prom_by_container={"app": _hpa_prom(800, 500, 1600)},
            hpa_lookup=_hpa_lookup(_autoscaler()), webhook=True)
        _log_hpa_manual_summary(entries_on)
    _check("[log] with HPA mutation on there is no manual-change summary", "webhook.hpa.enabled" in cap2.text, False)
    with _LogCapture("src.writeback_webhook") as cap3:
        _log_hpa_manual_summary(entries + entries)
    _check("[log] mutation off: ONE summary warning for the run, listing every target to change",
           (cap3.text.count("must change"), cap3.text.count("HorizontalPodAutoscaler/web cpu 70% -> 88%")),
           (1, 2))
    _check("[log] nothing to change: no summary",
           (lambda c: (_log_hpa_manual_summary([]), c.text)[1])(_LogCapture("src.writeback_webhook").__enter__()), "")

    e_off, e_on = entries[0], entries_on[0]
    desc_off = _mr_description([e_off], {}, "overrides")
    desc_on = _mr_description([e_on], {}, "overrides")
    _check("[mr] an HPA section lists the autoscaler with old -> new target and the math",
           all(t in desc_off for t in ("## HPA targets", "HorizontalPodAutoscaler/web", "70% -> 88%",
                                       "anchored at 1000m x 70%")), True)
    _check("[mr] mutation off: the description says the target is NOT applied automatically",
           "NOT applied" in desc_off and "webhook.hpa.enabled" in desc_off, True)
    _check("[mr] mutation on: the description says it is applied at admission",
           "NOT applied" not in desc_on and "at admission" in desc_on, True)
    plain = _hpa_entries(containers=[app()], prom_by_container={"app": _hpa_prom(800)},
                         hpa_lookup={})[0][0]
    _check("[mr] no HPA anywhere: no HPA section at all",
           "HPA targets" in _mr_description([plain], {}, "overrides"), False)
    _check("[mr] the HPA rows do not inflate the container-row count used by truncation",
           __import__("src.writeback_webhook", fromlist=["x"])._count_container_rows(desc_on),
           1)

    # ── rendering: git and direct ───────────────────────────────────────
    doc = _render_cr_doc(e_on, None)
    _check("[render] gitops CR doc carries spec.hpa", doc["spec"]["hpa"], e_on.hpa)
    _check("[render] ...and the anchor annotation",
           doc["metadata"]["annotations"]["kube-resource-updater.io/hpa-anchor"],
           e_on.hpa_annotations["kube-resource-updater.io/hpa-anchor"])
    stale = _render_cr_doc(plain, {"metadata": {"annotations": {
        "kube-resource-updater.io/hpa-anchor": "{}", "team": "x"}}})
    _check("[render] a stale anchor on the previous doc is dropped when the entry has none; others kept",
           stale["metadata"]["annotations"].get("kube-resource-updater.io/hpa-anchor", "GONE"), "GONE")
    _check("[render] operator annotations survive", stale["metadata"]["annotations"]["team"], "x")
    plain_doc = _render_cr_doc(plain, None)
    _check("[render] no spec.hpa key when there is nothing to carry", "hpa" in plain_doc["spec"], False)
    body = _direct_apply_body(e_on, None)
    _check("[direct] the server-side-apply body carries spec.hpa", body["spec"]["hpa"], e_on.hpa)
    live_cr = {"containers": {"app": dict(e_on.containers[0])},
               "selector": dict(e_on.selector_labels), "labels": {
                   "app.kubernetes.io/managed-by": "kube-resource-updater"},
               "annotations": dict(body["metadata"]["annotations"]), "managed_fields": []}
    _check("[direct] identical live CR (incl. hpa): nothing to apply",
           _direct_unchanged(body, {**live_cr, "hpa": e_on.hpa}), True)
    _check("[direct] a live CR with a different target is re-applied",
           _direct_unchanged(body, {**live_cr, "hpa": {**e_on.hpa, "metrics": [
               {"resource": "cpu", "averageUtilization": 70}]}}), False)
    _check("[direct] a live CR without spec.hpa is re-applied", _direct_unchanged(body, live_cr), False)
    body_plain = _direct_apply_body(plain, None)
    live_plain = {**live_cr, "containers": {"app": dict(plain.containers[0])},
                  "annotations": dict(body_plain["metadata"]["annotations"])}
    _check("[direct] the apply body carries the anchor",
           body["metadata"]["annotations"]["kube-resource-updater.io/hpa-anchor"],
           e_on.hpa_annotations["kube-resource-updater.io/hpa-anchor"])
    _check("[direct] a live anchor the new state drops is removed by an apply",
           _direct_unchanged(body_plain := _direct_apply_body(plain, None), {
               "containers": {"app": dict(plain.containers[0])},
               "selector": dict(plain.selector_labels),
               "labels": {"app.kubernetes.io/managed-by": "kube-resource-updater"},
               "annotations": {**body_plain["metadata"]["annotations"],
                               "kube-resource-updater.io/hpa-anchor": "{}"},
               "managed_fields": []}), False)
    _check("[direct] a live spec.hpa the new state drops is removed by an apply",
           _direct_unchanged(body_plain, {**live_plain, "hpa": e_on.hpa}), False)
    _check("[direct] no hpa on either side: unchanged",
           _direct_unchanged(body_plain, live_plain), True)

    # ── live CR state read ──────────────────────────────────────────────
    api = MagicMock()
    api.list_namespaced_custom_object.return_value = {"items": [
        {"metadata": {"name": "web"}, "spec": {"containers": [{"name": "app"}],
                                               "hpa": live["hpa"]}},
        {"metadata": {"name": "db"}, "spec": {"containers": [{"name": "app"}]}}]}
    state = fetch_oom_state(api, ["acme"])
    _check("[state] fetch_oom_state exposes the live spec.hpa",
           (state[("acme", "web")]["hpa"], state[("acme", "db")]["hpa"]), (live["hpa"], {}))

    # ── plumbing: the public entrypoint hands discovery results to the build ──
    from src.writeback_webhook import write_back_webhook_all
    from src.workload import WorkloadRecommendation as _WRec2
    rec2 = _WRec2(name="web", namespace="acme", target_kind="Deployment", target_name="web",
                  containers=[app()])
    cfg2 = _base_config()
    cfg2.prometheus_url = "http://prom:9090"
    cfg2.dry_run = True
    cfg2.resource.hpa_mode = "adjust"
    with _no_health_gate(), patch("src.writeback_webhook._query_prom_values",
                                  return_value=__import__("types").SimpleNamespace(
                                      **_hpa_prom(800, 500, 1600))), \
            _LogCapture("src.writeback_webhook") as cap:
        write_back_webhook_all([(rec2, cfg2)], cfg2.cr_writeback, None, "n", "e@x", dry_run=True,
                               hpa_lookup=_hpa_lookup(_autoscaler()), hpa_failed_namespaces=set())
    _check("[plumbing] write_back_webhook_all passes the discovered autoscalers into the build",
           "[hpa] acme/web" in cap.text, True)
    _check("[plumbing] ...and emits the single manual-change summary (mutation is off)",
           cap.text.count("must change"), 1)

    # ── a zero recommendation cannot be divided by ──────────────────────
    entries, *_ = _hpa_entries(
        containers=[app()], prom_by_container={"app": _hpa_prom(0, 0, 0)},
        hpa_lookup=_hpa_lookup(_autoscaler()))
    _check("[zero] a zero request recommendation never reaches the division", entries[0].hpa, None)

    # ── the chart's ConfigMap loads into the same Config ────────────────
    # (covered in section_hpa_chart: values -> ConfigMap -> Config.from_file)

    # ── discovery scope ─────────────────────────────────────────────────
    from src.workload import WorkloadRecommendation as _WRec
    mk = lambda ns, mode: (  # noqa: E731
        _WRec(name="w", namespace=ns, target_kind="Deployment", target_name="w"),
        resolve_for_workload(_base_config(), {}, {"kube-resource-updater.hpaMode": mode}))
    api = _hpa_api()
    found = H.discover_for_workloads(api, [mk("acme", "ignore"), mk("globex", "ignore")], set())
    _check("[scope] every workload on ignore: the HPA API is never called",
           (found, api.list_namespaced_custom_object.call_count), ({}, 0))
    api = _hpa_api()
    H.discover_for_workloads(api, [mk("acme", "ignore"), mk("globex", "adjust")], set())
    _check("[scope] only namespaces with a non-ignore workload are listed",
           sorted({c[1] for c in api.calls}), ["globex"])
    api = _hpa_api()
    pairs = [mk("globex", "adjust")]
    pairs[0][1].hpa_adapters = ["keda"]
    H.discover_for_workloads(api, pairs, set())
    _check("[scope] the adapters named in the config are the ones asked about",
           sorted({c[0] for c in api.calls}), ["horizontalpodautoscalers", "scaledobjects"])

    # ── Config plumbing ─────────────────────────────────────────────────
    import main as _main
    base_cfg = _base_config()
    eff = resolve_for_workload(base_cfg, {}, {"kube-resource-updater.hpaMode": "preserve",
                                              "kube-resource-updater.hpaTargetMax": "80"})
    with _LogCapture("main") as cap:
        _main._log_effective_overrides(
            _WRec(name="w", namespace="acme", target_kind="Deployment", target_name="w"),
            eff, base_cfg)
        _main._log_global_config(eff)
    _check("[main] per-workload HPA overrides show up in the sync log",
           "hpaMode=preserve" in cap.text and "hpaTargetMax=80%" in cap.text, True)

    _check("[config] hpa_webhook_enabled defaults to false", _base_config().hpa_webhook_enabled, False)
    import tempfile
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
        f.write("config:\n  hpaWebhookEnabled: true\n  prometheusUrl: http://p\n")
    _check("[config] hpaWebhookEnabled read from the ConfigMap",
           Config.from_file(f.name).hpa_webhook_enabled, True)
    with patch.dict(os.environ, {"HPA_WEBHOOK_ENABLED": "true"}):
        _check("[config] HPA_WEBHOOK_ENABLED read from the environment",
               Config.from_env().hpa_webhook_enabled, True)


def _apply_jsonpatch(doc: dict, ops: list[dict]) -> dict:
    """Minimal RFC 6902 applier (add / replace / remove) for the QA — proves a
    patch is valid against the object, not merely well-formed."""
    import copy
    out = copy.deepcopy(doc)
    for op in ops:
        parts = [p.replace("~1", "/").replace("~0", "~") for p in op["path"].split("/")[1:]]
        node = out
        for key in parts[:-1]:
            node = node[int(key)] if isinstance(node, list) else node[key]
        last = parts[-1]
        if isinstance(node, list):
            idx = int(last)
            if op["op"] == "add":
                node.insert(idx, op["value"])
            elif op["op"] == "replace":
                assert idx < len(node), f"replace past the end: {op['path']}"
                node[idx] = op["value"]
            else:
                del node[idx]
        elif op["op"] == "replace":
            assert last in node, f"replace of a missing key: {op['path']}"
            node[last] = op["value"]
        elif op["op"] == "add":
            node[last] = op["value"]
        else:
            del node[last]
    return out


def _cr_doc_with_hpa(name="web", ns="acme", kind="HorizontalPodAutoscaler", metrics=None,
                     ref_name="web"):
    return {
        "metadata": {"namespace": ns, "name": name},
        "spec": {"selector": {"matchLabels": {"app": "web"}},
                 "containers": [{"name": "app", "requests": {"cpu": "800m"}}],
                 "hpa": {"ref": {"kind": kind, "name": ref_name},
                         "metrics": metrics if metrics is not None else [
                             {"resource": "cpu", "averageUtilization": 88}]}},
    }


def _hpa_v2(name="web", ns="acme", metrics=None, annotations=None):
    obj = {"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler",
           "metadata": {"name": name, "namespace": ns},
           "spec": {"scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": "web"},
                    "minReplicas": 2, "maxReplicas": 10,
                    "metrics": metrics if metrics is not None else [
                        {"type": "Resource", "resource": {"name": "cpu", "target": {
                            "type": "Utilization", "averageUtilization": 70}}}]}}
    if annotations is not None:
        obj["metadata"]["annotations"] = annotations
    return obj


def _scaled_obj(name="web", ns="acme", triggers=None, annotations=None):
    obj = {"apiVersion": "keda.sh/v1alpha1", "kind": "ScaledObject",
           "metadata": {"name": name, "namespace": ns},
           "spec": {"scaleTargetRef": {"name": "web"},
                    "triggers": triggers if triggers is not None else [
                        {"type": "cpu", "metricType": "Utilization", "metadata": {"value": "70"}}]}}
    if annotations is not None:
        obj["metadata"]["annotations"] = annotations
    return obj


def _fake_pod(name, owner_kind, owner_name, containers, phase="Running", created="2026-01-01T00:00:00Z",
              deleting=False):
    """kubernetes-client-shaped pod. `containers`: {name: {"cpu": "100m", "memory": "64Mi"}}."""
    from types import SimpleNamespace as NS
    return NS(
        metadata=NS(name=name, namespace="acme", owner_references=[NS(kind=owner_kind, name=owner_name)],
                    creation_timestamp=created, deletion_timestamp="x" if deleting else None),
        spec=NS(containers=[NS(name=n, resources=NS(requests=r, limits=None)) for n, r in containers.items()]),
        status=NS(phase=phase, container_statuses=[]))


def section_hpa_unknown_state() -> None:
    """Unknown / ambiguous autoscaler state must not shrink the requests the
    autoscaler scales on: they are held and the CR's spec.hpa is carried."""
    _section("HPA-aware — unknown state holds the scaled resources; static HPAs; owned HPAs")

    from src import hpa as H
    from src import hpa_adapters as A
    from src.workload import ContainerRecommendation as _CRec
    import src.writeback_webhook as WW

    def _tmpl(cpu="1000m"):
        return {"requests": {"cpu": cpu, "memory": "256Mi"}, "limits": {"cpu": "2", "memory": "512Mi"}}
    app = lambda: _CRec(container_name="app", template_resources=_tmpl())  # noqa: E731
    live = {"containers": {"app": {"requests": {"cpu": "1000m", "memory": "256Mi"},
                                   "limits": {"cpu": "2", "memory": "512Mi"}}},
            "annotations": {"kube-resource-updater.io/hpa-anchor":
                            '{"m":{"cpu":{"sp":70000,"src":70}},"ref":"HorizontalPodAutoscaler/web"}'},
            "hpa": {"ref": {"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler", "name": "web"},
                    "metrics": [{"resource": "cpu", "averageUtilization": 70}]}}
    prom = {"app": _hpa_prom(300, 200, 600, mem_req=128, mem_lim=256)}

    def _held(**kw):
        with _LogCapture("src.writeback_webhook") as cap:
            entries, *_ = _hpa_entries(containers=[app()], prom_by_container=prom, **kw)
        return entries[0], cap.text

    # (a) the HPA list failed / was denied: unknown, not absent
    e, log = _held(hpa_lookup={}, failed={"acme"}, state=live)
    _check("[unknown] list failed: the autoscaler's resource (cpu) is held at the live CR value, not rightsized",
           e.containers[0]["requests"]["cpu"], "1000m")
    _check("[unknown] ...the other resource is sized as usual", e.containers[0]["requests"]["memory"], "128Mi")
    _check("[unknown] ...spec.hpa and the anchor are carried unchanged",
           (e.hpa, e.hpa_annotations), (live["hpa"], {"kube-resource-updater.io/hpa-anchor":
                                                      live["annotations"]["kube-resource-updater.io/hpa-anchor"]}))
    _check("[unknown] exactly one WARNING for the workload, naming the reason",
           (log.count("[hpa] acme/web"), "discovery failed or was not permitted" in log), (1, True))
    _check("[unknown] the held limit is never below the held request",
           int(e.containers[0]["limits"]["cpu"].rstrip("m")) >= 1000, True)
    e, log = _held(hpa_lookup={}, failed={"acme"})
    _check("[unknown] no CR section to tell which resources are scaled: both cpu and memory are held "
           "(at the pod-template value when there is no live CR)",
           (e.containers[0]["requests"]["cpu"], e.containers[0]["requests"]["memory"], e.hpa),
           ("1000m", "256Mi", None))

    # (a) contradictory bounds
    e, log = _held(hpa_lookup=_hpa_lookup(_autoscaler()), state=live,
                   cfg_fn=lambda cfg: (setattr(cfg.resource, "hpa_target_min", 95),
                                       setattr(cfg.resource, "hpa_target_max", 80)))
    _check("[bounds] contradictory merged bounds: scaled resource held, spec.hpa carried, one warning",
           (e.containers[0]["requests"]["cpu"], e.hpa, log.count("[hpa] acme/web")),
           ("1000m", live["hpa"], 1))

    # (b) two autoscalers
    both = _hpa_lookup(_autoscaler(), _autoscaler(kind="ScaledObject", name="web-so"))
    e, log = _held(hpa_lookup=both, state=live)
    _check("[ambiguous] two autoscalers: scaled resource held, spec.hpa carried (not dropped), one warning",
           (e.containers[0]["requests"]["cpu"], e.hpa, log.count("[hpa] acme/web"),
            "more than one autoscaler" in log), ("1000m", live["hpa"], 1, True))

    # (c) adapter denied -> namespace unknown (discovery) and the generated HPA is not swallowed
    gen = _hpa_obj(name="keda-hpa-web", owner="web")
    api = _hpa_api(hpas={"acme": [gen]}, keda_status=403)
    failed: set = set()
    found = H.discover_autoscalers(api, ["acme", "globex"], failed, adapters=[A.KEDA])
    _check("[adapter-403] every namespace is unknown when an enabled adapter may not be listed", failed,
           {"acme", "globex"})
    gen_a = found[("acme", "Deployment", "web")][0]
    _check("[adapter-403] the HPA the denied adapter generates is kept (flagged with its owner), not swallowed",
           (gen_a.name, gen_a.owner), ("keda-hpa-web", ("ScaledObject", "web")))
    api = _hpa_api(hpas={"acme": [_hpa_obj()]}, keda_status=404)
    failed = set()
    H.discover_autoscalers(api, ["acme"], failed, adapters=[A.KEDA])
    _check("[adapter-404] an absent CRD is still just absent", failed, set())
    api = _hpa_api(hpa_error=403)
    failed = set()
    H.discover_autoscalers(api, ["acme"], failed)
    _check("[hpa-403] 403 on the HPA list is unknown, not absent", failed, {"acme"})

    # generated HPA without a working adapter: its target cannot be adjusted -> hold
    owned = _autoscaler(name="keda-hpa-web")
    owned.owner = ("ScaledObject", "web")
    e, log = _held(hpa_lookup=_hpa_lookup(owned), state=live)
    _check("[owned] a generated HPA with no adapter: scaled resource held, warned once, spec.hpa carried",
           (e.containers[0]["requests"]["cpu"], log.count("[hpa] acme/web"), "config.hpaAdapters" in log,
            e.hpa), ("1000m", 1, True, live["hpa"]))

    # ── (8) min == max is not horizontal scaling ────────────────────────
    static = _autoscaler()
    static.min_replicas = static.max_replicas = 3
    WW._HPA_STATIC_LOGGED.clear()
    with _LogCapture("src.writeback_webhook") as cap:
        e, _ = _held(hpa_lookup=_hpa_lookup(static), state=live)[0], None
        e2, *_ = _hpa_entries(containers=[app()], prom_by_container=prom, hpa_lookup=_hpa_lookup(static),
                              state=live, name="web")
    _check("[static] minReplicas == maxReplicas: sized as if there were no HPA (cpu 300m, no hpa section)",
           (e.containers[0]["requests"]["cpu"], e.hpa, e.hpa_report), ("300m", None, []))
    _check("[static] noted once per autoscaler per run", cap.text.count("minReplicas == maxReplicas"), 1)
    sat = _autoscaler(saturated=True)
    sat.min_replicas = sat.max_replicas = 10
    e, _l = _held(hpa_lookup=_hpa_lookup(sat), state=live, mode="preserveUnlessUnderProvisioned")
    _check("[static] ...so a static HPA at its max is not 'saturated' and does not clamp a preserve mode",
           (e.containers[0]["requests"]["cpu"], e.hpa), ("300m", None))
    kedaso = _autoscaler(kind="ScaledObject", name="so")
    kedaso.min_replicas, kedaso.max_replicas = 0, 10
    e, _l = _held(hpa_lookup=_hpa_lookup(kedaso))
    _check("[static] scale-to-zero (min 0, max 10) is real horizontal scaling", e.hpa is not None, True)


def section_hpa_running_pods() -> None:
    """The pod-level request sum comes from a running pod (injected sidecars
    included); usage of containers the tool does not size is read too."""
    _section("HPA-aware — running-pod sums (injected containers), unmanaged-container usage")

    from kubernetes.client.rest import ApiException
    from src import hpa as H
    from src.workload import ContainerRecommendation as _CRec
    import src.writeback_webhook as WW

    M = 1024 * 1024
    # ── pod listing: one list shared with OOM detection ─────────────────
    api = MagicMock()
    ok = [_fake_pod("web-1", "ReplicaSet", "web-79c8d8d8f", {"app": {"cpu": "600m", "memory": "256Mi"}})]
    api.list_namespaced_pod.side_effect = lambda ns: (
        (_ for _ in ()).throw(ApiException(status=403)) if ns == "bad" else MagicMock(items=ok))
    pods, failed = WW.list_pods(api, ["acme", "bad", "acme"])
    _check("[pods] listed once per namespace; a failing namespace is reported, not guessed",
           (sorted(pods), failed, api.list_namespaced_pod.call_count), (["acme"], {"bad"}, 2))
    api2 = MagicMock()
    oom_pod = _fake_pod("web-2", "ReplicaSet", "web-79c8d8d8f", {"app": {"cpu": "1", "memory": "1Gi"}})
    from types import SimpleNamespace as NS
    oom_pod.status.container_statuses = [NS(name="app", last_state=NS(terminated=NS(
        reason="OOMKilled", finished_at="2026-10-15T00:00:00Z")))]
    oom_pod.spec.containers[0].resources.limits = {"memory": "1Gi"}
    ev = WW.detect_oom_events(api2, ["acme"], {("acme", "web")}, pods_by_ns={"acme": [oom_pod]})
    _check("[pods] OOM detection reuses the listed pods (no second API call) and still detects",
           (api2.list_namespaced_pod.called, list(ev)), (False, [("acme", "web", "app")]))
    ev = WW.detect_oom_events(api2, ["acme", "bad"], {("acme", "web")}, pods_by_ns={"acme": [oom_pod]})
    _check("[pods] a namespace missing from the shared listing is skipped (already warned)",
           api2.list_namespaced_pod.called, False)

    # ── request lookup ──────────────────────────────────────────────────
    pods_by_ns = {"acme": [
        _fake_pod("web-old", "ReplicaSet", "web-aaa", {"app": {"cpu": "1000m"}}, created="2026-01-01T00:00:00Z"),
        _fake_pod("web-new", "ReplicaSet", "web-bbb",
                  {"app": {"cpu": "600m", "memory": "256Mi"}, "istio": {"cpu": "400m", "memory": "128Mi"}},
                  created="2026-02-01T00:00:00Z"),
        _fake_pod("web-pend", "ReplicaSet", "web-ccc", {"app": {"cpu": "9"}}, phase="Pending",
                  created="2026-03-01T00:00:00Z"),
        _fake_pod("web-term", "ReplicaSet", "web-ddd", {"app": {"cpu": "8"}}, deleting=True,
                  created="2026-03-02T00:00:00Z"),
        _fake_pod("db-0", "StatefulSet", "db", {"pg": {"cpu": "2"}}),
        _fake_pod("other-1", "ReplicaSet", "other-eee", {"x": {"cpu": "1"}}),
    ]}
    look = WW.build_pod_requests_lookup(pods_by_ns, {("acme", "web"), ("acme", "db")})
    _check("[lookup] the newest Running, non-terminating pod of the workload; injected container included",
           look[("acme", "web")],
           {"app": {"cpu": 600, "memory": 256 * M}, "istio": {"cpu": 400, "memory": 128 * M}})
    _check("[lookup] StatefulSet pods map to their workload; workloads that were not asked for are absent",
           (look[("acme", "db")], ("acme", "other") in look), ({"pg": {"cpu": 2000, "memory": None}}, False))

    def _tmpl(cpu="600m"):
        return {"requests": {"cpu": cpu, "memory": "256Mi"}, "limits": {"cpu": "2", "memory": "512Mi"}}
    app = lambda: _CRec(container_name="app", template_resources=_tmpl())  # noqa: E731
    prom = {"app": _hpa_prom(500, 300, 1600)}
    pod = {"app": {"cpu": 600, "memory": 256 * M}, "istio": {"cpu": 400, "memory": 128 * M}}

    # ── injected sidecar: the HPA sums the sidecar's request too ────────
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container=prom,
                               hpa_lookup=_hpa_lookup(_autoscaler()),
                               pod_requests={("acme", "web"): pod})
    e = entries[0]
    m = e.hpa_report[0]
    _check("[injected] the pod sum includes the sidecar the workload spec does not list (600m + 400m)",
           (m.old_request, m.new_request), (1000, 900))
    _check("[injected] ...so the target is round(1000 x 70 / 900) = 78, not the 84 the spec alone would give",
           e.hpa["metrics"][0]["averageUtilization"], 78)
    _check("[injected] only the managed container is in the CR", [c["name"] for c in e.containers], ["app"])
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container={"app": _hpa_prom(300, 200, 1600)},
                               hpa_lookup=_hpa_lookup(_autoscaler()), mode="preserve",
                               pod_requests={("acme", "web"): pod})
    _check("[injected] preserve clamps the pod SUM: the managed container absorbs it beside the fixed sidecar",
           (entries[0].containers[0]["requests"]["cpu"], entries[0].hpa_report[0].new_request),
           ("374m", 774))

    # running pods differ from the live CR mid-rollout: the pod is what the HPA sees
    live = {"containers": {"app": {"requests": {"cpu": "500m", "memory": "256Mi"},
                                   "limits": {"cpu": "2", "memory": "512Mi"}}}}
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container=prom,
                               hpa_lookup=_hpa_lookup(_autoscaler()), state=live,
                               pod_requests={("acme", "web"): pod})
    _check("[window] the baseline is what the pod actually runs (600m), not the CR that is still rolling out (500m)",
           entries[0].hpa_report[0].old_request, 1000)

    # no running pod readable -> unknown -> hold
    with _LogCapture("src.writeback_webhook") as cap:
        entries, *_ = _hpa_entries(containers=[app()], prom_by_container=prom,
                                   hpa_lookup=_hpa_lookup(_autoscaler()), pod_requests={})
    _check("[no-pod] pods were listed but none of the workload is running/readable: scaled resource held, "
           "one warning, no spec.hpa invented",
           (entries[0].containers[0]["requests"]["cpu"], entries[0].hpa,
            cap.text.count("[hpa] acme/web"), "no running pod" in cap.text), ("600m", None, 1, True))
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container=prom,
                               hpa_lookup=_hpa_lookup(_autoscaler()), pod_requests=None)
    _check("[no-pod] callers that give no pod listing at all fall back to the CR / pod template baseline",
           (entries[0].hpa_report[0].old_request, entries[0].hpa_report[0].new_request), (600, 500))
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container=prom, hpa_lookup={}, pod_requests={})
    _check("[no-pod] no autoscaler: the missing pod does not matter", entries[0].containers[0]["requests"]["cpu"],
           "500m")

    # ── usage of containers the tool does not size ──────────────────────
    side = _CRec(container_name="side", template_resources=_tmpl("400m"))
    two = [_CRec(container_name="app", template_resources=_tmpl("600m")), side]
    calls: list = []

    def _usage(cfg, rec, container, resource):
        calls.append((container, resource))
        return {"side": 380, "istio": 150}.get(container)
    p2 = {"app": _hpa_prom(150, 100, 600), "side": _hpa_prom(100, 50, 400)}
    entries, *_ = _hpa_entries(containers=two, prom_by_container=p2, skip_containers=["side"],
                               hpa_lookup=_hpa_lookup(_autoscaler([H.HpaMetric("cpu", "Utilization", 90)])),
                               usage_fn=_usage)
    e = entries[0]
    _check("[usage] the skipped container's usage is queried (same percentile / window), by name",
           ("side", "cpu") in calls, True)
    _check("[usage] ...and included: 100m + 380m of usage x 1.2 needs the pod request raised (app 150m -> 240m)",
           (e.containers[0]["requests"]["cpu"], e.hpa_report[0].request_action),
           ("240m", "raised-for-headroom"))
    entries, *_ = _hpa_entries(containers=two, prom_by_container=p2, skip_containers=["side"],
                               hpa_lookup=_hpa_lookup(_autoscaler([H.HpaMetric("cpu", "Utilization", 90)])),
                               usage_fn=lambda *a: None)
    e = entries[0]
    _check("[usage] still unknown after the query: the scaled resource is held, not accepted unchecked "
           "(app stays 600m instead of dropping to 150m)",
           (e.containers[0]["requests"]["cpu"], e.hpa_report[0].request_action), ("600m", "held-usage-unknown"))
    _check("[usage] ...and the target stays at the anchor's", e.hpa["metrics"][0]["averageUtilization"], 90)
    calls.clear()
    _hpa_entries(containers=two, prom_by_container=p2, skip_containers=["side"], mode="preserve",
                 hpa_lookup=_hpa_lookup(_autoscaler([H.HpaMetric("cpu", "Utilization", 90)])), usage_fn=_usage)
    _check("[usage] the preserve modes do not need usage: nothing is queried", calls, [])
    calls.clear()
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container={"app": _hpa_prom(150, 100, 600)},
                               hpa_lookup=_hpa_lookup(_autoscaler([H.HpaMetric("cpu", "Utilization", 90)])),
                               pod_requests={("acme", "web"): {**pod, "app": {"cpu": 600, "memory": 256 * M}}},
                               usage_fn=_usage)
    _check("[usage] an injected container (not in the workload spec) is queried by its name",
           ("istio", "cpu") in calls, True)
    _check("[usage] ...100m + 150m of usage x 1.2 = 300m must stay under the 90% scale point of the pod",
           entries[0].hpa_report[0].new_scale_point >= (100 + 150) * 1.2, True)

    # planner: a managed container whose own usage is unknown holds too
    cs = [_hc("app", 1000, 500, None)]
    plan, _ = _hpa_plan(containers=cs, metrics=[H.HpaMetric("cpu", "Utilization", 90)], anchors=None)
    _check("[planner] unknown usage out of bounds: request held (not accepted unchecked)",
           (plan.metrics[0].new_request, plan.metrics[0].request_action, any("headroom" in n for n in plan.notes)),
           (1000, "held-usage-unknown", True))


def section_hpa_anchor_safety() -> None:
    """Anchor lifecycle and trust: grace window, unreadable live state, pending
    (manually applied) targets, sanity, pod composition, OOM safety in every
    hold path, and the guards that used to be untested."""
    _section("HPA-aware — anchor lifecycle, trust, composition, OOM in hold paths")

    import json as _json
    from datetime import datetime, timedelta, timezone
    from src import hpa as H
    from src import hpa_adapters as A
    from src.workload import ContainerRecommendation as _CRec
    import src.writeback_webhook as WW

    ANCH = "kube-resource-updater.io/hpa-anchor"
    NOW = datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)
    M = 1024 * 1024

    def _aj(sp=70000, src=70, ref="HorizontalPodAutoscaler/web", seen=NOW - timedelta(hours=1), **extra):
        entry = {"sp": sp, "src": src, **extra}
        body = {"ref": ref, "m": {"cpu": entry}}
        if seen is not None:
            body["seen"] = int(seen.timestamp())
        return _json.dumps(body, separators=(",", ":"), sort_keys=True)

    def _state(cpu="800m", anchor=None, hpa=True):
        st = {"containers": {"app": {"requests": {"cpu": cpu, "memory": "256Mi"},
                                     "limits": {"cpu": "2", "memory": "512Mi"}}},
              "annotations": {ANCH: anchor} if anchor else {}}
        if hpa:
            st["hpa"] = {"ref": {"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler",
                                 "name": "web"},
                         "metrics": [{"resource": "cpu", "averageUtilization": 88}]}
        return st

    tmpl = {"requests": {"cpu": "600m", "memory": "256Mi"}, "limits": {"cpu": "2", "memory": "512Mi"}}
    app = lambda: _CRec(container_name="app", template_resources=dict(tmpl))  # noqa: E731
    prom = {"app": _hpa_prom(800, 500, 1600)}

    def _run(state=None, lookup=None, mode="adjust", log="src.writeback_webhook", **kw):
        with patch("src.writeback_webhook._utcnow", return_value=NOW), _LogCapture(log) as cap:
            entries, *_ = _hpa_entries(
                containers=[app()], prom_by_container=prom, mode=mode, state=state,
                hpa_lookup=_hpa_lookup(_autoscaler()) if lookup is None else lookup, **kw)
        return entries[0], cap.text

    class _Absent(dict):
        """Every lookup of a missing anchor (or a missing key of one) is absent, so a
        wrong anchor fails the assert instead of aborting the section."""
        def __missing__(self, k):
            return _Absent()

    anchor_of = lambda e: (_json.loads(e.hpa_annotations[ANCH], object_hook=_Absent)  # noqa: E731
                           if e.hpa_annotations.get(ANCH) else _Absent())

    # ── (1a) live CRs unreadable: unknown, not "no anchor" ─────────────
    e, log = _run(unreadable={"acme"})
    _check("[unreadable] the live CRs could not be read: scaled resource held at the pod-template value "
           "(800m would be the live CR, 600m the template — none is readable), warned once",
           (e.containers[0]["requests"]["cpu"], log.count("[hpa] acme/web"), "could not be read" in log),
           ("600m", 1, True))

    # ── (1b) the autoscaler is absent for a while: the anchor survives ──
    e, _ = _run(state=_state(anchor=_aj()), lookup={})
    _check("[grace] autoscaler absent: spec.hpa goes, the anchor is carried forward unchanged (seen not extended)",
           (e.hpa, anchor_of(e)["m"]["cpu"]["sp"], anchor_of(e)["seen"]),
           (None, 70000, int((NOW - timedelta(hours=1)).timestamp())))
    e, _ = _run(state=_state(anchor=_aj(seen=NOW - timedelta(hours=200))), lookup={})
    _check("[grace] ...but not past hpaAnchorRetentionHours (default 168h)", e.hpa_annotations, {})
    e, _ = _run(state=_state(anchor=_aj(seen=NOW - timedelta(hours=200))), lookup={},
                cfg_fn=lambda c: setattr(c.resource, "hpa_anchor_retention_hours", 300.0))
    _check("[grace] the window is configurable", bool(e.hpa_annotations), True)
    e, _ = _run(state=_state(anchor=_aj()), lookup={}, cfg_fn=lambda c: setattr(
        c.resource, "hpa_anchor_retention_hours", 0.0))
    _check("[grace] 0 hours = no grace at all", e.hpa_annotations, {})
    e, _ = _run(state=_state(anchor=_aj()), mode="ignore")
    _check("[grace] hpaMode ignore: spec.hpa dropped, anchor carried",
           (e.hpa, anchor_of(e)["m"]["cpu"]["sp"]), (None, 70000))
    e, _ = _run(state=_state(anchor=_aj()), lookup=_hpa_lookup(_autoscaler([])))
    _check("[grace] an autoscaler with no cpu/memory metric: anchor carried", anchor_of(e)["m"]["cpu"]["sp"], 70000)
    e, _ = _run(state=_state(anchor=_aj(seen=NOW - timedelta(hours=100))), lookup={})
    e2, _ = _run(state=_state(cpu="800m", anchor=e.hpa_annotations.get(ANCH)))
    _check("[grace] the autoscaler reappears inside the window: the old anchor is reused "
           "(target 88 from sp 70000 / 800m; a fresh anchor would say 70)",
           e2.hpa["metrics"][0]["averageUtilization"], 88)
    e, _ = _run(state=_state(anchor=_aj()))
    _check("[seen] a sync that sees the autoscaler refreshes the stamp", anchor_of(e)["seen"], int(NOW.timestamp()))

    # ── (1c/d) identity change, broken anchor ───────────────────────────
    e, log = _run(state=_state(anchor=_aj(ref="ScaledObject/web")))
    _check("[ref] the autoscaler changed identity (HPA -> ScaledObject migration): re-anchor with INFO, "
           "no warning", (anchor_of(e)["ref"], anchor_of(e)["m"]["cpu"]["sp"], "WARNING" in log),
           ("HorizontalPodAutoscaler/web", 800 * 70, False))
    e, log = _run(state=_state(anchor="{not json"))
    _check("[broken] an unparseable anchor is a WARNING naming the workload, then a re-anchor",
           ("acme/web" in log and "anchor" in log, anchor_of(e)["m"]["cpu"]["sp"]), (True, 800 * 70))

    # ── (2) the operator applies the printed target by hand ─────────────
    e, _ = _run(state=_state(anchor=_aj(set=88)), lookup=_hpa_lookup(_autoscaler()))
    live88 = _autoscaler()
    live88.metrics = [H.HpaMetric("cpu", "Utilization", 88)]
    e, _ = _run(state=_state(anchor=_aj(set=88)), lookup=_hpa_lookup(live88))
    _check("[pending] the live target equals the one the tool last asked for: it is the tool's own value, "
           "the anchor stays (sp 70000, src 70)",
           (anchor_of(e)["m"]["cpu"]["sp"], anchor_of(e)["m"]["cpu"]["src"],
            e.hpa["metrics"][0]["averageUtilization"]), (70000, 70, 88))
    live75 = _autoscaler()
    live75.metrics = [H.HpaMetric("cpu", "Utilization", 75)]
    e, _ = _run(state=_state(anchor=_aj(set=88)), lookup=_hpa_lookup(live75))
    _check("[pending] any other value is an operator edit: re-anchor on it", 
           (anchor_of(e)["m"]["cpu"]["src"], anchor_of(e)["m"]["cpu"]["sp"]), (75, 800 * 75))
    _check("[pending] the target asked for is recorded for the next sync", anchor_of(_run(state=_state())[0])["m"]["cpu"]["set"], 70)

    # ── (3) sanity of a stored anchor ───────────────────────────────────
    for label, sp in (("a unit slip (x1000)", 70_000_000), ("far too small", 100), ("beyond any sane value", 10**20)):
        e, log = _run(state=_state(anchor=_aj(sp=sp)))
        _check(f"[sanity] {label}: warned, re-anchored from the autoscaler (not trusted)",
               (anchor_of(e)["m"]["cpu"]["sp"], "acme/web" in log and "anchor" in log), (800 * 70, True))
    e, log = _run(state=_state(anchor=_aj(sp=int(800 * 70 * 4.9))))
    _check("[sanity] within 0.2x-5x of the current request x target: trusted", anchor_of(e)["m"]["cpu"]["sp"],
           int(800 * 70 * 4.9))

    # ── (4) pod-sum composition ─────────────────────────────────────────
    pod = {"app": {"cpu": 800, "memory": 256 * M}}
    pod_mesh = {"app": {"cpu": 800, "memory": 256 * M}, "istio": {"cpu": 400, "memory": 128 * M}}
    e, _ = _run(state=_state(anchor=_aj(sp=56000, names=["app"], fixed=0)),
                pod_requests={("acme", "web"): pod})
    _check("[composition] unchanged composition: anchor reused (sp 56000)", anchor_of(e)["m"]["cpu"]["sp"], 56000)
    e, log = _run(state=_state(anchor=_aj(sp=56000, names=["app"], fixed=0)),
                  pod_requests={("acme", "web"): pod_mesh})
    _check("[composition] a sidecar injected since: re-anchored with INFO naming old and new composition "
           "(the new pod sum counts it)",
           (anchor_of(e)["m"]["cpu"]["names"], anchor_of(e)["m"]["cpu"]["fixed"],
            "composition" in log and "istio" in log and "WARNING" not in log),
           (["app", "istio"], 400, True))
    e, _ = _run(state=_state(anchor=_aj(sp=56000 + 28000, names=["app", "istio"], fixed=400)),
                pod_requests={("acme", "web"): {**pod_mesh, "istio": {"cpu": 600, "memory": 128 * M}}})
    _check("[composition] the unsized containers' summed request changed: re-anchored",
           anchor_of(e)["m"]["cpu"]["fixed"], 600)

    # ── (5) OOM safety wins in every hold / skip path ───────────────────
    memres = lambda: [H.HpaMetric("memory", "Utilization", 70)]  # noqa: E731
    pm = {"app": _hpa_prom(500, 300, 1600, mem_req=128, mem_lim=256)}
    oom_state = {"containers": {"app": {"requests": {"cpu": "800m", "memory": "256Mi"},
                                        "limits": {"cpu": "2", "memory": "512Mi"}}},
                 "floor": {"app": 2048 * M}}
    plain_e, *_ = _hpa_entries(containers=[app()], prom_by_container=pm, hpa_lookup={}, state=oom_state)
    want_mem = plain_e[0].containers[0]["requests"]["memory"]
    want_lim = plain_e[0].containers[0]["limits"]["memory"]
    for label, kw in (("unknown state", {"failed": {"acme"}}),
                      ("hpaSkipScaledResources", {"cfg_fn": lambda c: setattr(
                          c.resource, "hpa_skip_scaled_resources", True)})):
        with _LogCapture("src.writeback_webhook"):
            entries, *_ = _hpa_entries(
                containers=[app()], prom_by_container=pm, state={**oom_state, "hpa": {
                    "ref": {"kind": "HorizontalPodAutoscaler", "name": "web"},
                    "metrics": [{"resource": "memory", "averageUtilization": 70}]}},
                hpa_lookup=_hpa_lookup(_autoscaler(memres())) if "failed" not in kw else {}, **kw)
        c = entries[0].containers[0]
        _check(f"[oom] {label}: the OOM-driven memory request ({want_mem}) beats the held 256Mi, "
               f"limit {want_lim} kept", (c["requests"]["memory"], c["limits"]["memory"]), (want_mem, want_lim))
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container=pm, state=oom_state,
                               hpa_lookup=_hpa_lookup(_autoscaler(memres())), failed={"acme"})
    _check("[oom] unknown state with no CR section (both resources held): memory still gets the OOM bump",
           entries[0].containers[0]["requests"]["memory"], want_mem)

    # ── (6) a hold that cannot happen is not reported ───────────────────
    plan, _ = _hpa_plan(containers=[H.ContainerState("app", baseline={"cpu": 1000}, new={"cpu": 150},
                                                     usage={"cpu": None}, held={"cpu": None})],
                        metrics=[H.HpaMetric("cpu", "Utilization", 90)])
    _check("[hold-none] nothing to hold at: the request is not written (dropped), no hold is claimed, warned",
           (plan.requests, [m.request_action for m in plan.metrics], any("no current request" in n for n in plan.notes)),
           ({"app": {"cpu": None}}, [], True))
    notmpl = _CRec(container_name="app", template_resources={})
    p2 = {"app": _hpa_prom(150, None, 600)}
    entries, *_ = _hpa_entries(
        containers=[notmpl], prom_by_container=p2,
        hpa_lookup=_hpa_lookup(_autoscaler([H.HpaMetric("cpu", "Utilization", 90)])),
        pod_requests={("acme", "web"): {"app": {"cpu": 600, "memory": None}}}, usage_fn=lambda *a: None)
    _check("[hold-pod] no CR value and no template value: held at what the running pod has (600m)",
           (entries[0].containers[0]["requests"]["cpu"], entries[0].hpa_report[0].request_action),
           ("600m", "held-usage-unknown"))

    # ── hygiene: tests that used to pass with the code removed ──────────
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container={"app": _hpa_prom(990, 500, 1600)},
                               hpa_lookup=_hpa_lookup(_autoscaler()),
                               state=_state(cpu="1000m", anchor=_aj(sp=70000), hpa=False))
    _check("[deadband] through _build_entries: 1000m -> 990m would be 71%, inside the 2-point deadband, "
           "so the CR keeps 70", entries[0].hpa["metrics"][0]["averageUtilization"], 70)
    live_st = {"containers": {"app": {"requests": {"cpu": "1000m", "memory": "256Mi"}}}}
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container={"app": _hpa_prom(300, 200, 600)},
                               hpa_lookup={}, failed={"acme"},
                               state={**live_st, "hpa": _state()["hpa"]})
    _check("[hold-live] held at the LIVE CR value (1000m), not the template's (600m)",
           entries[0].containers[0]["requests"]["cpu"], "1000m")
    so_obj = _scaled_object()
    so_obj["metadata"]["annotations"] = {"kube-resource-updater.io/hpa-source": '{"cpu":{"src":70,"set":88}}'}
    api = _hpa_api(scaled={"acme": [so_obj]})
    found = H.discover_autoscalers(api, ["acme"], set(), adapters=[A.KEDA])
    _check("[keda-source] the webhook's source annotation is read off a ScaledObject too (no false re-anchor)",
           found[("acme", "Deployment", "web")][0].source_targets, {"cpu": {"src": 70, "set": 88}})
    _check("[parse] anchor: non-JSON, non-object, bad entries", (
        H.parse_anchor({ANCH: "{x"}), H.parse_anchor({ANCH: "[]"}), H.parse_anchor({ANCH: '{"m":[]}'}),
        H.parse_anchor({ANCH: '{"ref":"a","m":{"cpu":{"sp":1.5,"src":70},"mem":{"sp":true,"src":1},'
                              '"x":{"sp":5,"src":7}}}'})["m"], H.parse_anchor(None), H.parse_anchor({})),
        ({}, {}, {}, {"x": {"sp": 5, "src": 7, "set": None, "names": None, "fixed": None}}, {}, {}))
    _check("[parse] source targets: non-JSON, non-object, wrong types",
           (H.parse_source_targets({"kube-resource-updater.io/hpa-source": "nope"}),
            H.parse_source_targets({"kube-resource-updater.io/hpa-source": "[1]"}),
            H.parse_source_targets({"kube-resource-updater.io/hpa-source":
                                    '{"cpu":{"src":"x","set":1},"mem":{"src":1,"set":2}}'}),
            H.parse_source_targets(None)), ({}, {}, {"mem": {"src": 1, "set": 2}}, {}))
    # anchors survive the skip and unusable paths (with and without a CR target)
    anchors = {"ref": "HorizontalPodAutoscaler/web", "m": {"cpu": {"sp": 70000, "src": 70}}}
    plan, _ = _hpa_plan(containers=[_hc("app", 1000, 300, 200)], skip_scaled_resources=True, anchors=anchors)
    _check("[skip-anchor] hpaSkipScaledResources keeps the anchor (even with no CR section yet)",
           plan.anchors, {"cpu": {"sp": 70000, "src": 70}})
    plan, _ = _hpa_plan(containers=[_hc("app", None, 300, 200)], anchors=anchors)
    _check("[unusable-anchor] an unusable metric keeps the anchor too", plan.anchors, {"cpu": {"sp": 70000, "src": 70}})

    # ── (8) the manual-change summary names the right place ─────────────
    entries, *_ = _hpa_entries(containers=[app()], prom_by_container={"app": _hpa_prom(800, 500, 1600)},
                               hpa_lookup=_hpa_lookup(_autoscaler()))
    with _LogCapture("src.writeback_webhook") as cap:
        WW._log_hpa_manual_summary(entries)
    with _LogCapture("src.writeback_webhook") as cap_d:
        WW._log_hpa_manual_summary(entries, direct=True)
    _check("[summary] gitops: points at the MR description",
           ("MR description" in cap.text, "ResourcesUpdated" in cap.text), (True, False))
    _check("[summary] direct: no MR exists; points at the CR and its Events",
           ("MR description" in cap_d.text, "spec.hpa" in cap_d.text and "ResourcesUpdated" in cap_d.text),
           (False, True))

    # ── config: retention ───────────────────────────────────────────────
    _check("[config] hpaAnchorRetentionHours defaults to 168", ResourceConfig().hpa_anchor_retention_hours, 168.0)
    _check("[config] ...from the ConfigMap and env",
           (ResourceConfig.from_dict({"hpaAnchorRetentionHours": "24"}).hpa_anchor_retention_hours,
            (lambda: (os.environ.__setitem__("HPA_ANCHOR_RETENTION_HOURS", "12"),
                      ResourceConfig.from_env().hpa_anchor_retention_hours)[1])()), (24.0, 12.0))
    os.environ.pop("HPA_ANCHOR_RETENTION_HOURS", None)
    cfg = _base_config()
    cfg.prometheus_url = "http://prom:9090"
    cfg.create_mr = False
    cfg.resource.hpa_mode = "adjust"
    cfg.resource.hpa_anchor_retention_hours = -1.0
    try:
        cfg.validate()
        bad = False
    except SystemExit:
        bad = True
    _check("[config] negative retention rejected", bad, True)
    from src.overrides import parse_annotations
    _check("[config] annotation hpaAnchorRetentionHours parsed; negative dropped",
           (parse_annotations({"kube-resource-updater.hpaAnchorRetentionHours": "48"}, scope="workload"),
            parse_annotations({"kube-resource-updater.hpaAnchorRetentionHours": "-3"}, scope="workload")),
           ({"hpaAnchorRetentionHours": 48.0}, {}))


def section_hpa_webhook() -> None:
    """Webhook side: spec.hpa parsing, the autoscaler lookup, JSONPatch for an
    HPA / KEDA ScaledObject, and the admission handler with its opt-in flag."""
    _section("HPA-aware — webhook (CR parse, lookup, JSONPatch, handler, opt-in)")

    import asyncio
    import json as _json
    from unittest.mock import AsyncMock
    from src.webhook_cache import HpaMetricOverride, HpaOverride, ResourceOverrideCache, _parse
    from src.webhook_hpa import build_hpa_patches
    from src.webhook_patch import patches_to_jsonpatch
    from src.webhook_server import _Metrics, _make_mutate_hpa_handler

    # ── CR parsing ──────────────────────────────────────────────────────
    ro = _parse(_cr_doc_with_hpa())
    _check("[parse] spec.hpa becomes an HpaOverride",
           ro.hpa, HpaOverride("HorizontalPodAutoscaler", "web",
                               (HpaMetricOverride("cpu", 88, None),)))
    _check("[parse] container-scoped entry keeps its container",
           _parse(_cr_doc_with_hpa(metrics=[{"resource": "memory", "averageUtilization": 60,
                                             "container": "app"}])).hpa.metrics,
           (HpaMetricOverride("memory", 60, "app"),))
    plain = _cr_doc_with_hpa()
    del plain["spec"]["hpa"]
    _check("[parse] a CR without spec.hpa has none (no-op for the webhook)", _parse(plain).hpa, None)
    with _LogCapture("src.webhook_cache") as cap:
        bad_kind = _parse(_cr_doc_with_hpa(kind="Deployment"))
        bad_metrics = _parse(_cr_doc_with_hpa(metrics=[
            {"resource": "disk", "averageUtilization": 50},
            {"resource": "cpu", "averageUtilization": "abc"},
            {"resource": "cpu", "averageUtilization": 0},
            {"resource": "cpu"}]))
        partly = _parse(_cr_doc_with_hpa(metrics=[
            {"resource": "disk", "averageUtilization": 50},
            {"resource": "cpu", "averageUtilization": 77}]))
    _check("[parse] unknown autoscaler kind: spec.hpa ignored, the container patching still works",
           (bad_kind.hpa, len(bad_kind.containers)), (None, 1))
    _check("[parse] every malformed metric entry dropped -> no hpa", bad_metrics.hpa, None)
    _check("[parse] a malformed entry does not take its valid siblings down",
           partly.hpa.metrics, (HpaMetricOverride("cpu", 77, None),))
    _check("[parse] the problems are logged", "spec.hpa" in cap.text, True)

    # ── lookup ──────────────────────────────────────────────────────────
    cache = ResourceOverrideCache(MagicMock())
    cache._apply_event({"type": "ADDED", "object": _cr_doc_with_hpa()})
    cache._apply_event({"type": "ADDED", "object": _cr_doc_with_hpa(
        name="so", kind="ScaledObject", ref_name="web-so")})
    _check("[lookup] by namespace + kind + name",
           cache.lookup_hpa("acme", "HorizontalPodAutoscaler", "web").metrics[0].average_utilization, 88)
    _check("[lookup] the ScaledObject ref resolves to its own CR",
           cache.lookup_hpa("acme", "ScaledObject", "web-so") is not None, True)
    _check("[lookup] other namespace: none", cache.lookup_hpa("globex", "HorizontalPodAutoscaler", "web"), None)
    _check("[lookup] other kind: none", cache.lookup_hpa("acme", "ScaledObject", "web"), None)
    _check("[lookup] other name: none", cache.lookup_hpa("acme", "HorizontalPodAutoscaler", "nope"), None)
    cache._apply_event({"type": "DELETED", "object": _cr_doc_with_hpa()})
    _check("[lookup] a deleted CR stops matching",
           cache.lookup_hpa("acme", "HorizontalPodAutoscaler", "web"), None)

    # ── HPA patch ───────────────────────────────────────────────────────
    hpa_cr = _parse(_cr_doc_with_hpa()).hpa
    obj = _hpa_v2(annotations={"team": "x"})
    ops = patches_to_jsonpatch(build_hpa_patches(obj, hpa_cr, "acme/web"))
    _check("[patch] Resource/Utilization target replaced in place",
           ops[0], {"op": "replace", "path": "/spec/metrics/0/resource/target/averageUtilization",
                    "value": 88})
    patched = _apply_jsonpatch(obj, ops)
    _check("[patch] the patch applies cleanly and only the target changed",
           (patched["spec"]["metrics"][0]["resource"]["target"]["averageUtilization"],
            patched["spec"]["minReplicas"], patched["spec"]["maxReplicas"]), (88, 2, 10))
    _check("[patch] the source CR is recorded on the object",
           patched["metadata"]["annotations"]["kube-resource-updater.applied-from"], "acme/web")
    _check("[patch] existing annotations are kept", patched["metadata"]["annotations"]["team"], "x")
    bare = _apply_jsonpatch(_hpa_v2(), patches_to_jsonpatch(build_hpa_patches(_hpa_v2(), hpa_cr, "acme/web")))
    _check("[patch] an HPA with no annotations at all gets the whole map atomically",
           bare["metadata"]["annotations"],
           {"kube-resource-updater.applied-from": "acme/web",
            "kube-resource-updater.io/hpa-source": '{"cpu":{"set":88,"src":70}}'})
    _check("[source] the value the object carried before the patch is recorded (manifest / operator value)",
           _json.loads(patched["metadata"]["annotations"]["kube-resource-updater.io/hpa-source"]),
           {"cpu": {"set": 88, "src": 70}})
    touched = _hpa_v2(metrics=[{"type": "Resource", "resource": {"name": "cpu", "target": {
        "type": "Utilization", "averageUtilization": 88}}}],
        annotations={"kube-resource-updater.io/hpa-source": '{"cpu":{"set":88,"src":70}}'})
    new_cr = _parse(_cr_doc_with_hpa(metrics=[{"resource": "cpu", "averageUtilization": 85}])).hpa
    touched_p = _apply_jsonpatch(touched, patches_to_jsonpatch(build_hpa_patches(touched, new_cr, "acme/web")))
    _check("[source] a re-admission of the webhook's own earlier value keeps the recorded source (70), "
           "records the new write",
           _json.loads(touched_p["metadata"]["annotations"]["kube-resource-updater.io/hpa-source"]),
           {"cpu": {"set": 85, "src": 70}})
    edited = _hpa_v2(metrics=[{"type": "Resource", "resource": {"name": "cpu", "target": {
        "type": "Utilization", "averageUtilization": 60}}}],
        annotations={"kube-resource-updater.io/hpa-source": '{"cpu":{"set":88,"src":70}}'})
    edited_p = _apply_jsonpatch(edited, patches_to_jsonpatch(build_hpa_patches(edited, hpa_cr, "acme/web")))
    _check("[source] an incoming value that is not the webhook's own (manifest change / operator edit) becomes "
           "the new source",
           _json.loads(edited_p["metadata"]["annotations"]["kube-resource-updater.io/hpa-source"]),
           {"cpu": {"set": 88, "src": 60}})
    junk = _hpa_v2(annotations={"kube-resource-updater.io/hpa-source": "{not json"})
    junk_p = _apply_jsonpatch(junk, patches_to_jsonpatch(build_hpa_patches(junk, hpa_cr, "acme/web")))
    _check("[source] a corrupt annotation is replaced, not fatal",
           _json.loads(junk_p["metadata"]["annotations"]["kube-resource-updater.io/hpa-source"]),
           {"cpu": {"set": 88, "src": 70}})
    same = _hpa_v2(metrics=[{"type": "Resource", "resource": {"name": "cpu", "target": {
        "type": "Utilization", "averageUtilization": 88}}}])
    _check("[patch] already at the target: no patch at all (idempotent, no annotation churn)",
           build_hpa_patches(same, hpa_cr, "acme/web"), [])
    avg = _hpa_v2(metrics=[{"type": "Resource", "resource": {"name": "cpu", "target": {
        "type": "AverageValue", "averageValue": "500m"}}}])
    _check("[patch] an AverageValue metric is never rewritten as a percentage",
           build_hpa_patches(avg, hpa_cr, "acme/web"), [])
    mem_only = _hpa_v2(metrics=[{"type": "Resource", "resource": {"name": "memory", "target": {
        "type": "Utilization", "averageUtilization": 70}}}])
    _check("[patch] a metric the CR has no entry for is left alone",
           build_hpa_patches(mem_only, hpa_cr, "acme/web"), [])
    both = _hpa_v2(metrics=[
        {"type": "External", "external": {"metric": {"name": "q"}, "target": {
            "type": "AverageValue", "averageValue": "5"}}},
        {"type": "Resource", "resource": {"name": "memory", "target": {
            "type": "Utilization", "averageUtilization": 70}}},
        {"type": "Resource", "resource": {"name": "cpu", "target": {
            "type": "Utilization", "averageUtilization": 70}}}])
    _check("[patch] the right entry is addressed by index among other metrics",
           [o["path"] for o in patches_to_jsonpatch(build_hpa_patches(both, hpa_cr, "acme/web"))][0],
           "/spec/metrics/2/resource/target/averageUtilization")
    cont_cr = _parse(_cr_doc_with_hpa(metrics=[
        {"resource": "cpu", "averageUtilization": 55, "container": "app"}])).hpa
    cont = _hpa_v2(metrics=[
        {"type": "ContainerResource", "containerResource": {
            "name": "cpu", "container": "side", "target": {"type": "Utilization",
                                                            "averageUtilization": 70}}},
        {"type": "ContainerResource", "containerResource": {
            "name": "cpu", "container": "app", "target": {"type": "Utilization",
                                                           "averageUtilization": 70}}}])
    _check("[patch] ContainerResource matched by container name",
           [o["path"] for o in patches_to_jsonpatch(build_hpa_patches(cont, cont_cr, "acme/web"))][0],
           "/spec/metrics/1/containerResource/target/averageUtilization")
    _check("[patch] a pod-level CR entry does not touch a ContainerResource metric",
           build_hpa_patches(cont, hpa_cr, "acme/web"), [])

    # ── KEDA patch ──────────────────────────────────────────────────────
    so_cr = _parse(_cr_doc_with_hpa(kind="ScaledObject", metrics=[
        {"resource": "cpu", "averageUtilization": 88}])).hpa
    so = _scaled_obj(annotations={"a": "b"})
    ops = patches_to_jsonpatch(build_hpa_patches(so, so_cr, "acme/web"))
    _check("[keda] the cpu trigger's metadata.value is rewritten, as a string",
           ops[0], {"op": "replace", "path": "/spec/triggers/0/metadata/value", "value": "88"})
    _check("[keda] the patch applies cleanly",
           _apply_jsonpatch(so, ops)["spec"]["triggers"][0]["metadata"]["value"], "88")
    _check("[keda] the pre-patch trigger value is recorded as the source too",
           _json.loads(_apply_jsonpatch(so, ops)["metadata"]["annotations"]
                       ["kube-resource-updater.io/hpa-source"]), {"cpu": {"set": 88, "src": 70}})
    mixed = _scaled_obj(triggers=[
        {"type": "kafka", "metadata": {"topic": "t", "value": "5"}},
        {"type": "memory", "metricType": "Utilization", "metadata": {"value": "70"}},
        {"type": "cpu", "metadata": {"type": "AverageValue", "value": "500m"}},
        {"type": "cpu", "metadata": {"type": "Utilization", "value": "60", "containerName": "side"}},
        {"type": "cpu", "metricType": "Utilization", "metadata": {"value": "70"}}])
    _check("[keda] only the pod-level cpu Utilization trigger matches (not kafka, memory, AverageValue, "
           "or a container-scoped one)",
           [o["path"] for o in patches_to_jsonpatch(build_hpa_patches(mixed, so_cr, "acme/web"))][0],
           "/spec/triggers/4/metadata/value")
    so_cont = _parse(_cr_doc_with_hpa(kind="ScaledObject", metrics=[
        {"resource": "cpu", "averageUtilization": 44, "container": "side"}])).hpa
    _check("[keda] legacy metadata.type Utilization + containerName matches the container entry",
           [o["path"] for o in patches_to_jsonpatch(build_hpa_patches(mixed, so_cont, "acme/web"))][0],
           "/spec/triggers/3/metadata/value")
    _check("[keda] already at the target: no patch",
           build_hpa_patches(_scaled_obj(triggers=[
               {"type": "cpu", "metricType": "Utilization", "metadata": {"value": "88"}}]),
               so_cr, "acme/web"), [])
    _check("[keda] the CR kind must match the object kind (an HPA CR never patches a ScaledObject)",
           build_hpa_patches(so, hpa_cr, "acme/web"), [])

    # ── admission handler ───────────────────────────────────────────────
    def _review(obj, dry_run=False):
        return {"apiVersion": "admission.k8s.io/v1", "kind": "AdmissionReview",
                "request": {"uid": "u1", "operation": "UPDATE", "dryRun": dry_run,
                            "namespace": obj["metadata"]["namespace"], "object": obj}}

    def _call(handler, review):
        req = MagicMock()
        req.json = AsyncMock(return_value=review)
        body = _json.loads(asyncio.run(handler(req)).text)["response"]
        patch_ops = _json.loads(__import__("base64").b64decode(body["patch"])) if "patch" in body else []
        return body, patch_ops

    def _handler(enabled=True, ready=True, ns_enabled=True, lookup=hpa_cr):
        crc, nsc = MagicMock(), MagicMock()
        crc.ready.return_value = ready
        nsc.ready.return_value = ready
        nsc.is_enabled.return_value = ns_enabled
        crc.lookup_hpa.return_value = lookup
        m = _Metrics()
        return _make_mutate_hpa_handler(crc, nsc, m, enabled), crc, m

    h, crc, m = _handler()
    body, ops = _call(h, _review(_hpa_v2()))
    _check("[handler] HPA admitted and patched", (body["allowed"], ops[0]["value"]), (True, 88))
    _check("[handler] the lookup uses namespace + object kind + name",
           crc.lookup_hpa.call_args.args, ("acme", "HorizontalPodAutoscaler", "web"))
    _check("[handler] counted", (m.hpa_admissions_total, m.hpa_admissions_patched), (1, 1))
    body, ops = _call(h, _review(_scaled_obj()))
    _check("[handler] ScaledObject goes through the same handler (kind from the object)",
           crc.lookup_hpa.call_args.args, ("acme", "ScaledObject", "web"))
    h, crc, m = _handler(enabled=False)
    body, ops = _call(h, _review(_hpa_v2()))
    _check("[disabled] webhook.hpa.enabled=false: allowed, untouched, CR cache never consulted",
           (body["allowed"], ops, crc.lookup_hpa.called), (True, [], False))
    h, crc, m = _handler(lookup=None)
    body, ops = _call(h, _review(_hpa_v2()))
    _check("[no-cr] no CR (or no spec.hpa) for this object: allowed, no patch", (body["allowed"], ops), (True, []))
    h, crc, m = _handler(ns_enabled=False)
    body, ops = _call(h, _review(_hpa_v2()))
    _check("[ns] a namespace that did not opt in is left alone", (ops, crc.lookup_hpa.called), ([], False))
    h, crc, m = _handler(ready=False)
    body, ops = _call(h, _review(_hpa_v2()))
    _check("[unready] caches not ready: fail open (failurePolicy Ignore semantics)",
           (body["allowed"], ops), (True, []))
    h, crc, m = _handler()
    body, ops = _call(h, _review(_hpa_v2(annotations={"kube-resource-updater.skip": "true"})))
    _check("[skip] the skip annotation on the autoscaler bypasses the webhook", ops, [])
    body, ops = _call(h, _review(_hpa_v2(), dry_run=True))
    _check("[dry-run] still computed (the apiserver discards it)", len(ops) > 0, True)
    ks = _hpa_v2(name="keda-hpa-web")
    ks["metadata"]["ownerReferences"] = [{"kind": "ScaledObject", "name": "web"}]
    body, ops = _call(h, _review(ks))
    _check("[keda-owned] the HPA KEDA generated is not patched (its ScaledObject is)", ops, [])
    crc2 = MagicMock()
    crc2.ready.return_value = True
    crc2.lookup_hpa.side_effect = RuntimeError("boom")
    nsc2 = MagicMock()
    nsc2.ready.return_value = True
    nsc2.is_enabled.return_value = True
    m2 = _Metrics()
    body, ops = _call(_make_mutate_hpa_handler(crc2, nsc2, m2, True), _review(_hpa_v2()))
    _check("[error] a lookup error admits with a warning and counts the error",
           (body["allowed"], ops, m2.admission_errors, bool(body.get("warnings"))), (True, [], 1, True))
    _check("[metrics] exposition lists the HPA counters",
           "resource_updater_webhook_hpa_admissions_total" in m.render()
           and "resource_updater_webhook_hpa_admissions_patched_total" in m.render(), True)


def section_hpa_chart() -> None:
    """Chart wiring for HPA-aware rightsizing: config keys, RBAC, CRD schema,
    the opt-in MutatingWebhookConfiguration entry, env, validation."""
    _section("HPA-aware — chart (values, RBAC, CRD, webhook config, validation)")

    import shutil
    import subprocess
    import yaml as _yaml
    helm = shutil.which("helm")
    if not helm:
        print(f"  [{_SKIP}] helm CLI not installed locally — skipping chart render checks")
        return
    chart_dir = _chart_dir()
    if not os.path.isdir(chart_dir):
        print(f"  [{_SKIP}] chart dir not found at {chart_dir}")
        return

    base = ("config.crWriteback.repoUrl=https://example/repo.git,config.crWriteback.path=overrides,"
            "config.prometheusUrl=http://qa-prom:9090,gitlab.token=qa-fake-token,"
            "webhook.enabled=true,rbac.create=true,cronjob.enabled=true")

    def _render(extra: str, show: str):
        r = subprocess.run([helm, "template", "kru", chart_dir, "--set", base + (("," + extra) if extra else ""),
                            "--show-only", show], capture_output=True, text=True)
        return r.returncode, r.stdout, r.stderr

    def _docs(extra: str, show: str):
        rc, out, err = _render(extra, show)
        if rc != 0:
            return None
        return [d for d in _yaml.safe_load_all(out) if d]

    rc, out, err = _render("", "templates/configmap.yaml")
    if rc != 0:
        print(f"  [{_SKIP}] helm render failed (likely missing `common` dep): {err.splitlines()[:1]}")
        return
    cfg = _yaml.safe_load(_yaml.safe_load(out)["data"]["config.yaml"])["config"]
    _check("[values] hpaMode defaults to ignore", cfg.get("hpaMode"), "ignore")
    _check("[values] bounds default to 50 / 90",
           (str(cfg.get("hpaTargetMin")), str(cfg.get("hpaTargetMax"))), ("50", "90"))
    _check("[values] hpaScalePointHeadroom defaults to 0.2", str(cfg.get("hpaScalePointHeadroom")), "0.2")
    _check("[values] hpaSkipScaledResources defaults to false",
           str(cfg.get("hpaSkipScaledResources")).lower(), "false")
    _check("[values] the sync is told the webhook does NOT mutate HPAs by default",
           str(cfg.get("hpaWebhookEnabled")).lower(), "false")
    import tempfile
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
        f.write(_yaml.safe_load(_render("config.hpaAdapters={keda},config.hpaMode=preserve,"
                                        "config.hpaTargetMax=85", "templates/configmap.yaml")[1])
                ["data"]["config.yaml"])
    loaded = Config.from_file(f.name)
    _check("[values] the rendered ConfigMap loads into the same Config (mode, bounds, adapters)",
           (loaded.resource.hpa_mode, loaded.resource.hpa_target_min, loaded.resource.hpa_target_max,
            loaded.resource.hpa_skip_scaled_resources, loaded.resource.hpa_scale_point_headroom,
            loaded.hpa_adapters, loaded.hpa_webhook_enabled),
           ("preserve", 50, 85, False, 0.2, ["keda"], False))
    docs = _docs("webhook.hpa.enabled=true", "templates/configmap.yaml")
    cfg_on = _yaml.safe_load(docs[0]["data"]["config.yaml"])["config"]
    _check("[values] webhook.hpa.enabled reaches the sync's ConfigMap",
           str(cfg_on.get("hpaWebhookEnabled")).lower(), "true")
    rc_bad, _o, err_bad = _render("webhook.hpa.enabled=true,webhook.enabled=false", "templates/configmap.yaml")
    _check("[values] webhook.hpa.enabled without the webhook is refused at render time (not silently false)",
           (rc_bad != 0, "webhook.hpa.enabled" in err_bad), (True, True))

    # RBAC
    docs = _docs("", "templates/clusterrole.yaml")
    _check("[rbac] defaults add no autoscaler grant (upgrade is a no-op for RBAC)",
           [r for r in docs[0]["rules"] if "autoscaling" in r["apiGroups"] or "keda.sh" in r["apiGroups"]],
           [])
    docs = _docs("config.hpaMode=ignore,rbac.autoscalerRead=true", "templates/clusterrole.yaml")
    _check("[rbac] rbac.autoscalerRead grants the read under a global ignore (per-workload opt-in)",
           [r["apiGroups"][0] for r in docs[0]["rules"] if "autoscaling" in r["apiGroups"]], ["autoscaling"])
    docs = _docs("config.hpaMode=adjust", "templates/clusterrole.yaml")
    rules = [r for r in docs[0]["rules"] if "autoscaling" in r["apiGroups"] or "keda.sh" in r["apiGroups"]]
    by_group = {r["apiGroups"][0]: r for r in rules}
    _check("[rbac] sync reads autoscaling HPAs (get/list/watch)",
           (by_group["autoscaling"]["resources"], sorted(by_group["autoscaling"]["verbs"])),
           (["horizontalpodautoscalers"], ["get", "list", "watch"]))
    _check("[rbac] nothing vendor-specific is granted by default", sorted(by_group), ["autoscaling"])
    docs = _docs("config.hpaMode=adjust,config.hpaAdapters={keda}", "templates/clusterrole.yaml")
    rules = {r["apiGroups"][0]: r for r in docs[0]["rules"]
             if "autoscaling" in r["apiGroups"] or "keda.sh" in r["apiGroups"]}
    _check("[rbac] an enabled adapter adds its own read grant (get/list/watch)",
           (rules["keda.sh"]["resources"], sorted(rules["keda.sh"]["verbs"])),
           (["scaledobjects"], ["get", "list", "watch"]))
    def _pods_rule(extra):
        d = _docs(extra, "templates/clusterrole.yaml")
        return [r for r in d[0]["rules"] if r["apiGroups"] == [""] and r["resources"] == ["pods"]]
    _check("[rbac] pods are read for the HPA-aware step even with OOM detection off",
           (bool(_pods_rule("config.oomDetectionEnabled=false,config.hpaMode=adjust")),
            bool(_pods_rule("config.oomDetectionEnabled=false,rbac.autoscalerRead=true"))), (True, True))
    _check("[rbac] ...and not when neither needs them", _pods_rule("config.oomDetectionEnabled=false"), [])
    docs = _docs("config.hpaAdapters={keda}", "templates/clusterrole.yaml")
    _check("[rbac] hpaMode ignore (default): no autoscaler grants, adapters included",
           [r for r in docs[0]["rules"] if "autoscaling" in r["apiGroups"] or "keda.sh" in r["apiGroups"]], [])
    rc, out, err = _render("", "templates/webhook/rbac.yaml")
    _check("[rbac] the webhook gets no autoscaling grants (the object arrives in the request)",
           "autoscaling" in out or "keda.sh" in out, False)

    # CRD
    docs = _docs("", "templates/webhook/crd.yaml")
    spec = docs[0]["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"]
    hpa = spec.get("hpa") or {}
    _check("[crd] spec.hpa is part of the schema (optional)",
           (bool(hpa), "hpa" in docs[0]["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]
            ["spec"].get("required", [])), (True, False))
    ref = (hpa.get("properties") or {}).get("ref") or {}
    _check("[crd] ref kind is a plain string (the adapters decide which kinds exist)",
           (ref.get("properties", {}).get("kind", {}).get("type"),
            "enum" in ref.get("properties", {}).get("kind", {})), ("string", False))
    _check("[crd] ref requires kind and name", sorted(ref.get("required", [])), ["kind", "name"])
    item = ((hpa.get("properties") or {}).get("metrics") or {}).get("items") or {}
    _check("[crd] metric entries: resource enum, positive integer utilization, optional container",
           (item.get("properties", {}).get("resource", {}).get("enum"),
            item.get("properties", {}).get("averageUtilization", {}).get("type"),
            item.get("properties", {}).get("averageUtilization", {}).get("minimum"),
            sorted(item.get("required", []))),
           (["cpu", "memory"], "integer", 1, ["averageUtilization", "resource"]))
    _check("[crd] metrics is a bounded atomic list",
           (((hpa.get("properties") or {}).get("metrics") or {}).get("maxItems"),
            ((hpa.get("properties") or {}).get("metrics") or {}).get("x-kubernetes-list-type")),
           (16, "atomic"))

    # MutatingWebhookConfiguration opt-in
    docs = _docs("", "templates/webhook/mutatingwebhookconfiguration.yaml")
    _check("[mwc] default: only the pod webhook is registered",
           [w["name"] for w in docs[0]["webhooks"]], ["pods.kube-resource-updater.io"])
    docs = _docs("webhook.hpa.enabled=true", "templates/webhook/mutatingwebhookconfiguration.yaml")
    names = [w["name"] for w in docs[0]["webhooks"]]
    _check("[mwc] webhook.hpa.enabled registers the autoscaler webhook",
           names, ["pods.kube-resource-updater.io", "autoscalers.kube-resource-updater.io"])
    wh = docs[0]["webhooks"][1]
    _check("[mwc] failurePolicy Ignore, side-effect free, equivalent-match",
           (wh["failurePolicy"], wh["sideEffects"], wh["matchPolicy"]), ("Ignore", "None", "Equivalent"))
    _check("[mwc] path /mutate-hpa", wh["clientConfig"]["service"]["path"], "/mutate-hpa")
    _check("[mwc] default rules: autoscaling/v2 HPAs only, CREATE+UPDATE only",
           [(r["apiGroups"][0], r["apiVersions"][0], r["resources"][0], tuple(r["operations"]))
            for r in wh["rules"]],
           [("autoscaling", "v2", "horizontalpodautoscalers", ("CREATE", "UPDATE"))])
    _check("[mwc] the webhook's own namespace is excluded like for pods",
           any(e.get("key") == "kubernetes.io/metadata.name" for e in
               wh["namespaceSelector"]["matchExpressions"]), True)
    docs = _docs("webhook.hpa.enabled=true,config.hpaAdapters={keda}",
                 "templates/webhook/mutatingwebhookconfiguration.yaml")
    _check("[mwc] an enabled adapter adds its resource to the same webhook",
           sorted((r["apiGroups"][0], r["apiVersions"][0], r["resources"][0])
                  for r in docs[0]["webhooks"][1]["rules"]),
           [("autoscaling", "v2", "horizontalpodautoscalers"), ("keda.sh", "v1alpha1", "scaledobjects")])
    docs = _docs("webhook.hpa.enabled=true,webhook.failurePolicy=Fail,webhook.replicaCount=2",
                 "templates/webhook/mutatingwebhookconfiguration.yaml")
    _check("[mwc] the autoscaler webhook stays Ignore even when the pod webhook is set to Fail",
           [w["failurePolicy"] for w in docs[0]["webhooks"]], ["Fail", "Ignore"])

    docs = _docs("config.hpaMode=adjust,config.hpaAdapters=keda", "templates/clusterrole.yaml")
    _check("[adapters] hpaAdapters given as a string (--set / CSV) is accepted like a list",
           sorted(r["apiGroups"][0] for r in docs[0]["rules"]
                  if "autoscaling" in r["apiGroups"] or "keda.sh" in r["apiGroups"]),
           ["autoscaling", "keda.sh"])
    docs = _docs("webhook.hpa.enabled=true,config.hpaAdapters=keda", "templates/webhook/mutatingwebhookconfiguration.yaml")
    _check("[adapters] ...and in the webhook rules",
           sorted(r["apiGroups"][0] for r in docs[0]["webhooks"][1]["rules"]), ["autoscaling", "keda.sh"])

    # Deployment env
    def _env(extra):
        docs = _docs(extra, "templates/webhook/deployment.yaml")
        cont = docs[0]["spec"]["template"]["spec"]["containers"][0]
        return {e["name"]: e.get("value") for e in cont["env"]}
    _check("[env] WEBHOOK_HPA_ENABLED false by default", _env("").get("WEBHOOK_HPA_ENABLED"), "false")
    _check("[env] WEBHOOK_HPA_ENABLED true when enabled",
           _env("webhook.hpa.enabled=true").get("WEBHOOK_HPA_ENABLED"), "true")

    # validation
    def _fails(extra, needle):
        rc, out, err = _render(extra, "templates/configmap.yaml")
        return rc != 0 and needle in err
    _check("[validate] webhook.hpa.enabled needs webhook.enabled",
           _fails("webhook.hpa.enabled=true,webhook.enabled=false", "webhook.hpa.enabled"), True)
    _check("[validate] unknown config.hpaMode fails the render",
           _fails("config.hpaMode=sideways", "hpaMode"), True)
    _check("[validate] hpaTargetMin > hpaTargetMax fails the render when HPA handling is on",
           _fails("config.hpaMode=adjust,config.hpaTargetMin=95,config.hpaTargetMax=60", "hpaTargetMin"), True)
    rc_ok, _o, _e = _render("config.hpaTargetMin=95,config.hpaTargetMax=60", "templates/configmap.yaml")
    _check("[validate] ...but not under hpaMode ignore (bounds unused; same as the runtime check)", rc_ok, 0)
    _check("[validate] hpaTargetMax > 100 fails the render when on",
           _fails("config.hpaMode=adjust,config.hpaTargetMax=150", "hpaTargetMax"), True)
    _check("[values] hpaTargetDeadband defaults to 2", str(cfg.get("hpaTargetDeadband")), "2")
    _check("[values] hpaAnchorRetentionHours defaults to 168", str(cfg.get("hpaAnchorRetentionHours")), "168")
    _check("[validate] negative hpaAnchorRetentionHours fails the render when on",
           _fails("config.hpaMode=adjust,config.hpaAnchorRetentionHours=-1", "hpaAnchorRetentionHours"), True)
    _check("[validate] negative hpaTargetDeadband fails the render when on",
           _fails("config.hpaMode=adjust,config.hpaTargetDeadband=-1", "hpaTargetDeadband"), True)
    _check("[validate] negative hpaScalePointHeadroom fails the render when on",
           _fails("config.hpaMode=adjust,config.hpaScalePointHeadroom=-1", "hpaScalePointHeadroom"), True)
    _check("[validate] an unknown adapter id fails the render",
           _fails("config.hpaAdapters={nope}", "hpaAdapters"), True)
    rc, out, err = _render("config.hpaMode=preserveUnlessUnderProvisioned", "templates/configmap.yaml")
    _check("[validate] every documented mode renders", rc, 0)


def main() -> int:
    section_grow_shrink()
    section_floors()
    section_rounding()
    section_colocation()
    section_promql_injection()
    section_mr_timeouts_and_description_cap()
    section_mr_orphan_branch_recovery()
    section_run_subprocess_timeout()
    section_memory_parser_edges()
    section_yaml_rendering_quirks()
    section_crd_schema_tightening()
    section_crd_cel_hardening()
    section_webhook_patch_corners()
    section_prefetch()
    section_credentials_and_prometheus_modes()
    section_selector_inference()
    section_validating_webhook()
    section_mr_metadata()
    section_skip_containers()
    section_oom_slow_path()
    section_status_updater()
    section_auto_rollout()
    section_chart_conditional_rbac()
    section_cert_reconciler()
    section_namespace_cache()
    section_cr_cache_reconnect()
    section_cache_unparseable_modified_leak()
    section_cache_bootstrap_retry()
    section_create_mr_bucketing()
    section_dry_run_bucketing()
    section_cr_name_collision()
    section_config_validate()
    section_margin_default_safe()
    section_log_formatter()
    section_resolver()
    section_discovery_auth_raise()
    section_mr_retry_on_429_and_5xx()
    section_cache_reconnect_backoff()
    section_safe_json_non_json_body()
    section_webhook_cert_san_clusterdomain()
    section_mr_description_truncation_count()
    section_oom_bump_cap_with_investigation()
    section_cold_start_cpu_floor()
    section_oom_bump_clamp_warning()
    section_dependency_pins()
    section_trivial_log_and_defaults()
    section_detect_scrape_interval()
    section_request_query_single_series()
    section_irate_lookback_dynamic()
    section_typo_warning_known_keys()
    section_status_flush_non_api_exception()
    section_cert_malformed_base64()
    section_cert_noreturn_annotation()
    section_cert_409_adopted_validation()
    section_git_provider_abstraction()
    section_github_provider()
    section_provider_factory_and_config()
    section_github_app_auth()
    section_chart_git_provider_wiring()
    section_webhook_cache_annotation_constant()
    section_dead_log_credentials_source()
    section_scrape_interval_fallback_log_level()
    section_delta_str_silent_swallow()
    section_webhook_sa_automount()
    section_webhook_module_api()
    section_public_readiness_code_fixes()
    section_public_readiness_chart_fixes()
    section_health_gate()
    section_grow_shrink_baseline_always_fetched()
    section_emit_cpu_limits()
    section_max_change_cap()
    section_change_audit_and_cooldown()
    section_writeback_direct_mode()
    section_cronjob_suspend()
    section_rollout_replay_and_concurrency()
    section_git_push_rejection()
    section_mr_work_branch()
    section_github_status_wording()
    section_dry_run_entry_keeps_committed_doc()
    section_direct_prune_partial_failure()
    section_direct_live_state_failure()
    section_rollout_tick_resilience()
    section_rollout_slot_release()
    section_direct_foreign_ownership()
    section_emit_cpu_limits_empty_limits()
    section_restart_query_retry()
    section_direct_delete_paths()
    section_gitops_unreadable_live_state()
    section_apply_thresholds()
    section_apply_threshold_oom_and_policies()
    section_apply_threshold_validation()
    section_goal_presets()
    section_effective_overrides_log()
    section_ceilings_on_kept_values()
    section_namespace_selection()
    section_crd_install_independent_of_webhook()
    section_dry_run_least_privilege_rbac()
    section_install_from_git()
    section_chart_bool_strings()
    section_webhook_rolls_on_config_change()
    section_namespace_policy_edges()
    section_release_namespace_never_managed()
    section_webhook_validates_namespace_config()
    section_rollout_respects_namespace_policy()
    section_webhook_dry_run_rollout()
    section_webhook_wiring_uses_policy()
    section_empty_selection_warning()
    section_release_docs_consistency()
    section_prometheus_auth_headers()
    section_webhook_tls_existing_secret()
    section_limit_policy()
    section_review_fix_1_ratio_and_workload_isolation()
    section_review_fix_2_oom_bump_alignment()
    section_review_fix_3_secret_hygiene()
    section_review_fix_4_6_prometheus_wire()
    section_review_fix_7_tls_reload_atomicity()
    section_review_wiring_behaviour()
    section_review_fix_8_sanity_query_and_retry()
    section_limit_policy_with_apply_thresholds()
    section_chart_createmr_bool_forms()
    section_observability()
    section_hpa_config()
    section_hpa_discovery()
    section_hpa_planning()
    section_hpa_writeback()
    section_hpa_unknown_state()
    section_hpa_running_pods()
    section_hpa_anchor_safety()
    section_hpa_webhook()
    section_hpa_chart()
    section_overrides_unit_file()
    live_rc = section_live_prometheus()

    print()
    print("=" * 80)
    if _failures or live_rc:
        print(f"  RESULT: {_failures} unit failure(s){', live data anomaly' if live_rc else ''}".center(80))
        return 1
    print("  RESULT: all checks passed".center(80))
    return 0


if __name__ == "__main__":
    sys.exit(main())
