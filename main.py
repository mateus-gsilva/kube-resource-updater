#!/usr/bin/env python3
"""
kube-resource-updater — reads resource usage from Prometheus and writes
CPU/memory requests and limits back to Git as ResourceOverride CRs.

Commands:
  check-prometheus  Test connectivity to the configured / discovered Prometheus
  sync              Discover opted-in namespaces, compute recommendations,
                      write ResourceOverride CRs to git
  explain           Read-only: print the decision (inputs, every guard, final
                      value) for one workload: explain <namespace>/<workload>
  webhook           Run the mutation admission webhook (long-running; reads
                      ResourceOverride CRs and patches pod resources at admission time)

Opt-in (single source of truth):
  Annotation `kube-resource-updater.enabled: "true"` on the Namespace.

Per-namespace and per-workload tunables are annotations of the same form
(see src/overrides.py for the full key list). Hierarchy: helm defaults <
namespace annotations < workload annotations.

Environment variables:
  GIT_TOKEN         Git provider token (required for sync when createMr is
                    on; GITLAB_TOKEN remains as a deprecated alias)
  CONFIG_FILE       Override the ConfigMap mount path (default:
                    /etc/kube-resource-updater/config.yaml)
"""
import argparse
import dataclasses
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from kubernetes import client

from src import log as _log_module
from src import runstats as _runstats
from src import telemetry as _telemetry
from src.config import Config
from src.discovery import list_enabled_namespaces
from src.k8s import load_config
from src.namespaces import NamespacePolicy
from src.overrides import is_workload_skipped, resolve_for_workload, resolve_skip_containers
from src.prometheus import (
    _safe_exc, check_connectivity, configure_request_auth, configure_scrape_interval, probe_data_access,
)
from src.workload import WorkloadRecommendation, list_workloads
from src.writeback import log_git_credentials_state
from src.writeback_webhook import GitPushError, write_back_webhook_all
from src.git_provider import build_provider

_log = _log_module.get(__name__)


def _read_pod_namespace() -> "str | None":
    """Return the pod's own namespace from the projected service account, or None.

    The webhook always runs as a pod, so this file is the canonical source.
    Outside the cluster (`python main.py webhook` for local dev) the file is
    absent — caller falls back to a default.
    """
    try:
        return Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace").read_text().strip()
    except OSError:
        return None


# --------------------------------------------------------------------------- #
# Helpers                                                                      #
# --------------------------------------------------------------------------- #


def _effective_gitlab_url(gitlab_url: str, repo_url: str) -> str:
    """Return the effective GitLab base URL.

    When ``config.gitlab_url`` is set (the common case), return it directly.
    When empty, infer the scheme + host from the repo_url (same heuristic
    that write_back_webhook_all applied pre-Phase-1 refactor).
    """
    if gitlab_url:
        return gitlab_url
    from urllib.parse import urlparse
    parsed = urlparse(repo_url)
    return f"{parsed.scheme}://{parsed.netloc}"


def _resolve_prometheus_url(cfg: Config) -> str:
    """Return the explicit `config.prometheusUrl` and log it once.

    Auto-discovery (k8s service-DNS in `monitoring` + Prometheus CR
    `externalUrl` fallback) was dropped The chart's
    `templates/validate.yaml` fails `helm install` when `prometheusUrl`
    is empty, and `Config.validate` mirrors that check at runtime for
    hand-edited ConfigMap drift — so reaching this function with an
    empty URL is a hard error path. We still log nothing and return
    empty so the caller's `_log.error` can surface the configuration
    issue without duplicating the message.
    """
    if cfg.prometheus_url:
        _log.info("[prometheus] using %s", cfg.prometheus_url,
                  extra={"prometheus_url": cfg.prometheus_url})
    return cfg.prometheus_url


def _configure_prometheus_access(cfg: Config) -> None:
    """Apply the configured Prometheus headers/auth to every Prometheus call.

    Logs header NAMES and the auth scheme only — never a value.
    """
    configure_request_auth(
        headers=cfg.prometheus_headers,
        bearer_token=cfg.prometheus_bearer_token,
        basic_username=cfg.prometheus_basic_username,
        basic_password=cfg.prometheus_basic_password,
    )
    auth = ("bearer" if cfg.prometheus_bearer_token
            else "basic" if cfg.prometheus_basic_username else "none")
    if cfg.prometheus_headers or auth != "none":
        _log.info("[prometheus] request headers: %s; auth: %s",
                  ", ".join(sorted(cfg.prometheus_headers)) or "none", auth)
    configure_scrape_interval(cfg.prometheus_scrape_interval)
    if cfg.prometheus_scrape_interval:
        _log.info("[prometheus] scrape interval fixed at %s (config.scrapeInterval); "
                  "detection skipped", cfg.prometheus_scrape_interval)


# Pauses before each retry of the preflight: 1 attempt + 3 retries, so a blip
# at CronJob start (Prometheus or a proxy restarting) does not fail the run.
PREFLIGHT_BACKOFF_SECONDS = (2, 5, 10)


def _prometheus_preflight(cfg: Config) -> int:
    """Fail loudly when the Prometheus URL answers but holds no data for us.

    A wrong or missing multi-tenant header yields HTTP 200 with an empty
    result, which the per-container queries would silently treat as "no
    history". Transient failures are retried with backoff; rejected
    credentials and redirects are definitive. 0 = go, 1 = abort the sync
    (nothing is written).
    """
    attempts = len(PREFLIGHT_BACKOFF_SECONDS) + 1
    for attempt in range(attempts):
        ok, detail, retryable = probe_data_access(cfg.prometheus_url, cfg.prometheus_sanity_query)
        if ok:
            return 0
        if not retryable or attempt == attempts - 1:
            break
        pause = PREFLIGHT_BACKOFF_SECONDS[attempt]
        _log.warning("[prometheus] data-access check failed (%s) — retrying in %ds (%d/%d)",
                     detail, pause, attempt + 1, attempts - 1)
        time.sleep(pause)
    _log.error("[prometheus] data-access check failed for %s: %s — aborting the sync before "
               "anything is written", cfg.prometheus_url, detail)
    return 1


def _log_global_config(cfg: Config) -> None:
    """Log all active global config values once at startup."""
    rc = cfg.resource
    _log.info(
        "[config] cpu: p=%d%%  req-win=%s  lim-win=%s  margin=%d%%  "
        "floor=%s  ceil=%s  mult=%.1fx",
        round(rc.cpu_percentile * 100),
        rc.cpu_request_window, rc.cpu_limit_window,
        round(rc.effective_cpu_request_margin * 100),
        f"{rc.min_cpu_request_m}m"  if rc.min_cpu_request_m  else "off",
        f"{rc.max_cpu_request_m}m"  if rc.max_cpu_request_m  else "off",
        rc.cpu_limit_multiplier,
    )
    _log.info(
        "[config] mem: p=%d%%  req-win=%s  lim-win=%s  margin=%d%%  "
        "floor=%s  ceil=%s  mult=%.1fx",
        round(rc.mem_percentile * 100),
        rc.mem_request_window, rc.mem_limit_window,
        round(rc.effective_mem_request_margin * 100),
        f"{rc.min_memory_request_mi}Mi"  if rc.min_memory_request_mi  else "off",
        f"{rc.max_memory_request_mi}Mi"  if rc.max_memory_request_mi  else "off",
        rc.memory_limit_multiplier,
    )
    flags = []
    if cfg.grow_only:     flags.append("growOnly=true")
    if cfg.shrink_only:   flags.append("shrinkOnly=true")
    if cfg.dry_run:       flags.append("dryRun=true")
    if rc.hpa_mode != "ignore": flags.append(f"hpaMode={rc.hpa_mode}")
    if cfg.is_direct:     flags.append("writebackMode=direct")
    elif not cfg.create_mr: flags.append("createMr=false")
    if rc.round_values:   flags.append("roundValues=true")
    if rc.effective_cpu_limit_policy != "compute":
        flags.append(f"cpuLimitPolicy={rc.effective_cpu_limit_policy}")
    if rc.effective_memory_limit_policy != "compute":
        flags.append(f"memoryLimitPolicy={rc.effective_memory_limit_policy}")
    if flags:
        _log.info("[config] flags: %s", "  ".join(flags))


def _fmt_workload_list(names: list[str], limit: int = 4) -> str:
    if len(names) <= limit:
        return ", ".join(names)
    return ", ".join(names[:limit]) + f", +{len(names) - limit} more"


def _log_effective_overrides(rec: WorkloadRecommendation, eff: Config, base: Config) -> None:
    """Log per-workload values that differ from the cluster default.

    Intentionally compact — one line per workload, only fields that actually
    diverged. The `[ns]` / `[workload]` source tag is approximate (we'd have
    to re-merge to know exactly), so this groups them under `[override]`.
    """
    rc, brc = eff.resource, base.resource
    parts: list[str] = []
    for name, val, dval, fmt in [
        ("cpuGoal",          rc.cpu_goal,                 brc.cpu_goal,                str),
        ("memGoal",          rc.mem_goal,                 brc.mem_goal,                str),
        ("cpuPercentile",    rc.cpu_percentile,           brc.cpu_percentile,          lambda v: f"{round(v*100)}%"),
        ("memPercentile",    rc.mem_percentile,           brc.mem_percentile,          lambda v: f"{round(v*100)}%"),
        ("cpuRequestWindow", rc.cpu_request_window,       brc.cpu_request_window,      str),
        ("memRequestWindow", rc.mem_request_window,       brc.mem_request_window,      str),
        ("cpuLimitWindow",   rc.cpu_limit_window,         brc.cpu_limit_window,        str),
        ("memLimitWindow",   rc.mem_limit_window,         brc.mem_limit_window,        str),
        ("marginFraction",   rc.margin_fraction,          brc.margin_fraction,         lambda v: f"{round(v*100)}%"),
        # Effective request margins: shows a goal-derived or per-type margin
        # that marginFraction alone would not reveal.
        ("cpuReqMargin",     rc.effective_cpu_request_margin, brc.effective_cpu_request_margin,
         lambda v: f"{round(v*100)}%"),
        ("memReqMargin",     rc.effective_mem_request_margin, brc.effective_mem_request_margin,
         lambda v: f"{round(v*100)}%"),
        ("cpuLimitMult",     rc.cpu_limit_multiplier,     brc.cpu_limit_multiplier,    lambda v: f"{v:.1f}x"),
        ("memLimitMult",     rc.memory_limit_multiplier,  brc.memory_limit_multiplier, lambda v: f"{v:.1f}x"),
        ("growOnly",         eff.grow_only,               base.grow_only,              str),
        ("shrinkOnly",       eff.shrink_only,             base.shrink_only,            str),
        ("createMr",         eff.create_mr,               base.create_mr,              str),
        ("dryRun",           eff.dry_run,                 base.dry_run,                str),
        ("emitCpuLimits",    rc.emit_cpu_limits,          brc.emit_cpu_limits,         str),
        ("maxChangePct",     rc.max_change_percent,       brc.max_change_percent,      lambda v: f"{v:g}%"),
        ("cooldownHours",    rc.cooldown_hours,           brc.cooldown_hours,          lambda v: f"{v:g}h"),
        ("minCpuChange",     (rc.min_cpu_change_m, rc.min_cpu_change_percent),
         (brc.min_cpu_change_m, brc.min_cpu_change_percent), lambda v: f"{v[0]}m/{v[1]:g}%"),
        ("minMemoryChange",  (rc.min_memory_change_mi, rc.min_memory_change_percent),
         (brc.min_memory_change_mi, brc.min_memory_change_percent), lambda v: f"{v[0]}Mi/{v[1]:g}%"),
        ("cpuLimitPolicy",   rc.effective_cpu_limit_policy,    brc.effective_cpu_limit_policy,    str),
        ("memoryLimitPolicy", rc.effective_memory_limit_policy, brc.effective_memory_limit_policy, str),
        ("limitRaiseRatio",  rc.limit_raise_ratio,        brc.limit_raise_ratio,       lambda v: f"{v:g}x"),
        ("hpaMode",          rc.hpa_mode,                 brc.hpa_mode,                str),
        ("hpaTargetMin",     rc.hpa_target_min,           brc.hpa_target_min,          lambda v: f"{v}%"),
        ("hpaTargetMax",     rc.hpa_target_max,           brc.hpa_target_max,          lambda v: f"{v}%"),
        ("hpaSkipScaled",    rc.hpa_skip_scaled_resources, brc.hpa_skip_scaled_resources, str),
        ("hpaHeadroom",      rc.hpa_scale_point_headroom, brc.hpa_scale_point_headroom, lambda v: f"{v:g}"),
        ("hpaLoadSignal",    rc.hpa_headroom_load_signal, brc.hpa_headroom_load_signal, str),
        ("hpaScaleOutFloor", rc.hpa_scale_out_floor_window, brc.hpa_scale_out_floor_window,
         lambda v: v or "off"),
        ("memPeak",          (rc.mem_peak_window, rc.mem_peak_margin),
         (brc.mem_peak_window, brc.mem_peak_margin), lambda v: f"{v[0] or 'off'}/+{round(v[1]*100)}%"),
        ("memNearMiss",      (rc.mem_near_miss_percent, rc.mem_near_miss_signal),
         (brc.mem_near_miss_percent, brc.mem_near_miss_signal), lambda v: f"{v[0]:g}%/{v[1]}"),
        ("oomFloorDecayEvery", rc.oom_floor_decay_step_interval_hours, brc.oom_floor_decay_step_interval_hours,
         lambda v: f"{v:g}h"),
        ("cpuThrottleMaxBumps", rc.cpu_throttle_max_bumps, brc.cpu_throttle_max_bumps, str),
        ("oomFloorDecay",    (rc.oom_floor_decay_days, rc.oom_floor_decay_step_percent),
         (brc.oom_floor_decay_days, brc.oom_floor_decay_step_percent), lambda v: f"{v[0]:g}d/{v[1]:g}%"),
        ("cpuThrottle",      (rc.cpu_throttle_threshold_percent, rc.cpu_throttle_bump_factor),
         (brc.cpu_throttle_threshold_percent, brc.cpu_throttle_bump_factor), lambda v: f"{v[0]:g}%/x{v[1]:g}"),
        ("cpuThrottleDecay", rc.cpu_throttle_floor_decay_days, brc.cpu_throttle_floor_decay_days, lambda v: f"{v:g}d"),
    ]:
        if val != dval:
            parts.append(f"{name}={fmt(val)}")
    if parts:
        _log.info("    %s/%s [override]: %s", rec.namespace, rec.target_name, "  ".join(parts))


# --------------------------------------------------------------------------- #
# Commands                                                                     #
# --------------------------------------------------------------------------- #

def cmd_check_prometheus(_args: argparse.Namespace) -> int:
    cfg = Config.load()
    _log_module.setup(level=cfg.log_level, fmt=cfg.log_format, color=cfg.log_color)
    load_config()

    if not cfg.prometheus_url:
        _log.warning("No Prometheus URL configured (set config.prometheusUrl in chart values).")
        return 1
    _resolve_prometheus_url(cfg)
    cfg.validate_prometheus_access()
    _configure_prometheus_access(cfg)
    status = check_connectivity(cfg.prometheus_url, cfg.prometheus_sanity_query)
    level = _log.info if status.startswith("OK") else _log.warning
    level("[check] %s: %s", cfg.prometheus_url, status)
    return 0 if status.startswith("OK") else 1


def _warn_if_managed_crs_remain(owner: str = "") -> None:
    """An empty namespace selection prunes nothing, on purpose: a mistyped list or
    a transient API failure must not wipe every CR in one run. Say so when tool-owned
    CRs are still in the cluster, so a deselection that was meant to clean up does
    not look like it worked.

    With a release `owner` only the CRs carrying that owner label count: another
    release's CRs are not this release's to report. A CR written by <= 0.3.1 (no owner
    label) cannot be told apart from another release's, so it is never pruned; it is
    reported on its own line instead. With no `owner` (identity unknown) only ownerless
    CRs count as this release's."""
    from kubernetes.client.rest import ApiException
    from src.owner import OWNER_LABEL
    from src.writeback_webhook import MANAGED_BY_LABEL, MANAGED_BY_VALUE
    try:
        items = (client.CustomObjectsApi().list_cluster_custom_object(
            "kube-resource-updater.io", "v1", "resourceoverrides",
            label_selector=f"{MANAGED_BY_LABEL}={MANAGED_BY_VALUE}") or {}).get("items") or []
    except ApiException as exc:
        _log.debug("[discovery] could not list managed ResourceOverrides: %s", exc)
        return
    except Exception as exc:  # noqa: BLE001 — best-effort warning; never fail the sync
        _log.debug("[discovery] could not list managed ResourceOverrides: %s",
                   type(exc).__name__)
        return
    def _owner_of(i):
        return ((i.get("metadata") or {}).get("labels") or {}).get(OWNER_LABEL)
    legacy = [i for i in items if not _owner_of(i)]
    items = [i for i in items if _owner_of(i) == owner] if owner else legacy
    if owner and legacy:
        _log.warning(
            "[discovery] %d legacy ResourceOverride(s) without an owner label outside the selection "
            "are left alone — delete or relabel them (kubectl label resourceoverride <name> "
            "-n <namespace> %s=<owner> --overwrite).", len(legacy), OWNER_LABEL)
    if not items:
        return
    namespaces = {(i.get("metadata") or {}).get("namespace") for i in items}
    _log.warning(
        "[discovery] no namespace is selected, but %d managed ResourceOverride(s) remain in %d "
        "namespace(s). An empty selection prunes nothing (intentional: a mistyped list or an API "
        "blip must not wipe every CR). If you meant to deselect everything, delete them yourself; "
        "otherwise check config.includeNamespaces / defaultEnabled and the namespace annotations.",
        len(items), len(namespaces))


def cmd_explain(args: argparse.Namespace) -> int:
    """Print the decision a sync would make for one workload. Read-only."""
    from src.explain import run_explain

    cfg = Config.load()
    # stdout is the answer (and `--json` is machine-readable): logs go to stderr.
    _log_module.setup(level=cfg.log_level, fmt=cfg.log_format, color=cfg.log_color, stream=sys.stderr)
    if not cfg.prometheus_url:
        _log.error("explain needs config.prometheusUrl (CONFIG_FILE, or the chart's ConfigMap).")
        return 1
    # Same Prometheus access as the sync: headers, bearer / basic credentials.
    cfg.validate_prometheus_access()
    _configure_prometheus_access(cfg)
    load_config()
    return run_explain(
        args.target, cfg,
        apps_api=client.AppsV1Api(), batch_api=client.BatchV1Api(),
        core_api=client.CoreV1Api(), custom_api=client.CustomObjectsApi(),
        as_json=getattr(args, "json", False),
    )


def cmd_sync(args: argparse.Namespace) -> int:
    """One observed sync run: run id on every log line, spans, end-of-run metric push."""
    if getattr(args, "explain", None):
        args.target, args.json = args.explain, False
        return cmd_explain(args)
    return _runstats.observed_sync(lambda: _cmd_sync(args))


def _cmd_sync(args: argparse.Namespace) -> int:
    cfg = Config.load()
    _log_module.setup(level=cfg.log_level, fmt=cfg.log_format, color=cfg.log_color)

    # Merge CLI flag overrides into cfg BEFORE validate() so the effective
    # state is what validate() sees.  The --mr flag overrides the helm-level
    # createMr default; if the ConfigMap has createMr=False (the safe
    # default) and the operator passes --mr without a token, validate()
    # would have passed on the pre-mutation state and the first MR attempt
    # would crash with 401 after the push already committed.
    if args.mr is not None:
        cfg.create_mr = args.mr

    # Fail fast on missing required config (CR write-back target). The chart's
    # `required` template enforces this at install time too — this re-check
    # protects against a hand-edited ConfigMap drifting past that gate.
    cfg.validate()
    _runstats.configure_run(writeback_mode=cfg.writeback_mode, dry_run=cfg.dry_run)

    if cfg.is_direct:
        _log.info("[direct] writebackMode=direct — ResourceOverrides are server-side "
                  "applied to the cluster API; no git repository is used")
    else:
        log_git_credentials_state(
            repo_url=cfg.cr_writeback.repo_url,
            git_token=cfg.git_token,
            git_provider=cfg.git_provider,
            git_username=cfg.git_username,
            app_configured=bool(
                cfg.git_app_id and cfg.git_installation_id and cfg.git_app_private_key
            ),
        )
    _log_global_config(cfg)

    load_config()

    # `[prometheus]` log line stays in the pre-phase context so it lands
    # with [git] / [config] as part of the startup preamble. The URL must
    # already be set in cfg (Config.validate enforces this at startup; the
    # chart's validate.yaml mirrors the check at helm-install time).
    _resolve_prometheus_url(cfg)
    _configure_prometheus_access(cfg)

    # Three explicit phases — `phase_ctx` sets the JSON `phase` field on every
    # record emitted inside the block. The text-mode banner (a colored
    # capitalized word) is emitted by `log_phase_banner` at the top of each
    # block so the operator sees one transition marker per phase instead of
    # a per-line `[<phase>]` prefix.
    # Listing happens BEFORE the banner so the banner can include
    # `(N ns, M wl)` as a subtitle — the operator sees the cluster's
    # opt-in shape in one glance instead of having to count the listed
    # `=== ns ===` blocks. The contextvar is set inside the with-block
    # so the JSON `phase=discovery` field still applies to all the
    # listing log lines below (the banner itself is emitted from inside
    # the block too).
    with _log_module.phase_ctx("discovery"):
        # 1. Find namespaces opted in via annotation or selected by config
        #    (includeNamespaces / defaultEnabled, minus excludeNamespaces).
        targets = list_enabled_namespaces(policy=NamespacePolicy.from_config(cfg))
        _runstats.note_namespaces(len(targets))
        if not targets:
            _log_module.log_phase_banner(_log, "discovery")
            _log.info("No namespaces selected: none carries the annotation "
                      "'kube-resource-updater.enabled: \"true\"' and none is selected by "
                      "config.includeNamespaces / config.defaultEnabled.")
            _log.info("Opt a Namespace in with:")
            _log.info("  metadata.annotations: kube-resource-updater.enabled: \"true\"")
            _log.info("or list it in config.includeNamespaces.")
            _warn_if_managed_crs_remain(cfg.owner)
            return 0

        # 2. List workloads in each opted-in namespace.
        apps_api = client.AppsV1Api()
        batch_api = client.BatchV1Api()
        discovery_failed: set[str] = set()
        workloads = list_workloads(apps_api, [t.name for t in targets], batch_api=batch_api,
                                   failed_namespaces=discovery_failed)
        _runstats.note_discovered(workloads)
        for _ns in sorted(discovery_failed):
            _runstats.namespace_issue(_ns, "discovery_failed")

        if not workloads:
            _log_module.log_phase_banner(_log, "discovery",
                                          subtitle=f"{len(targets)} ns, 0 wl")
            _log.info("Opted-in namespaces (%d) have no Deployments, StatefulSets, DaemonSets, or CronJobs.",
                      len(targets), extra={"namespace_count": len(targets), "workload_count": 0})
            return 0

        # Banner now that ns + wl counts are known.
        _log_module.log_phase_banner(
            _log, "discovery",
            subtitle=f"{len(targets)} ns, {len(workloads)} wl",
        )

        # 3. Resolve effective Config per workload, filter conflicts and skips.
        ns_by_name = {t.name: t for t in targets}
        pairs: list[tuple[WorkloadRecommendation, Config]] = []
        resolve_errors: list[tuple[str, str]] = []

        for i, ns in enumerate(sorted(ns_by_name)):
            ns_workloads = [w for w in workloads if w.namespace == ns]
            # Blank line BETWEEN namespace blocks, not BEFORE the first one
            # (the banner's trailing blank already supplies that separation
            # so emitting another here would produce a double-blank).
            if i > 0:
                _log.info("")
            _log.info("=== %s ===  (workloads=%d)", ns, len(ns_workloads),
                      extra={"namespace": ns, "workload_count": len(ns_workloads)})
            for rec in sorted(ns_workloads, key=lambda w: w.target_name):
                if is_workload_skipped(rec.annotations):
                    _log.info("[SKIP] %s/%s: kube-resource-updater.skip=true",
                              rec.namespace, rec.target_name,
                              extra={"namespace": rec.namespace, "workload": rec.target_name,
                                     "status": "skip", "reason": "annotation_skip"})
                    _runstats.workload_skipped(rec.namespace, "annotation_skip")
                    continue
                try:
                    eff = resolve_for_workload(
                        cfg,
                        ns_by_name[rec.namespace].annotations,
                        rec.annotations,
                        namespace_name=rec.namespace,
                        workload_name=rec.target_name,
                    )
                    # Resolve skipContainers through the same hierarchy. Stashed on
                    # `rec` so the writeback layer (which already accepts (rec, cfg)
                    # tuples) can read it without a signature change. Init
                    # containers were never on `rec.containers` to begin with, so no
                    # explicit init filter is needed here.
                    rec.skip_containers = resolve_skip_containers(
                        cfg.skip_containers,
                        ns_by_name[rec.namespace].annotations,
                        rec.annotations,
                    )
                    if rec.init_container_names:
                        _log.info(
                            "  %s/%s skipping init containers: %s",
                            rec.namespace, rec.target_name,
                            ", ".join(rec.init_container_names),
                        )
                    # Note: growOnly + shrinkOnly used to SKIP the
                    # workload here. That had a hidden cost: SKIP removes the
                    # workload from `entries` → the CR file rebuild drops its doc
                    # → ArgoCD prunes the CR → admission webhook stops patching
                    # the workload's pods → pods fall back to deployment-spec
                    # resources. Almost certainly NOT what the operator intended
                    # when setting both flags to true — that combination reads as
                    # "freeze this workload, don't change its values" not as
                    # "stop managing this workload entirely." The workload now
                    # flows through normally; _build_containers_payload writes a
                    # CR identical to what's already in the apiserver (because
                    # grow/shrink with old_res from apiserver returns old_res for
                    # every field), the WARNING for freeze is logged there.
                    _log.info("  %s  containers=%d", rec.target_name, len(rec.containers),
                              extra={"namespace": rec.namespace, "workload": rec.target_name,
                                     "container_count": len(rec.containers)})
                    _log_effective_overrides(rec, eff, cfg)
                    pairs.append((rec, eff))
                except Exception as exc:  # noqa: BLE001 — isolate one workload from the run
                    # Same isolation as the per-workload build in the write-back:
                    # one workload whose overrides cannot be resolved (annotations,
                    # goal presets, thresholds, limit policy) must not abort the
                    # run. It stays in the set as a dry-run placeholder, so its
                    # committed CR is carried forward and never read as "gone".
                    _log.error(
                        "[workload-error] %s/%s: could not resolve its overrides (%s: %s) — "
                        "skipped this sync; its committed CR is left as it is",
                        rec.namespace, rec.target_name, type(exc).__name__, _safe_exc(exc),
                        extra={"namespace": rec.namespace, "workload": rec.target_name,
                               "status": "error"},
                    )
                    resolve_errors.append((rec.namespace, rec.target_name))
                    rec.resolve_failed = True
                    pairs.append((rec, dataclasses.replace(cfg, dry_run=True)))

        if not pairs:
            _log.info("No eligible workloads after annotation filtering.")
            return 0

        if not cfg.prometheus_url:
            # Defence-in-depth: Config.validate at startup AND the chart's
            # validate.yaml at render-time both gate this. Reaching here
            # means a hand-edited ConfigMap drifted past both — log and
            # exit non-zero so the CronJob's restartPolicy doesn't paper
            # over the misconfiguration.
            _log.error(
                "[prometheus] config.prometheusUrl is empty — cannot compute "
                "recommendations. Set it in the chart values; the chart's "
                "validate.yaml normally catches this at helm install time."
            )
            return 1

    with _log_module.phase_ctx("recommend"):
        _log_module.log_phase_banner(_log, "recommend")
        # Prove the Prometheus URL + credentials can read data BEFORE any
        # recommendation or write-back work (empty-tenant guard).
        if _prometheus_preflight(cfg):
            return 1
        # 4. OOM-aware. When enabled, fetch the live state
        # (annotations from existing CRs) AND scan pods for fresh OOM events.
        # Per-workload eligibility resolves through the same hierarchy as the
        # other annotation-driven knobs (helm < ns < workload).
        oom_state_lookup: dict = {}
        oom_events_lookup: dict = {}
        oom_eligibility_lookup: dict = {}
        oom_floor_enabled_lookup: dict = {}
        oom_floor_reset_lookup: dict = {}
        opt_in_namespaces = [t.name for t in targets]

        # 4a. Sample-quality gates. Resolved per workload through the same
        # hierarchy as the OOM knobs. When the gate holds a workload, the
        # write-back layer re-emits the values already committed to its CR.
        from src.writeback_webhook import resolve_workload_policy
        policies = {
            (rec.namespace, rec.target_name): resolve_workload_policy(
                cfg, ns_by_name[rec.namespace].annotations, rec.annotations)
            for rec, _ in pairs
        }
        health_gate_lookup = {k: p.health_gate_enabled for k, p in policies.items()}

        # The live CR state is the baseline for every policy that compares a
        # new recommendation against what pods are admitted with today:
        # growOnly / shrinkOnly, the health-gate hold, OOM dedupe and floors.
        # Fetched unconditionally — gating it on OOM detection or the health
        # gate turned growOnly / shrinkOnly into a silent no-op whenever both
        # of those were disabled.
        from src.writeback_webhook import ResourceOverrideCrdMissing, fetch_oom_state
        co_api = client.CustomObjectsApi()
        live_state_failed: set[str] = set()
        try:
            oom_state_lookup = fetch_oom_state(co_api, opt_in_namespaces,
                                               failed_namespaces=live_state_failed)
        except ResourceOverrideCrdMissing as exc:
            # One clear error and a failed Job, not a warning per namespace.
            _log.error("[crd] %s", exc)
            return 1
        for _ns in sorted(live_state_failed):
            _runstats.namespace_issue(_ns, "live_state_unreadable")

        # One pod listing, shared by OOM detection and the HPA-aware step
        # (which reads a running pod's requests, injected containers included).
        from src.writeback_webhook import list_pods
        hpa_wanted = any(eff.resource.hpa_mode != "ignore" for _, eff in pairs)
        core_v1 = client.CoreV1Api()
        pods_by_ns: dict | None = None
        if cfg.resource.oom_detection_enabled or hpa_wanted:
            with _telemetry.span("kru.k8s.list_pods", kru__namespaces=len(opt_in_namespaces)) as _sp:
                pods_by_ns, _pods_failed = list_pods(core_v1, opt_in_namespaces)
                _sp.set(kru__failed_namespaces=len(_pods_failed))
            for _ns in sorted(_pods_failed):
                _runstats.namespace_issue(_ns, "pods_unreadable")

        if cfg.resource.oom_detection_enabled:
            from src.writeback_webhook import detect_oom_events
            # Build the per-workload eligibility map upfront. Only workloads
            # whose effective resolver says YES participate in bumping;
            # those marked NO still respect existing floors (already
            # applied in `_build_containers_payload` regardless).
            for key, policy in policies.items():
                oom_eligibility_lookup[key] = policy.oom_eligible
                oom_floor_enabled_lookup[key] = policy.oom_floor_enabled
                oom_floor_reset_lookup[key] = policy.oom_floor_reset

            # Detection: scan pods. Limit to workloads we actually process
            # (filters out non-Deployment/StatefulSet/DaemonSet pods).
            workload_keys = {(rec.namespace, rec.target_name) for rec, _ in pairs}
            oom_events_lookup = detect_oom_events(core_v1, opt_in_namespaces, workload_keys,
                                                  pods_by_ns=pods_by_ns)
            if oom_events_lookup:
                _log.info(
                    "[oom] detected %d fresh OOM event(s) across %d workload(s); "
                    "memory will be bumped where dedupe says new.",
                    len(oom_events_lookup),
                    len({(ns, wl) for ns, wl, _ in oom_events_lookup}),
                )

        # 5. Per-namespace autoRollout decision for the MR description footer.
        # Same resolver as the webhook, with the release-wide default the chart
        # gave it (`webhook.autoRollout.defaultEnabled`, false unless set).
        # Workload-level overrides are not surfaced here (per-namespace summary
        # is more useful in the MR description; per-workload still takes effect).
        from src.overrides import is_auto_rollout_enabled
        auto_rollout_by_namespace = {
            t.name: is_auto_rollout_enabled(cfg.auto_rollout_default_enabled, t.annotations, {})
            for t in targets
        }

        # 6. Hand off to the writeback layer. `create_mr` is no longer a global
        # parameter — each pair's `Config.create_mr` is the effective per-workload
        # value (resolver already merged helm < ns < workload). The writeback
        # buckets entries by `create_mr` and emits up to two pushes per repo:
        # one direct, one MR. The CLI flag `--mr` still flips
        # the helm-level default before resolution, kept for local dev parity.
        # Direct mode deletes tool-owned CRs whose workload is gone; this is
        # the evidence for "gone". Every discovered workload counts as kept,
        # whether or not it produced a CR this sync — only an explicit
        # `skip: "true"` lets its CR go.
        from src.writeback_webhook import PruneScope
        prune_scope = PruneScope(
            keep={
                (w.namespace, name)
                for w in workloads if not is_workload_skipped(w.annotations)
                for name in (w.target_name, f"{w.target_kind.lower()}-{w.target_name}")
            },
            blocked_namespaces=set(discovery_failed),
            unreadable_namespaces=set(live_state_failed),
            selected_namespaces=set(opt_in_namespaces),
        )
        if cfg.is_direct and discovery_failed:
            _log.warning("[direct] workload discovery incomplete in %s — no orphan deletion "
                         "there this sync", ", ".join(sorted(discovery_failed)))

        # Autoscalers (HPAs, plus any optional scaler adapters) that scale the workloads: the
        # requests this sync recommends move their scale point. Only
        # namespaces holding a workload that is not on `hpaMode: ignore` are read.
        from src.hpa import discover_for_workloads
        hpa_failed: set[str] = set()
        with _telemetry.span("kru.hpa.discover_autoscalers",
                             kru__namespaces=len({r.namespace for r, _c in pairs})) as _sp:
            hpa_lookup = discover_for_workloads(co_api, pairs, hpa_failed)
            _sp.set(kru__autoscaled_workloads=len(hpa_lookup or {}),
                    kru__failed_namespaces=len(hpa_failed))
        for _ns in sorted(hpa_failed):
            _runstats.namespace_issue(_ns, "autoscalers_unreadable")
        if hpa_lookup:
            _log.info("[hpa] %d workload(s) are scaled by an autoscaler",
                      len(hpa_lookup))
        pod_requests_lookup = None
        if hpa_wanted and pods_by_ns is not None:
            from src.writeback_webhook import build_pod_requests_lookup
            pod_requests_lookup = build_pod_requests_lookup(
                pods_by_ns, {(rec.namespace, rec.target_name) for rec, _ in pairs})

        provider = None if cfg.is_direct else build_provider(
            repo_url=cfg.cr_writeback.repo_url,
            token=cfg.git_token,
            provider_override=cfg.git_provider,
            api_url=cfg.git_api_url,
            username=cfg.git_username,
            app_id=cfg.git_app_id,
            installation_id=cfg.git_installation_id,
            app_private_key=cfg.git_app_private_key,
        )
        from src.writeback_webhook import reset_owner_conflicts, reset_workload_build_errors
        reset_workload_build_errors()
        reset_owner_conflicts()
        try:
            results = write_back_webhook_all(
                workloads_with_configs=pairs,
                cr_writeback=cfg.cr_writeback,
                provider=provider,
                git_author_name=cfg.git_author_name,
                git_author_email=cfg.git_author_email,
                dry_run=cfg.dry_run,
                mr_config=cfg.mr,
                oom_state_lookup=oom_state_lookup,
                oom_events_lookup=oom_events_lookup,
                oom_eligibility_lookup=oom_eligibility_lookup,
                oom_floor_enabled_lookup=oom_floor_enabled_lookup,
                oom_floor_reset_lookup=oom_floor_reset_lookup,
                health_gate_lookup=health_gate_lookup,
                auto_rollout_by_namespace=auto_rollout_by_namespace,
                writeback_mode=cfg.writeback_mode,
                custom_objects_api=co_api,
                core_v1_api=client.CoreV1Api() if cfg.is_direct else None,
                prune_scope=prune_scope,
                adopt_foreign_crs=cfg.direct_adopt_foreign_crs,
                hpa_lookup=hpa_lookup,
                hpa_failed_namespaces=hpa_failed,
                pod_requests_lookup=pod_requests_lookup,
                owner=cfg.owner,
                adopt_owners=cfg.adopt_owners,
            )
        except GitPushError as exc:
            _log.error("[push] %s", exc)
            return 1
        except subprocess.CalledProcessError as exc:
            # `_run` already logged the redacted command + output; the
            # exception's own argv was scrubbed too. Exit cleanly instead of
            # crash-looping the Job with a traceback.
            _log.error("[git] git command failed (exit %s) — see the error above; "
                       "nothing was pushed", exc.returncode)
            return 1

    from src.writeback_webhook import owner_conflicts, workload_build_errors
    n_errors = len({*workload_build_errors(), *resolve_errors})
    if n_errors:
        _log.error("[sync] %d workload(s) failed to compute and were skipped this sync "
                   "(see the [workload-error] lines); exiting non-zero", n_errors)
    conflicts = owner_conflicts()
    if conflicts:
        _log.error("[sync] %d ResourceOverride(s) carry another owner and were skipped (%s%s); "
                   "exiting non-zero. A renamed or moved release: set config.owner or "
                   "config.adoptOwners.", len(conflicts),
                   ", ".join(f"{ns}/{n}" for ns, n in conflicts[:5]),
                   ", ..." if len(conflicts) > 5 else "")
    exit_code = 1 if (n_errors or conflicts) else 0
    if not results:
        return exit_code

    with _log_module.phase_ctx("result"):
        # Subtitle reflects how many MR/push tuples the writeback returned.
        # `len(results)` is normally 1 (single repo) but the architecture
        # supports multi-repo write-back so the count stays meaningful.
        n_mr = sum(
            1 for url, _ in results
            if "/merge_requests/" in url or "/-/merge_requests/" in url or "/pull/" in url
        )
        n_push = len(results) - n_mr
        parts = []
        if n_mr:
            parts.append(f"{n_mr} MR")
        if n_push:
            parts.append(f"{n_push} {'applied' if cfg.is_direct else 'direct'}")
        subtitle = ", ".join(parts) if parts else None
        _log_module.log_phase_banner(_log, "result", subtitle=subtitle)
        for i, (url, namespaces) in enumerate(results):
            is_mr = "/merge_requests/" in url or "/-/merge_requests/" in url or "/pull/" in url
            label = "MR" if is_mr else ("Applied" if cfg.is_direct else "Pushed")
            # Same blank-between-not-before pattern as the discovery loop:
            # banner already supplies the leading separator.
            if i > 0:
                _log.info("")
            _log.info("%s: %s", label, url, extra={"result_type": label.lower(), "result_url": url})
            _log.info("-> namespaces: %s", ", ".join(namespaces))
    return exit_code


def cmd_webhook(args: argparse.Namespace) -> int:
    """Run the mutation admission webhook.

    Long-running process: serves AdmissionReview requests from kube-apiserver and
    patches pod resources based on ResourceOverride CRs.

    Deployed via the same Helm chart as the sync CronJob, gated by `webhook.enabled`.

    Cert lifecycle: the chart no longer depends on cert-manager. An in-process
    cert reconciler (src/webhook_cert.py) generates a self-signed CA + serving
    cert on first start, writes them to the cert-dir for aiohttp, patches the
    MutatingWebhookConfiguration's caBundle, and rotates ahead of expiry.
    Invoked here before the aiohttp server binds — `run_once_blocking()` only
    returns once the cert materials exist on disk. With `WEBHOOK_TLS_MODE=
    existingSecret` (chart `webhook.tls.mode`) the cert is operator-provided and
    mounted instead; the reconciler then only validates and hot-reloads it.
    """
    cfg = Config.load()
    _log_module.setup(level=cfg.log_level, fmt=cfg.log_format, color=cfg.log_color)
    # Webhook-only installs have no git / Prometheus settings, so not the full
    # `validate()`: just the namespace lists the webhook acts on.
    cfg.validate_namespace_selection()
    load_config()

    from src import metrics as _metrics
    from src import telemetry as _telemetry
    from src.k8s import custom_objects_api
    from src.webhook_cert import CertReconciler
    from src.webhook_server import run as run_webhook

    # Labelled /metrics registry + optional OTLP traces/metrics (no-ops unless an
    # OTEL_* endpoint is set). Must precede the first request.
    _metrics.configure("webhook")
    _telemetry.init("webhook")

    # The webhook RBAC + chart wire all of these up; defaults match the chart
    # naming so a hand-run `python main.py webhook` outside the chart still
    # works against a chart-deployed Service/MWC.
    secret_name = os.environ.get("WEBHOOK_CERT_SECRET", "kube-resource-updater-webhook-cert")
    service_name = os.environ.get("WEBHOOK_SERVICE", "kube-resource-updater-webhook")
    mwc_name = os.environ.get("WEBHOOK_MWC", "kube-resource-updater-webhook")
    # VWC is optional — empty string when the chart did not enable
    # webhook.validating.enabled. The reconciler short-circuits empty.
    vwc_name = os.environ.get("WEBHOOK_VWC", "")
    namespace = (
        os.environ.get("POD_NAMESPACE")
        or _read_pod_namespace()
        or "kube-resource-updater"
    )
    # Cluster domain configurable so the webhook cert SAN
    # matches whatever DNS suffix the apiserver dials. Default
    # `cluster.local` keeps every existing deployment working unchanged;
    # clusters with custom `clusterDomain` set the chart value and the
    # template wires it through this env var.
    cluster_domain = os.environ.get("WEBHOOK_CLUSTER_DOMAIN", "cluster.local")
    # `self` (default): the in-process reconciler owns the serving-cert Secret
    # and the caBundle. `existingSecret`: the operator mounts a kubernetes.io/tls
    # Secret and supplies the caBundle through the chart — the reconciler then
    # makes no API call and only watches the mounted files (hot reload).
    tls_mode = os.environ.get("WEBHOOK_TLS_MODE", "self").strip() or "self"
    from src.webhook_cert import parse_reload_interval
    reload_interval = parse_reload_interval(os.environ.get("WEBHOOK_TLS_RELOAD_INTERVAL_SECONDS", "30"))

    try:
        reconciler = CertReconciler(
            mode=tls_mode,
            reload_interval_seconds=reload_interval,
            secret_name=secret_name,
            namespace=namespace,
            service_name=service_name,
            webhook_configuration_name=mwc_name,
            validating_webhook_configuration_name=vwc_name,
            cluster_domain=cluster_domain,
            cert_dir=args.cert_dir,
        )
    except ValueError as exc:
        _log.error("[webhook-cert] %s (env WEBHOOK_TLS_MODE)", exc)
        return 2
    reconciler.run_once_blocking()
    reconciler.start()

    api = custom_objects_api()
    # Status writer flags come from env vars set by the chart's webhook
    # Deployment (downward from `webhook.status.*` in values). Defaults
    # mirror the chart defaults so a hand-run `python main.py webhook`
    # outside the chart still gets sensible behaviour.
    status_enabled = os.environ.get("WEBHOOK_STATUS_ENABLED", "true").lower() in ("1", "true", "yes")
    try:
        status_flush = int(os.environ.get("WEBHOOK_STATUS_FLUSH_INTERVAL_SECONDS", "30"))
    except ValueError:
        status_flush = 30
    auto_rollout_enabled = os.environ.get("WEBHOOK_AUTO_ROLLOUT_ENABLED", "false").lower() in ("1", "true", "yes")
    auto_rollout_default_enabled = (
        os.environ.get("WEBHOOK_AUTO_ROLLOUT_DEFAULT_ENABLED", "false").lower() in ("1", "true", "yes"))
    try:
        auto_rollout_debounce = int(os.environ.get("WEBHOOK_AUTO_ROLLOUT_DEBOUNCE_SECONDS", "30"))
    except ValueError:
        auto_rollout_debounce = 30
    try:
        auto_rollout_max_concurrent = int(os.environ.get("WEBHOOK_AUTO_ROLLOUT_MAX_CONCURRENT", "1"))
    except ValueError:
        auto_rollout_max_concurrent = 1
    try:
        auto_rollout_min_interval = int(os.environ.get("WEBHOOK_AUTO_ROLLOUT_MIN_INTERVAL_SECONDS", "0"))
    except ValueError:
        auto_rollout_min_interval = 0
    try:
        auto_rollout_timeout = int(os.environ.get("WEBHOOK_AUTO_ROLLOUT_TIMEOUT_SECONDS", "600"))
    except ValueError:
        auto_rollout_timeout = 600
    hpa_enabled = os.environ.get("WEBHOOK_HPA_ENABLED", "false").lower() in ("1", "true", "yes")
    # Off unless the chart says so: it renders the get/patch RBAC with the same flag.
    hpa_readmit_enabled = os.environ.get(
        "WEBHOOK_HPA_READMIT_ENABLED", "false").lower() in ("1", "true", "yes")
    in_place_resize = _in_place_resize_env(os.environ)
    run_webhook(
        port=args.port,
        cert_dir=args.cert_dir,
        metrics_port=args.metrics_port,
        custom_objects_api=api,
        status_enabled=status_enabled,
        status_flush_interval_seconds=status_flush,
        auto_rollout_enabled=auto_rollout_enabled,
        auto_rollout_default_enabled=auto_rollout_default_enabled,
        auto_rollout_debounce_seconds=auto_rollout_debounce,
        auto_rollout_max_concurrent=auto_rollout_max_concurrent,
        auto_rollout_min_interval_seconds=auto_rollout_min_interval,
        auto_rollout_timeout_seconds=auto_rollout_timeout,
        in_place_resize=in_place_resize,
        # Same policy the sync uses. The webhook knows its own namespace even
        # when the ConfigMap predates `releaseNamespace`.
        dry_run=cfg.dry_run,
        namespace_policy=dataclasses.replace(
            NamespacePolicy.from_config(cfg),
            release_namespace=cfg.release_namespace or namespace,
        ),
        cert_reloader=reconciler if tls_mode == "existingSecret" else None,
        cert_expiry_fn=reconciler.expiry_seconds,
        hpa_enabled=hpa_enabled,
        hpa_readmit_enabled=hpa_readmit_enabled,
        hpa_adapters=cfg.hpa_adapters,
    )
    _telemetry.shutdown()
    return 0


_SCOPE_INVALID = object()


def _in_place_resize_env(env) -> dict:
    """`webhook.inPlaceResize.*` as the chart passes it (WEBHOOK_IN_PLACE_RESIZE_*).
    Defaults mirror the chart; a malformed number falls back to its default."""
    def _flag(name: str) -> bool:
        return env.get(name, "false").lower() in ("1", "true", "yes")

    def _int(name: str, default: int) -> int:
        try:
            return int(env.get(name, str(default)))
        except ValueError:
            return default

    def _scope(raw: str | None) -> dict | None:
        # The pod webhook's namespaceSelector + objectSelector as the chart
        # rendered them. Unparseable → _SCOPE_INVALID.
        if not raw:
            return None
        try:
            parsed = json.loads(raw)
        except ValueError:
            parsed = None
        if not isinstance(parsed, dict):
            return _SCOPE_INVALID
        return parsed
    scope = _scope(env.get("WEBHOOK_IN_PLACE_RESIZE_SCOPE"))
    return {
        "enabled": _flag("WEBHOOK_IN_PLACE_RESIZE_ENABLED"),
        "default_enabled": _flag("WEBHOOK_IN_PLACE_RESIZE_DEFAULT_ENABLED"),
        "limits": _flag("WEBHOOK_IN_PLACE_RESIZE_LIMITS"),
        "allow_restart_container": _flag("WEBHOOK_IN_PLACE_RESIZE_ALLOW_RESTART_CONTAINER"),
        "debounce_seconds": _int("WEBHOOK_IN_PLACE_RESIZE_DEBOUNCE_SECONDS", 30),
        "max_concurrent": _int("WEBHOOK_IN_PLACE_RESIZE_MAX_CONCURRENT", 1),
        "pod_interval_seconds": _int("WEBHOOK_IN_PLACE_RESIZE_POD_INTERVAL_SECONDS", 2),
        "observe_timeout_seconds": _int("WEBHOOK_IN_PLACE_RESIZE_OBSERVE_TIMEOUT_SECONDS", 120),
        "scope": None if scope is _SCOPE_INVALID else scope,
        # A scope the webhook cannot read disables the resizer (see _build_triggers):
        # guessing it could resize pods admission never patches.
        "scope_invalid": scope is _SCOPE_INVALID,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        prog="kube-resource-updater",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = parser.add_subparsers(dest="command", metavar="COMMAND")
    sub.add_parser("check-prometheus", help="Test connectivity to the configured / discovered Prometheus")
    sync_parser = sub.add_parser("sync", help="Write resource recommendations to Git")
    sync_parser.add_argument(
        "--mr", action="store_true", default=None,
        help="Open a merge/pull request instead of pushing directly to the target branch",
    )
    sync_parser.add_argument(
        "--explain", metavar="NAMESPACE/WORKLOAD", default=None,
        help="Read-only: print the decision for one workload instead of syncing (same as `explain`)",
    )
    explain_parser = sub.add_parser(
        "explain",
        help="Read-only: show why one workload gets the resources it gets (inputs, every guard, final value)",
    )
    explain_parser.add_argument("target", metavar="NAMESPACE/WORKLOAD",
                                help="e.g. acme/api, or acme/statefulset/api when the name is shared by two kinds")
    explain_parser.add_argument("--json", action="store_true",
                                help="Print the decision records (one JSON object per line) instead of text")
    webhook_parser = sub.add_parser(
        "webhook",
        help="Run the mutation admission webhook (long-running). Reads ResourceOverride CRs from the cluster.",
    )
    webhook_parser.add_argument(
        "--port", type=int, default=9443,
        help="TLS port for AdmissionReview requests (default: 9443)",
    )
    webhook_parser.add_argument(
        "--cert-dir", default="/tmp/k8s-webhook-server/serving-certs",
        help="Directory holding tls.crt and tls.key (cert-manager mount target)",
    )
    webhook_parser.add_argument(
        "--metrics-port", type=int, default=8080,
        help="Plain HTTP port for /healthz, /readyz, /metrics (default: 8080)",
    )

    args = parser.parse_args()
    _log_module.setup()  # bootstrap with env var defaults before config is loaded

    dispatch = {
        "check-prometheus": cmd_check_prometheus,
        "sync":             cmd_sync,
        "explain":          cmd_explain,
        "webhook":          cmd_webhook,
    }
    if args.command not in dispatch:
        parser.print_help()
        return 1

    return dispatch[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
