"""
Webhook write-back: generate ResourceOverride CR YAMLs and commit them to git.

Output layout (single repo + path, configured in chart values, required):

    <crWriteback.repoUrl>@<crWriteback.branch>:<crWriteback.path>/<namespace>.resource-override.yaml

One file per Namespace. The file holds one ResourceOverride per workload as
separate YAML documents (`---` separated). This is the layout that landed
together with the annotation-only namespace-based opt-in: the unit of
write-back follows the unit of opt-in (the Namespace), not an ArgoCD
abstraction the tool no longer depends on.

Configuration is **required**: chart values `config.crWriteback.{repoUrl, path}`
must be set. The chart's Helm `required` template blocks `helm install` when
either is empty; Config.validate() re-checks at runtime as defence in depth.

All file/git plumbing is shared with src/writeback.py via helper imports.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import tempfile
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from io import StringIO
from typing import TYPE_CHECKING

from ruamel.yaml import YAML, YAMLError
from ruamel.yaml.scalarstring import DoubleQuotedScalarString

from src import decisions as _decisions
from src import hpa as _hpa
from src import log as _log_module
from src.owner import OWNER_LABEL
from src import runstats as _runstats
from src.health import NOT_HELD, assess_container
from src.limit_policy import (
    COMPUTE as _LP_COMPUTE,
    RAISE as _LP_RAISE,
    apply_limit_policy,
    ensure_limit_covers_request,
)
from src.writeback import (
    ResourceBounds,
    _apply_grow_shrink,
    _build_container_resources,
    _enforce_floors,
    _fmt_delta_cpu,
    _fmt_delta_mem,
    _fmt_memory,
    _parse_cpu_m,
    _parse_memory_bytes,
    _project_path_from_url,
    _query_prom_values,
)
from src.git_provider import GitProvider
from src import prometheus as _prom

if TYPE_CHECKING:
    from src.config import Config, CrWritebackConfig, MrConfig
    from src.workload import WorkloadRecommendation

_log = _log_module.get(__name__)


# Suffix for every CR file the tool writes. Every file under crWriteback.path
# matching this suffix is owned by this tool — used both to skip non-tool
# YAMLs (static manifests, etc.) and to clean up files for namespaces that
# stopped opting in (or got renamed by an Application split).
CR_FILE_SUFFIX = ".resource-override.yaml"


# CR API constants — must match the CRD shipped in the helm chart and the
# webhook server's expectations (src/webhook_cache.py).
CR_API_VERSION = "kube-resource-updater.io/v1"
CR_KIND = "ResourceOverride"
CR_GROUP = "kube-resource-updater.io"
CR_VERSION = "v1"
CR_PLURAL = "resourceoverrides"

# Label every tool-rendered CR carries; the ownership marker for pruning.
MANAGED_BY_LABEL = "app.kubernetes.io/managed-by"
MANAGED_BY_VALUE = "kube-resource-updater"

# Server-side-apply field manager for direct write-back.
FIELD_MANAGER = "kube-resource-updater"

# ArgoCD tracking metadata. See `_argocd_tracking_metadata` for the strip rule.
ARGOCD_TRACKING_ID_ANNOTATION = "argocd.argoproj.io/tracking-id"
ARGOCD_INSTANCE_LABEL = "app.kubernetes.io/instance"


# Change-audit annotations, written on the CR every time its container
# resources change: when (RFC3339) and what they were before (compact JSON,
# `{container: {"requests": {...}, "limits": {...}}}`). The cooldown reads
# `last-changed` back from the live CR.
LAST_CHANGED_ANNOTATION = "kube-resource-updater.io/last-changed"
PREVIOUS_RESOURCES_ANNOTATION = "kube-resource-updater.io/previous-resources"


def _utcnow() -> datetime:
    """Current UTC time — one seam so tests can pin the clock."""
    return datetime.now(timezone.utc)


def _rfc3339(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_rfc3339(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        ts = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


def _containers_index(containers) -> dict[str, dict]:
    """Normalise a CR `containers` list to `{name: {"requests", "limits"}}`
    with string values and empty sections dropped — the comparison and the
    previous-resources serialisation both use this shape."""
    out: dict[str, dict] = {}
    for c in containers or []:
        if not isinstance(c, dict) or not c.get("name"):
            continue
        entry: dict = {}
        for section in ("requests", "limits"):
            vals = {str(k): str(v) for k, v in (c.get(section) or {}).items()}
            if vals:
                entry[section] = vals
        out[str(c["name"])] = entry
    return out


def _compact_resources_json(containers) -> str:
    return json.dumps(_containers_index(containers), separators=(",", ":"), sort_keys=True)


def _stamp_change_audit(annotations: dict, new_containers, old_containers, *, existed: bool) -> bool:
    """Update `annotations` in place when the resources changed. Returns True
    on a change. Unchanged → annotations are left exactly as carried."""
    if existed and _containers_index(new_containers) == _containers_index(old_containers):
        return False
    annotations[LAST_CHANGED_ANNOTATION] = _rfc3339(_utcnow())
    if existed:
        annotations[PREVIOUS_RESOURCES_ANNOTATION] = _compact_resources_json(old_containers)
    else:
        annotations.pop(PREVIOUS_RESOURCES_ANNOTATION, None)
    return True


# MR description size cap (bytes). GitLab rejects descriptions > 1 MiB with
# a generic 422 "description is too long" mid-sync (commit already pushed,
# MR never opens — silent half-done state). We pre-truncate slightly below
# the limit so encoding overhead never tips us over. The footer message is
# appended after truncation, so the final document stays under the cap even
# after we add it.
_MR_DESCRIPTION_CAP_BYTES = 900_000
# Headroom reserved below the cap for the truncation footer + encoding
# overhead.  The budget is computed cap-relative so providers with a smaller
# cap (e.g. GitHub at 60 kB) still produce a non-empty body after truncation:
#   headroom = min(_MR_DESCRIPTION_HEADROOM_BYTES, cap_bytes // 4)
#   truncate_to = max(cap_bytes - headroom, 0)
# GitLab: cap=900_000 → headroom=min(100_000, 225_000)=100_000 → truncate_to=800_000 (unchanged).
# GitHub: cap=60_000  → headroom=min(100_000,  15_000)= 15_000 → truncate_to=45_000  (non-zero).
_MR_DESCRIPTION_HEADROOM_BYTES = 100_000
# Since 1.22.11 the footer reports how many container rows were
# dropped so the operator opening the MR doesn't assume the visible set is
# complete. `{n}` is filled in by `_truncate_mr_description`.
_MR_DESCRIPTION_TRUNCATION_FOOTER_FMT = (
    "\n\n_(description truncated — {n} more container row(s) not shown; "
    "see commit message / job logs for the full diff)_\n"
)
# Kept for backwards compatibility with any callers that imported the
# constant directly (we did one in qa_params.py — that import is removed
# alongside this change). Synthesized from the format string with n=0 only
# as a literal placeholder; production code uses _MR_DESCRIPTION_TRUNCATION_FOOTER_FMT.
_MR_DESCRIPTION_TRUNCATION_FOOTER = _MR_DESCRIPTION_TRUNCATION_FOOTER_FMT.format(n=0)


# Workloads whose payload could not be built this sync (any exception). One
# bad workload is logged, skipped and counted; it never aborts the run.
_WORKLOAD_BUILD_ERRORS: list[tuple[str, str]] = []


def workload_build_errors() -> list[tuple[str, str]]:
    return list(_WORKLOAD_BUILD_ERRORS)


def reset_workload_build_errors() -> None:
    _WORKLOAD_BUILD_ERRORS.clear()


# CRs this sync wanted to write that carry another identity's owner label. They are
# skipped, never taken over, and make the sync exit non-zero: a renamed or moved
# release would otherwise freeze every CR silently.
_OWNER_CONFLICTS: list[tuple[str, str]] = []


def note_owner_conflict(namespace: str, name: str) -> None:
    _OWNER_CONFLICTS.append((namespace, name))


def owner_conflicts() -> list[tuple[str, str]]:
    return list(_OWNER_CONFLICTS)


def reset_owner_conflicts() -> None:
    _OWNER_CONFLICTS.clear()


@dataclass
class WebhookEntry:
    """One workload's pending CR write — bundle of metadata + computed resources."""
    namespace: str
    cr_name: str          # CR metadata.name == workload name (deployment / statefulset)
    selector_labels: dict[str, str]
    containers: list[dict]   # [{ "name": ..., "requests": {...}, "limits": {...} }]
    # OOM-aware annotations the slow-path bump logic produces — merged
    # form of (live state from apiserver) + (this sync's bumps). Keyed
    # by full annotation key (e.g. `oom-floor.<container>`). Empty when
    # OOM-aware is disabled or this workload had no events.
    oom_annotations: dict[str, str] = field(default_factory=dict)
    # Routing decision resolved per workload through the helm < ns < workload
    # hierarchy. True → this entry's diff opens (or updates) a Merge Request.
    # False → push direct to the target branch. previously
    # `cmd_sync` ignored `eff.create_mr` and used the global flag for every
    # workload. With per-entry routing, a single sync can produce two
    # parallel pushes (one direct, one MR) per repo.
    create_mr: bool = True
    # Per-workload dry-run flag, resolved through the same helm < ns < workload
    # hierarchy as create_mr. True → this entry is logged as "[DRY RUN]" but
    # EXCLUDED from the git write. Previously only the cluster-wide
    # global dry_run param was honoured; a namespace annotation
    # `kube-resource-updater.dryRun: "true"` resolved into Config.dry_run but
    # was never consumed per-workload, so the CR was still written silently.
    dry_run: bool = False
    # Set only on a placeholder entry (no containers): why nothing was computed for
    # this workload this sync (a sample-quality hold, no data, a build error). The
    # entry carries the committed CR forward and applies nothing — it is `dry_run`
    # for that mechanism only, and must never be logged as a dry run.
    carried_reason: str = ""
    # HPA-aware (see src/hpa.py): the CR's `spec.hpa` block, the per-metric
    # plans behind it (logs / MR description only, never rendered into the CR)
    # and whether the webhook applies an autoscaler change at admission.
    hpa: dict | None = None
    hpa_report: list = field(default_factory=list)
    hpa_webhook: bool = False
    # Annotations the HPA step owns on the CR (the scale-point anchor).
    hpa_annotations: dict = field(default_factory=dict)
    # Release owner stamped on the CR (`kube-resource-updater.io/owner`); empty
    # when the tool has no release identity (no label is written then).
    owner: str = ""


@dataclass
class PruneScope:
    """What direct-mode orphan deletion may touch this sync.

    `keep`: `(namespace, cr_name)` of every workload discovery found —
    whether or not it produced an entry (held, no Prometheus data, name too
    long). Both the bare and the kind-prefixed CR name are listed, so a
    later collision rename never reads as "gone". Workloads with
    `skip: "true"` are left out on purpose: that is an explicit opt-out.
    `blocked_namespaces`: discovery or a value query failed there this
    sync — nothing in them is deleted.
    """
    keep: set[tuple[str, str]] = field(default_factory=set)
    blocked_namespaces: set[str] = field(default_factory=set)
    # Live CRs could not be read here: no apply (no baseline for cooldown,
    # growOnly / shrinkOnly, the change cap or previous-resources) and no prune.
    unreadable_namespaces: set[str] = field(default_factory=set)
    # Namespaces this release currently selects. A CR written by <= 0.3.1 has
    # no owner label: it is adopted (pruned when orphaned, re-stamped when kept)
    # only inside this set plus the namespaces of this sync's entries — an
    # ownerless CR anywhere else is never touched.
    selected_namespaces: set[str] = field(default_factory=set)


@dataclass(frozen=True)
class HeldContainer:
    """One container whose recommendation a sample-quality gate held back.

    Sync-global rather than per-entry: a workload held with no committed CR
    to preserve produces no `WebhookEntry` at all, so hanging the hold off
    the entry would lose exactly the cases an operator most needs to see.
    """
    namespace: str
    workload: str
    container: str
    reason: str


# --------------------------------------------------------------------------- #
# Public entrypoint                                                            #
# --------------------------------------------------------------------------- #

def write_back_webhook_all(
    workloads_with_configs: list[tuple[WorkloadRecommendation, Config]],
    cr_writeback: CrWritebackConfig,
    provider: GitProvider | None,
    git_author_name: str,
    git_author_email: str,
    dry_run: bool = False,
    mr_config: MrConfig | None = None,
    oom_state_lookup: dict[tuple[str, str], dict] | None = None,
    oom_events_lookup: dict[tuple[str, str, str], OomEvent] | None = None,
    oom_eligibility_lookup: dict[tuple[str, str], bool] | None = None,
    oom_floor_enabled_lookup: dict[tuple[str, str], bool] | None = None,
    oom_floor_reset_lookup: dict[tuple[str, str], bool] | None = None,
    health_gate_lookup: dict[tuple[str, str], bool] | None = None,
    auto_rollout_by_namespace: dict[str, bool] | None = None,
    writeback_mode: str = "gitops",
    custom_objects_api=None,
    core_v1_api=None,
    prune_scope: PruneScope | None = None,
    adopt_foreign_crs: bool = False,
    hpa_lookup: dict | None = None,
    hpa_failed_namespaces: set[str] | None = None,
    pod_requests_lookup: dict | None = None,
    owner: str = "",
    adopt_owners: "tuple[str, ...] | list[str]" = (),
) -> list[tuple[str, list[str]]] | None:
    """Generate ResourceOverride CR files and commit them to the configured central repo.

    `owner` is the release owner stamped on every CR (`kube-resource-updater.io/owner`,
    see src/owner.py); direct mode prunes only the CRs that carry it (or, for CRs
    written by <= 0.3.1, no owner inside the selected namespaces). With no owner
    (release identity unknown) it prunes ownerless CRs inside the selection only and keeps every owner
    label it finds. `adopt_owners` are former identities whose CRs are adopted inside
    the selected namespaces.

    With `writeback_mode="direct"` the same entries are server-side applied
    to the cluster API instead (see `_apply_direct`); `provider` and the git
    arguments are unused and may be None / empty.

    `workloads_with_configs` is the output of the resolver: each workload has its
    own effective `Config` already (helm defaults + namespace annotations + workload
    annotations applied), including `create_mr`. The write-back layer doesn't
    re-resolve anything — it just turns the per-workload Config +
    WorkloadRecommendation into a CR and routes the result through the right
    bucket (direct push vs MR) based on the entry's per-workload `create_mr`.

    `oom_state_lookup` / `oom_events_lookup` / `oom_eligibility_lookup`
    feed the slow-path OOM-aware bump. All three default
    to empty/None when the feature is disabled cluster-wide; the build
    pipeline handles missing state gracefully (no bump, no annotation
    churn).

    `health_gate_lookup` is the per-`(ns, workload)` sample-quality gate
    decision (helm < ns < workload), resolved upstream by `cmd_sync`.
    Missing keys default to enabled.

    Returns a list of (result_url, [namespace, ...]) — up to TWO entries per
    sync now, one per bucket (direct push + MR) that actually produced work.
    None on dry-run or no-op.
    """
    if not workloads_with_configs:
        return None
    reset_owner_conflicts()
    if not owner:
        _log.warning("[owner] release identity unknown (releaseName missing): pruning restricted "
                     "to ownerless CRs inside the selection — CRs carrying an owner label are "
                     "neither deleted nor relabelled")

    # Compute the CR payloads up front (no git I/O yet). This means dry-run can show
    # the full set of files that *would* be written without cloning anything.
    # Query errors are tracked per namespace across the build so direct mode
    # can tell "no value" from "query failed".
    from src.prometheus import query_error_namespaces, reset_query_errors
    reset_query_errors()
    reset_workload_build_errors()
    entries, held_report = _build_entries(
        workloads_with_configs,
        oom_state_lookup=oom_state_lookup,
        oom_events_lookup=oom_events_lookup,
        oom_eligibility_lookup=oom_eligibility_lookup,
        oom_floor_enabled_lookup=oom_floor_enabled_lookup,
        oom_floor_reset_lookup=oom_floor_reset_lookup,
        health_gate_lookup=health_gate_lookup,
        hpa_lookup=hpa_lookup,
        hpa_failed_namespaces=hpa_failed_namespaces,
        pod_requests_lookup=pod_requests_lookup,
        hpa_unreadable_namespaces=set(prune_scope.unreadable_namespaces) if prune_scope else set(),
        owner=owner,
    )
    _log_hpa_manual_summary(entries, direct=writeback_mode == "direct")
    if held_report:
        _log.warning(
            "[health] %d container(s) across %d workload(s) held back this sync — "
            "their recommendations were NOT recomputed; see the [health-hold] "
            "lines above and the MR description for the reasons.",
            len(held_report),
            len({(h.namespace, h.workload) for h in held_report}),
        )

    # Per-entry dry-run: an entry is dry-run when its own flag is set OR when
    # the global cluster-wide dry_run override is True. The global param is
    # belt-and-suspenders — the resolver already merged the helm default into
    # each pair's Config.dry_run, so the per-entry value inherits the cluster
    # default. Keeping the global OR preserves the existing --dry-run CLI /
    # cluster-ConfigMap behavior (set once, covers everything).
    if writeback_mode == "direct":
        scope = prune_scope or PruneScope()
        failed_queries = query_error_namespaces()
        if failed_queries:
            _log.warning("[direct] Prometheus queries failed in %s — no orphan deletion "
                         "there this sync", ", ".join(sorted(failed_queries)))
        scope = PruneScope(keep=set(scope.keep),
                           blocked_namespaces=set(scope.blocked_namespaces) | failed_queries,
                           unreadable_namespaces=set(scope.unreadable_namespaces),
                           selected_namespaces=set(scope.selected_namespaces))
        with _runstats.writeback("direct") as wb:
            return wb.result(_apply_direct(
                entries,
                state_lookup=oom_state_lookup or {},
                global_dry_run=dry_run,
                custom_objects_api=custom_objects_api,
                core_v1_api=core_v1_api,
                prune_scope=scope,
                adopt_foreign=adopt_foreign_crs,
                owner=owner,
                adopt_owners=tuple(adopt_owners),
            ))

    # A namespace whose live CRs could not be read has no baseline (cooldown,
    # growOnly / shrinkOnly, change cap): its committed file is left exactly
    # as it is this sync — not re-rendered and not pruned.
    unreadable = set(prune_scope.unreadable_namespaces) if prune_scope else set()
    for ns in sorted({e.namespace for e in entries} & unreadable):
        _log.warning("[gitops] live ResourceOverrides in %s could not be read — leaving its "
                     "committed file untouched this sync (no baseline to compare against)", ns)
    entries = [e for e in entries if e.namespace not in unreadable]

    dry_entries = [e for e in entries if e.dry_run or dry_run]
    write_entries = [e for e in entries if not (e.dry_run or dry_run)]

    # A placeholder (held, no data, build error) is excluded from the write too, but
    # on a live run it is not a dry run: it gets its own line with its reason.
    carried_entries = [e for e in dry_entries if e.carried_reason and not dry_run]
    dry_log_entries = [e for e in dry_entries if not (e.carried_reason and not dry_run)]
    if dry_log_entries:
        direct_dry_n = sum(1 for e in dry_log_entries if not e.create_mr)
        mr_dry_n = len(dry_log_entries) - direct_dry_n
        _log.info(
            "[DRY RUN] webhook mode — %d entry(ies) direct push, %d entry(ies) via MR"
            " (excluded from git write)",
            direct_dry_n, mr_dry_n,
        )
        for e in dry_log_entries:
            _log.info(
                "[DRY RUN] ns=%s  cr=%s  containers=%d  mode=%s  file=%s",
                e.namespace, e.cr_name, len(e.containers),
                "MR" if e.create_mr else "direct",
                _cr_relpath(e, cr_writeback.path),
            )
    for e in carried_entries:
        _log.info(
            "[webhook] ns=%s  cr=%s  not written — %s; the committed CR is carried forward as it is",
            e.namespace, e.cr_name, e.carried_reason,
        )

    if not write_entries:
        return None

    repo_url = cr_writeback.repo_url
    branch = cr_writeback.branch or "main"

    with _runstats.writeback("gitops") as wb:
        results = wb.result(_commit_repo(
            repo_url=repo_url,
            branch=branch,
            path=cr_writeback.path,
            entries=write_entries,
            provider=provider,
            git_author_name=git_author_name,
            git_author_email=git_author_email,
            mr_config=mr_config,
            auto_rollout_by_namespace=auto_rollout_by_namespace,
            held_report=held_report,
            preserve_entries=dry_entries,
            untouched_namespaces=unreadable,
        ))
    return results or None


# --------------------------------------------------------------------------- #
# Build phase (no I/O)                                                         #
# --------------------------------------------------------------------------- #

def cr_name_collisions(recs) -> set[tuple[str, str]]:
    """`(namespace, target_name)` pairs shared by workloads of different kinds.

    Kubernetes lets a Deployment and a StatefulSet share a name; both write the
    same ResourceOverride kind, so each gets a kind-prefixed CR name. Shared by
    the sync and `explain` so they can never disagree on which CR is whose.
    """
    seen: dict[tuple[str, str], list[str]] = {}
    for rec in recs:
        seen.setdefault((rec.namespace, rec.target_name), []).append(rec.target_kind)
    out: set[tuple[str, str]] = set()
    for key, kinds in seen.items():
        if len(kinds) > 1:
            out.add(key)
            ns, name = key
            _log.warning(
                "[cr-name-collision] %s: two workloads share name %r (%s) — "
                "CR names will be disambiguated with kind prefix "
                "(e.g. 'deployment-%s', 'statefulset-%s'). Operators with "
                "selectors hardcoded against the bare CR name will need to "
                "update. To avoid the prefix, rename one workload.",
                ns, name, " + ".join(sorted(kinds)), name, name,
            )
    return out


def cr_name_for(rec, collisions: set[tuple[str, str]]) -> str:
    """The ResourceOverride name the sync writes for `rec` (bare, or `<kind>-<name>` on a collision)."""
    if (rec.namespace, rec.target_name) in collisions:
        return f"{rec.target_kind.lower()}-{rec.target_name}"
    return rec.target_name


CR_NAME_MAX = 63   # RFC 1123 label limit; longer names are skipped (`cr_name_too_long`)


@dataclass(frozen=True)
class WorkloadPolicy:
    """The per-workload flags `cmd_sync` hands to `_build_entries`."""
    oom_eligible: bool
    oom_floor_enabled: bool
    oom_floor_reset: bool
    health_gate_enabled: bool


def resolve_workload_policy(cfg, ns_annotations, wl_annotations) -> WorkloadPolicy:
    """Resolve the OOM / health-gate flags through helm < namespace < workload.

    The single definition used by `cmd_sync` and `explain`. With cluster-wide
    OOM detection off the sync builds no OOM lookups at all, and `_build_entries`
    then falls back to its own defaults (eligible, floors sticky, no reset);
    those defaults are reproduced here so `explain` sees the same thing.
    """
    from src.overrides import (
        is_health_gate_enabled, is_oom_detection_enabled, is_oom_floor_enabled,
        is_oom_floor_reset_requested,
    )
    health = is_health_gate_enabled(cfg.resource.health_gate_enabled, ns_annotations, wl_annotations)
    if not cfg.resource.oom_detection_enabled:
        return WorkloadPolicy(True, True, False, health)
    return WorkloadPolicy(
        oom_eligible=is_oom_detection_enabled(True, ns_annotations, wl_annotations),
        oom_floor_enabled=is_oom_floor_enabled(cfg.resource.oom_floor_enabled, ns_annotations, wl_annotations),
        oom_floor_reset=is_oom_floor_reset_requested(ns_annotations, wl_annotations),
        health_gate_enabled=health,
    )


class _OverridesUnresolved(Exception):
    """A workload whose overrides `cmd_sync` could not resolve (see `resolve_failed`)."""


def _safe_exc_text(exc: BaseException) -> str:
    """Exception text with the Prometheus credentials and header values scrubbed."""
    from src.prometheus import _safe_exc
    try:
        return _safe_exc(exc)
    except Exception:  # noqa: BLE001
        return "(message withheld)"


def _observe_workload_failure(exc: BaseException) -> None:
    """Tell the decision records and the run's metrics a workload failed.

    Best effort by contract: this runs inside the per-workload isolation, so it
    must not raise (a telemetry fault must never turn one workload's failure
    into the whole run's).
    """
    try:
        _decisions.abort(type(exc).__name__)
        _runstats.workload_failed(exc)
    except Exception as inner:  # noqa: BLE001
        _log.debug("[workload-error] telemetry for the failure dropped: %s", inner)


def _build_entries(
    workloads_with_configs: list[tuple[WorkloadRecommendation, Config]],
    *,
    oom_state_lookup: dict[tuple[str, str], dict] | None = None,
    oom_events_lookup: dict[tuple[str, str, str], OomEvent] | None = None,
    oom_eligibility_lookup: dict[tuple[str, str], bool] | None = None,
    oom_floor_enabled_lookup: dict[tuple[str, str], bool] | None = None,
    oom_floor_reset_lookup: dict[tuple[str, str], bool] | None = None,
    health_gate_lookup: dict[tuple[str, str], bool] | None = None,
    hpa_lookup: dict | None = None,
    hpa_failed_namespaces: set[str] | None = None,
    pod_requests_lookup: dict | None = None,
    hpa_unreadable_namespaces: set[str] | None = None,
    owner: str = "",
) -> tuple[list[WebhookEntry], list[HeldContainer]]:
    """Compute every CR's container payload from per-workload Config.

    The caller (cmd_sync) is responsible for filtering out workloads whose
    effective Config has both grow_only and shrink_only set — a logic conflict
    that would produce no value changes regardless. Here we trust the input.

    OOM-aware:
      - `oom_state_lookup`: live state per CR from apiserver (`fetch_oom_state`).
      - `oom_events_lookup`: detected OOMKilled events per `(ns, workload, container)`.
      - `oom_eligibility_lookup`: per-`(ns, workload)` boolean (helm < ns < workload).

    Returns `(entries, held_report)`. The held report covers every container
    a sample-quality gate held back, including those belonging to workloads
    that produced no entry — a workload held with no committed CR to
    preserve emits nothing, and would otherwise vanish silently.
    """
    out: list[WebhookEntry] = []
    held_report: list[HeldContainer] = []
    state_lookup = oom_state_lookup or {}
    events_lookup = oom_events_lookup or {}
    eligibility_lookup = oom_eligibility_lookup or {}
    floor_enabled_lookup = oom_floor_enabled_lookup or {}
    floor_reset_lookup = oom_floor_reset_lookup or {}
    gate_lookup = health_gate_lookup or {}
    autoscalers = hpa_lookup or {}
    hpa_failed = hpa_failed_namespaces or set()
    hpa_unreadable = hpa_unreadable_namespaces or set()

    # Pre-scan for (namespace, target_name) collisions across kinds.
    # Kubernetes lets a Deployment and a StatefulSet share a name in the
    # same namespace; the CR CRD does NOT (CR is namespace-scoped, name is
    # unique per kind per namespace, but we write all workload kinds to
    # the SAME CR kind = ResourceOverride). Without disambiguation, two
    # WebhookEntry objects share `cr_name`, two CR docs in the same file
    # collide, and apiserver rejects the second on apply. Detected here
    # so the non-collision case (99%+ of installs) keeps the bare
    # workload-name as `cr_name` and only the affected pair gets
    # disambiguated with a kind prefix.
    collision_keys = cr_name_collisions([rec for rec, _ in workloads_with_configs])

    # The safety queries (long peak, near-miss, throttle) are optional by nature: they run in the
    # worker pool before the per-workload pass, under one time budget, and what is not read in time
    # is "no signal" (see `prometheus.begin_safety_phase`).
    _prom.begin_safety_phase(max((cfg.resource.safety_query_budget_seconds
                                  for _r, cfg in workloads_with_configs), default=0))
    _prefetch_safety(workloads_with_configs, state_lookup, collision_keys, eligibility_lookup,
                     floor_reset_lookup)

    for rec, cfg in workloads_with_configs:
        _runstats.begin_workload(rec)
        wl_key = (rec.namespace, rec.target_name)
        cr_name = cr_name_for(rec, collision_keys)
        # k8s name limit is 63 chars per RFC 1123.
        # Without a guard, `kubectl apply -f <cr.yaml>` rejects the CR
        # with "invalid metadata.name: must be no more than 63
        # characters". The collision-prefix path (`deployment-<name>`
        # adds 11 chars) makes this easy to trip for workloads with
        # 53+ char names. Skip with a clear warning so the operator
        # sees the issue (instead of ArgoCD reporting a per-sync CR
        # apply failure with the same message every reconcile loop).
        if len(cr_name) > CR_NAME_MAX:
            _log.warning(
                "[cr-name-too-long] %s/%s: derived CR name %r is %d chars, "
                "exceeds k8s 63-char limit. Workload skipped — rename the %s "
                "(target_name=%r) to fit. Affects collisions with the "
                "kind-prefix (e.g. 'deployment-<name>') most often.",
                rec.namespace, rec.target_name, cr_name, len(cr_name),
                rec.target_kind.lower(), rec.target_name,
            )
            _runstats.skip_workload("cr_name_too_long")
            continue
        # The oom_state_lookup is keyed by (ns, cr_name) — since fetch_oom_state
        # reads CR names from apiserver, we need to look up using THE SAME
        # name we'll write. For colliding workloads the apiserver may have
        # a stale CR under the bare name (pre-collision) — that's orphaned
        # automatically by the prune-orphan pass.
        oom_state = state_lookup.get((rec.namespace, cr_name))
        # Bucket events for THIS workload — keyed by container name only.
        wl_events: dict[str, OomEvent] = {
            container: ev
            for (ns, name, container), ev in events_lookup.items()
            if (ns, name) == wl_key
        }
        # Default to feature-on; main.cmd_sync is responsible for resolving
        # per-workload eligibility upstream.
        eligible = eligibility_lookup.get(wl_key, True)
        floor_enabled = floor_enabled_lookup.get(wl_key, True)
        floor_reset = floor_reset_lookup.get(wl_key, False)

        hpa_out: dict = {}
        try:
            if getattr(rec, "resolve_failed", False):
                # `cmd_sync` could not resolve this workload's overrides (already
                # logged there): do not compute it from the wrong configuration.
                raise _OverridesUnresolved("overrides could not be resolved")
            containers_payload, oom_annotations, held = _build_containers_payload(
                rec, cfg,
                oom_state=oom_state,
                oom_events=wl_events,
                oom_eligible=eligible,
                oom_floor_enabled=floor_enabled,
                oom_floor_reset=floor_reset,
                health_gate_enabled=gate_lookup.get(wl_key, True),
                hpa_step=_hpa_step_for(rec, cfg, oom_state, autoscalers, hpa_failed, hpa_unreadable,
                                       pod_requests_lookup),
                hpa_out=hpa_out,
            )
        except Exception as exc:  # noqa: BLE001 — isolate one workload from the run
            # Telemetry about the failure must never break the isolation itself.
            _observe_workload_failure(exc)
            if not isinstance(exc, _OverridesUnresolved):
                _log.error(
                    "[workload-error] %s/%s: could not compute its ResourceOverride (%s: %s) — "
                    "skipped this sync; its committed CR is left as it is",
                    rec.namespace, rec.target_name, type(exc).__name__, _safe_exc_text(exc),
                    extra={"namespace": rec.namespace, "workload": rec.target_name, "status": "error"},
                )
            _WORKLOAD_BUILD_ERRORS.append(wl_key)
            # A dry-run placeholder: carried forward as-is by the write-back
            # (gitops keeps the committed doc, direct mode applies nothing),
            # so a failure never reads as "workload gone".
            try:
                selector = _derive_selector(rec)
            except Exception:  # noqa: BLE001
                selector = {}
            out.append(WebhookEntry(
                namespace=rec.namespace, cr_name=cr_name, selector_labels=selector,
                containers=[], create_mr=cfg.create_mr, dry_run=True,
                carried_reason="its ResourceOverride could not be computed (see [workload-error])",
            ))
            continue
        held_report.extend(
            HeldContainer(rec.namespace, rec.target_name, container, reason)
            for container, reason in sorted(held.items())
        )
        if not containers_payload:
            # Nothing computed for this workload this sync (no Prometheus data, a bounds
            # conflict, every container skipped). Its committed CR must survive: dropping
            # the entry would remove the doc from the namespace file and GitOps would prune
            # the CR (direct mode keeps it through `PruneScope.keep`). A dry-run
            # placeholder carries the committed doc forward and applies nothing.
            try:
                selector = _derive_selector(rec)
            except Exception:  # noqa: BLE001
                selector = {}
            out.append(WebhookEntry(
                namespace=rec.namespace, cr_name=cr_name, selector_labels=selector,
                containers=[], create_mr=cfg.create_mr, dry_run=True,
                carried_reason=(
                    "held, " + "; ".join(f"{c}: {r}" for c, r in sorted(held.items()))
                    if held else "no recommendation was computed this sync"),
            ))
            continue
        hpa_section = hpa_out.get("section")
        hpa_report = hpa_out.get("report") or []
        hpa_annotations = hpa_out.get("annotations") or {}
        _runstats.hpa_outcome(rec.namespace, hpa_out.get("outcome", "none"))
        out.append(WebhookEntry(
            namespace=rec.namespace,
            cr_name=cr_name,
            selector_labels=_derive_selector(rec),
            containers=containers_payload,
            oom_annotations=oom_annotations,
            # Per-workload routing. `cfg.create_mr` is the EFFECTIVE value
            # (resolver already merged helm < ns < workload). A single
            # sync can produce two buckets for the same repo: workloads
            # whose operator opted out of review (false) push direct,
            # everyone else opens a Merge Request.
            create_mr=cfg.create_mr,
            # Per-workload dry-run. `cfg.dry_run` is the EFFECTIVE value
            # (resolver merged helm < ns < workload).
            dry_run=cfg.dry_run,
            hpa=hpa_section,
            hpa_report=hpa_report,
            hpa_webhook=cfg.hpa_webhook_enabled,
            hpa_annotations=hpa_annotations,
        ))
    _runstats.end_scopes()
    for entry in out:
        entry.owner = owner
    _prom.end_safety_phase()
    return out, held_report


def _hpa_step_for(rec, cfg, oom_state, autoscalers, failed_namespaces, unreadable_namespaces,
                  pod_requests_lookup):
    """The HPA step of one workload as the callable `_build_containers_payload` runs."""
    def step(payload, *, oom_memory_up, oom_containers, oom_limits=None, derive_only=False,
             usage_skipped=()):
        return _apply_hpa(
            rec, cfg, payload,
            oom_state=oom_state, oom_memory_up=oom_memory_up, oom_containers=oom_containers,
            oom_limits=oom_limits, derive_only=derive_only, usage_skipped=usage_skipped,
            unreadable_namespaces=unreadable_namespaces,
            autoscalers=autoscalers, failed_namespaces=failed_namespaces,
            pod_requests=(pod_requests_lookup or {}).get((rec.namespace, rec.target_name))
            if pod_requests_lookup is not None else None,
            pods_known=pod_requests_lookup is not None,
        )
    return step


def _hpa_container_states(rec, payload: list[dict], prev_res: dict, pod_requests: dict | None = None,
                           usage_skipped=()) -> list:
    """Per-container inputs for the HPA planner, in canonical units: what pods
    run with today, what the pipeline just recommended, the usage the
    recommendation was built from, and the value to hold a request at.

    With `pod_requests` (the requests of a running pod, `{container: {cpu,
    memory}}`) the baseline is what that pod actually runs with, and a
    container the workload spec does not list — one injected at admission —
    is included, because the autoscaler's utilization is computed over every
    container of the pod. Without it the baseline is the live CR, else the
    pod template.
    """
    by_name = {p["name"]: p for p in payload}

    def _canon(cpu, mem):
        return {"cpu": (_parse_cpu_m(cpu) or None) if cpu else None,
                "memory": (_parse_memory_bytes(mem) or None) if mem else None}

    states = []
    seen = set()
    skipped = set(getattr(rec, "skip_containers", None) or ())
    for c in rec.containers:
        seen.add(c.container_name)
        live = (prev_res.get(c.container_name) or {}).get("requests") or {}
        tmpl = (c.template_resources or {}).get("requests") or {}
        now = (by_name.get(c.container_name) or {}).get("requests") or {}
        held = _canon(live.get("cpu") or tmpl.get("cpu"), live.get("memory") or tmpl.get("memory"))
        running = (pod_requests or {}).get(c.container_name)
        if running is not None:
            # No CR / template value to hold at: hold at what the pod has.
            held = {r: held[r] if held[r] is not None else running.get(r) for r in ("cpu", "memory")}
        baseline = ({r: (running.get(r) or held[r]) for r in ("cpu", "memory")}
                    if running is not None else dict(held))
        states.append(_hpa.ContainerState(
            name=c.container_name, baseline=baseline, held=held,
            new={"cpu": _parse_cpu_m(now["cpu"]) if "cpu" in now else None,
                 "memory": _parse_memory_bytes(now["memory"]) if "memory" in now else None},
            usage={"cpu": c.observed_cpu_m, "memory": c.observed_memory_bytes},
            sized=c.container_name not in skipped,
            usage_skipped=c.container_name in usage_skipped,
        ))
    for name, req in (pod_requests or {}).items():
        if name not in seen:
            states.append(_hpa.ContainerState(name=name, baseline=dict(req), held=dict(req), sized=False))
    return states


def _hpa_settle_container(entry: dict, bounds: ResourceBounds, *, rc, template: dict | None,
                          live: dict | None, oom_limit: int = 0) -> dict | None:
    """Re-apply the hard invariants to one container after the HPA step moved
    a request, through the SAME tail every other value goes through
    (`_finalize_resources`): ceilings, floors, the limit policy, limit >= request,
    `emitCpuLimits`. A request the HPA step raised therefore never leaves a limit
    below it (the limit follows under `compute` and `raiseLimitsIfNeeded`,
    bounded by the ceilings; under `keepLimits` the request is clamped to the kept
    limit), and a ceiling lowers the request instead of being exceeded. Returns the
    CR entry in emitted form, or None when nothing is left."""
    cpu_lp, mem_lp = rc.effective_cpu_limit_policy, rc.effective_memory_limit_policy
    res = {"requests": dict(entry.get("requests") or {}),
           "limits": dict(entry.get("limits") or {})}
    # Under `compute` the limit FOLLOWS a request the HPA step raised (a request
    # above its limit is rejected at admission). The ceilings in the shared tail
    # then still win: a limit ceiling below the request lowers the request. The
    # other policies decide the limit themselves (`raiseLimitsIfNeeded` raises it,
    # `keepLimits` clamps the request to the kept limit).
    for key, parse, policy in (("cpu", _parse_cpu_m, cpu_lp), ("memory", _parse_memory_bytes, mem_lp)):
        req, lim = res["requests"].get(key), res["limits"].get(key)
        if policy == _LP_COMPUTE and req and lim and parse(lim) < parse(req):
            res["limits"][key] = req
    managed = cpu_lp != _LP_COMPUTE or mem_lp != _LP_COMPUTE
    if managed:
        # Seed the limits from the pod template first (step 1b), as the main pipeline does:
        # the entry carries no limit a policy only passes through, and without one the
        # ceilings would not see the limit a raised request has to fit under.
        mem_now = (res.get("limits") or {}).get("memory")
        seed_oom = oom_limit if (mem_now and _parse_memory_bytes(mem_now) >= oom_limit) else 0
        res, _pt, _n = apply_limit_policy(
            res, cpu_policy=cpu_lp, memory_policy=mem_lp, raise_ratio=rc.limit_raise_ratio,
            live=live, template=template or {}, bounds=bounds, emit_cpu_limits=rc.emit_cpu_limits,
            oom_limit_bytes=seed_oom)
        # A limit seeded only by an OOM floor (the template has none) can sit below a request the
        # pipeline settled on. Under `raiseLimitsIfNeeded` the limit follows the request; letting the
        # ceilings below lower the request to it would undo the pipeline (and break growOnly).
        # `keepLimits` is the policy that clamps the request to the kept limit, and still does.
        for key, parse, policy in (("cpu", _parse_cpu_m, cpu_lp), ("memory", _parse_memory_bytes, mem_lp)):
            req, lim = res["requests"].get(key), res["limits"].get(key)
            if policy == _LP_RAISE and req and lim and parse(lim) < parse(req):
                res["limits"][key] = req
    res, _pre, passthrough, _notes = _finalize_resources(
        res, bounds=bounds, rc=rc, cpu_lp=cpu_lp, mem_lp=mem_lp,
        lp_live=live, lp_template=template or {}, oom_limit_bytes=oom_limit)
    return _payload_entry(entry["name"], res, rc.emit_cpu_limits,
                          lp_passthrough=passthrough if managed else None)


def _hpa_apply_moves(payload: list[dict], moves: dict, settle,
                     oom_containers=(), bound=None, headroom_raises=()) -> list[dict]:
    """Apply `{container: {resource: value | None}}` request moves to the
    payload (None drops the request) and re-settle the hard invariants with
    `settle(entry)`. `bound(container, resource, value)` bounds a moved request by
    growOnly / shrinkOnly / maxChangePercent against the live CR, like every other
    move; an OOM container's memory is exempt (OOM safety wins).

    OOM safety always wins: for a container with a fresh OOM or a sticky
    floor the memory request is never moved below what the pipeline settled
    on (holds and `hpaSkipScaledResources` included); the limit is not
    touched by a move, so the OOM-bumped limit stays.

    The exemption covers OOM-driven values only: a headroom raise (`headroom_raises`,
    `(container, resource)`) of an OOM container's memory is still bounded, floored at
    the request the pipeline settled on, so it cannot jump past maxChangePercent."""
    raises = set(headroom_raises or ())
    settled_req: dict[tuple[str, str], int] = {}   # the pipeline's request, the floor of a bounded raise

    def _bounded(name: str, resource: str, value: int) -> int:
        if not (resource == "memory" and name in oom_containers):
            return bound(name, resource, value)
        if (name, resource) not in raises:
            return value          # an OOM-driven value: exempt
        return max(bound(name, resource, value), settled_req.get((name, resource), 0))

    new_payload: list[dict] = []
    pre: dict[str, dict] = {}         # the entry with the moved requests, before the hard invariants
    intended: dict[str, dict] = {}    # {container: {resource: request the step wants}}
    for entry in payload:
        moved = moves.get(entry["name"])
        if moved:
            entry = {**entry, "requests": dict(entry.get("requests") or {})}
            for resource, value in moved.items():
                cur = entry["requests"].get(resource)
                if cur:
                    settled_req[(entry["name"], resource)] = (
                        _parse_cpu_m(cur) if resource == "cpu" else _parse_memory_bytes(cur))
                if resource == "memory" and entry["name"] in oom_containers:
                    if cur and (value is None or _parse_memory_bytes(cur) > value):
                        continue
                planned = value       # the share the plan gives this container, before any bound
                if value is not None and bound is not None:
                    value = _bounded(entry["name"], resource, value)
                if value is None:
                    entry["requests"].pop(resource, None)
                else:
                    entry["requests"][resource] = f"{value}m" if resource == "cpu" else _fmt_memory(str(value))
                    intended.setdefault(entry["name"], {})[resource] = planned
            pre[entry["name"]] = entry
            entry = settle(entry)
            if entry is None:
                continue
        new_payload.append(entry)

    # The step plans the POD-level request and spreads it over the containers. When the hard
    # invariants (a kept limit, a ceiling) cap one container below its share, the shortfall is
    # handed to the containers that are not capped, so the pod keeps the request the plan
    # needs; otherwise the pod's request shrinks a little every sync (the next plan starts from
    # the smaller one) and the sizing never settles.
    pos = {e["name"]: i for i, e in enumerate(new_payload)}
    capped: set[tuple[str, str]] = set()   # a container that hit an invariant never receives again
    for _round in range(len(intended) + 1):
        moved_any = False
        for resource, parse in (("cpu", _parse_cpu_m), ("memory", _parse_memory_bytes)):
            short, receivers = 0, []
            for name, want in intended.items():
                if resource not in want or name not in pos:
                    continue
                have = parse((new_payload[pos[name]].get("requests") or {}).get(resource) or "0") or 0
                # (a bound or an invariant that keeps a container below its share; a rounding step
                # (a request is written in Mi / m) or a deadband-sized difference is not a cap)
                if have + max(_MIB if resource == "memory" else 1, want[resource] * 0.02) <= want[resource]:
                    short += want[resource] - have
                    want[resource] = have
                    capped.add((name, resource))
                elif (name, resource) not in capped:
                    receivers.append(name)
            if short <= 0 or not receivers:
                continue
            total = sum(intended[n][resource] for n in receivers) or len(receivers)
            for name in receivers:
                share = intended[name][resource] or 1
                add = short * share // total if total != len(receivers) else short // len(receivers)
                if add <= 0:
                    continue
                value = intended[name][resource] + add
                if bound is not None:
                    # (an OOM container's OOM-driven memory is exempt from the bounds, as in the
                    # first pass: the bound would cut it back to a fraction of its live / template
                    # request; a headroom raise of it is bounded, floored at the settled request)
                    value = _bounded(name, resource, value)
                ent = {**pre[name], "requests": dict(pre[name].get("requests") or {})}
                ent["requests"][resource] = f"{value}m" if resource == "cpu" else _fmt_memory(str(value))
                pre[name] = ent
                settled = settle(ent)
                if settled is None:
                    continue
                intended[name][resource] = value
                new_payload[pos[name]] = settled
                moved_any = True
        if not moved_any:
            break
    return new_payload


def _hpa_query_usage(cfg, rec, container: str, resource: str) -> int | None:
    """Observed usage of one container at the request percentile / window
    (margin not applied), for a container the recommendation did not cover
    (a skipped or injected one). None when it cannot be read."""
    if not cfg.prometheus_url:
        return None
    from src.prometheus import query_cpu_request_m, query_mem_request_bytes
    rc = cfg.resource
    try:
        if resource == "cpu":
            v = query_cpu_request_m(cfg.prometheus_url, rec.namespace, container, rec.target_name,
                                    rc.cpu_percentile, rc.cpu_request_window)
        else:
            v = query_mem_request_bytes(cfg.prometheus_url, rec.namespace, container, rec.target_name,
                                        rc.mem_percentile, rc.mem_request_window)
    except Exception:
        return None
    return round(v) if v is not None else None


def _hpa_query_load(cfg, rec, container: str, resource: str) -> int | None:
    """Workload-level load of one container (its usage summed across the workload's pods, at
    the request percentile / window), for the idle-HPA headroom check. None when it cannot be
    read; the check then falls back to the per-pod usage."""
    if not cfg.prometheus_url:
        return None
    from src.prometheus import query_workload_load
    rc = cfg.resource
    pct, window = ((rc.cpu_percentile, rc.cpu_request_window) if resource == "cpu"
                   else (rc.mem_percentile, rc.mem_request_window))
    try:
        return query_workload_load(cfg.prometheus_url, rec.namespace, container, rec.target_name,
                                   resource, pct, window, kind=getattr(rec, "target_kind", None))
    except Exception:
        return None


def _hpa_query_peak(cfg, rec, container: str, window: str) -> int | None:
    """Cpu peak of one container over `window` as an HPA sees it (the highest average across
    the workload's pods), for the idle-HPA headroom check. None when it cannot be read; the
    check then covers the usage percentile alone."""
    if not cfg.prometheus_url:
        return None
    from src.prometheus import query_workload_peak
    try:
        return query_workload_peak(cfg.prometheus_url, rec.namespace, container, rec.target_name,
                                   window, kind=getattr(rec, "target_kind", None))
    except Exception:
        return None


def _hpa_query_scale_out(cfg, autoscaler, window: str) -> int | None:
    """The most replicas the autoscaler ran over `window`, for the scale-out floor. None when
    it cannot be read; the floor then holds the cpu request at its current value."""
    if not cfg.prometheus_url:
        return None
    from src.prometheus import query_autoscaler_max_replicas
    try:
        return query_autoscaler_max_replicas(cfg.prometheus_url, autoscaler.namespace,
                                             autoscaler.name, window)
    except Exception:
        return None


def _log_hpa_manual_summary(entries: list, direct: bool = False) -> None:
    """ONE warning per run listing the autoscaler targets that must change but
    that the webhook does not apply (`webhook.hpa.enabled` off). In gitops
    mode the MR description lists them too; in direct mode there is no MR —
    the CR's `spec.hpa` and its `ResourcesUpdated` Events carry the change."""
    rows = [f"{e.namespace}/{e.cr_name} {mp.autoscaler_kind}/{mp.autoscaler_name} {mp.resource} "
            f"{mp.live_target}% -> {mp.new_target}%"
            for e in entries if not e.hpa_webhook
            for mp in e.hpa_report if mp.needs_autoscaler_change]
    if not rows:
        return
    shown = "; ".join(rows[:20]) + (f"; +{len(rows) - 20} more" if len(rows) > 20 else "")
    _log.warning(
        "[hpa] %d autoscaler target(s) must change to keep the scale point but webhook.hpa.enabled "
        "is false, so they are NOT applied — set them by hand (%s): %s",
        len(rows),
        ("see the ResourceOverride's spec.hpa and its ResourcesUpdated Events" if direct
         else "the MR description lists them"),
        shown, extra={"status": "hpa-not-applied", "count": len(rows)})


# Autoscalers already reported as static (minReplicas == maxReplicas) this run.
_HPA_STATIC_LOGGED: set[tuple] = set()


def _hpa_workload_outcome(plan_metrics) -> str:
    """One outcome for a workload from its per-metric plans (the most intrusive wins)."""
    seen = set()
    for mp in plan_metrics:
        if mp.request_action == "raised-for-headroom":
            seen.add("raised_for_headroom")
        elif mp.request_action in _hpa.SCALE_OUT_ACTIONS:
            seen.add("scale_out_floor")
        elif mp.request_action == "clamped":
            seen.add("clamped")
        elif mp.request_action == "held":
            seen.add("held_unknown")
        branch = (mp.branch or "").replace("-", "_")
        seen.add(branch if branch in _hpa.HPA_OUTCOMES else "skipped")
    for name in ("held_unknown", "scale_out_floor", "raised_for_headroom", "clamped", "bounded",
                 "saturated_increase", "adjusted", "unusable", "skipped", "unchanged"):
        if name in seen:
            return name
    return "none"


class _HpaJournal:
    """Log lines of one HPA step, held back until the caller knows whether the
    run is the one that counts (`flush`) or only a probe (dropped)."""

    def __init__(self) -> None:
        self._lines: list[tuple] = []
        # Fixed vocabulary (see HPA_OUTCOMES): what the step did for the workload.
        self.outcome: str = "none"
        self.reason: str = ""
        self.autoscaler: str = ""
        self.anchor_in: dict = {}
        self.anchor_out: str = ""
        self.plan: list = []

    def _add(self, level: str, msg: str, args: tuple, kw: dict, once_key=None) -> None:
        self._lines.append((level, msg, args, kw, once_key))

    def info(self, msg: str, *args, **kw) -> None:
        self._add("info", msg, args, kw)

    def warning(self, msg: str, *args, **kw) -> None:
        self._add("warning", msg, args, kw)

    def once(self, key, level: str, msg: str, *args, **kw) -> None:
        self._add(level, msg, args, kw, once_key=key)

    def flush(self) -> None:
        for level, msg, args, kw, once_key in self._lines:
            if once_key is not None:
                if once_key in _HPA_STATIC_LOGGED:
                    continue
                _HPA_STATIC_LOGGED.add(once_key)
            getattr(_log, level)(msg, *args, **kw)
        self._lines = []


def _apply_hpa(
    rec, cfg: Config, payload: list[dict], *,
    oom_state: dict | None, oom_memory_up: bool, autoscalers: dict, failed_namespaces: set[str],
    pod_requests: dict | None = None, pods_known: bool = False,
    oom_containers=(), oom_limits: dict | None = None, unreadable_namespaces=(),
    derive_only: bool = False, usage_skipped=(),
) -> tuple[list[dict], dict | None, list, dict, "_HpaJournal"]:
    """HPA-aware step: `(payload, spec.hpa block | None, per-metric plans, CR annotations,
    journal)`; the journal holds the log lines, which the caller flushes only for the
    run whose result is kept (a speculative run for the apply thresholds stays silent).

    Runs after every other pipeline step. It may move a request (the
    `preserve` modes, the idle-HPA headroom rule, `hpaSkipScaledResources`),
    then the hard invariants run again and the targets are derived from the
    requests that actually end up in the CR.

    When the autoscaler state is **unknown or ambiguous** — discovery failed or
    was not permitted (403 is unknown, not absent), two autoscalers claim the
    workload, an autoscaler is generated by a scaler with no working adapter,
    the effective bounds contradict each other — the target cannot be kept in
    step, so the resources the autoscaler scales on are **held** at the live CR
    values (the pod template's when there is no CR) and the CR's `spec.hpa`
    and anchor are carried forward unchanged. One WARNING per workload names
    the reason. Dropping the section would revert the autoscaler at its next
    admission; rightsizing without it would silently move the scale point.

    The scale-point anchor outlives the autoscaler for `hpaAnchorRetentionHours`
    (absent, no cpu/memory metric, `hpaMode: ignore`, a static HPA): the same
    autoscaler reappearing inside the window reuses it instead of resetting
    the scale point. OOM-driven memory increases are applied in every hold.

    `derive_only` (the apply-threshold hold): the requests are already the live ones
    and must not move. The step still derives the autoscaler targets and the anchor
    from them, but never changes a request.
    """
    rc = cfg.resource
    who = f"{rec.namespace}/{rec.target_name}"
    jl = _HpaJournal()
    live_hpa = (oom_state or {}).get("hpa") or None
    live_anns = (oom_state or {}).get("annotations") or {}
    carried = ({_hpa.HPA_ANCHOR_ANNOTATION: live_anns[_hpa.HPA_ANCHOR_ANNOTATION]}
               if _hpa.HPA_ANCHOR_ANNOTATION in live_anns else {})
    now_epoch = int(_utcnow().timestamp())

    def _carry_anchor() -> dict:
        """The anchor annotation, kept for the retention window."""
        parsed = _hpa.parse_anchor(live_anns)
        if not parsed or rc.hpa_anchor_retention_hours <= 0:
            return {}
        seen = parsed.get("seen")
        if seen is None or now_epoch - seen > rc.hpa_anchor_retention_hours * 3600:
            return {}
        return carried

    if rc.hpa_mode == _hpa.IGNORE:
        jl.outcome = "ignore"
        return payload, None, [], _carry_anchor(), jl
    prev_res = (oom_state or {}).get("containers") or {}
    bounds = ResourceBounds.from_config(
        cpu_cap_mult=rc.cpu_limit_multiplier, mem_cap_mult=rc.memory_limit_multiplier,
        min_cpu_limit_m=cfg.min_cpu_limit_m, min_memory_limit_mi=cfg.min_memory_limit_mi, rc=rc)
    found = list(autoscalers.get((rec.namespace, rec.target_kind, rec.target_name)) or [])
    containers = {c.container_name: c for c in rec.containers}

    grow_only, shrink_only = cfg.grow_only, cfg.shrink_only
    cap_pct = rc.max_change_percent
    bound_hits: dict[tuple[str, str], list[str]] = {}   # what bounded each moved request

    def _bound(name: str, resource: str, value: int) -> int:
        """A request the HPA step moved is bounded like any other move: shrinkOnly allows
        no raise, growOnly no cut, maxChangePercent caps the step (baseline: the live CR,
        else the pod template). When that keeps the scale point from being held, the
        target is derived from the bounded request (and clamped to its bounds)."""
        parse = _parse_cpu_m if resource == "cpu" else _parse_memory_bytes
        live_v = ((prev_res.get(name) or {}).get("requests") or {}).get(resource)
        live_n = parse(live_v) if live_v else None
        out = value
        reasons: list[str] = []

        def _note(before, after, why):
            if before != after and why not in reasons:
                reasons.append(why)
        if live_n is not None:
            if grow_only and shrink_only:
                _note(out, live_n, "growOnly / shrinkOnly")
                out = live_n
            elif shrink_only and out > live_n:
                _note(out, live_n, "shrinkOnly")
                out = live_n
            elif grow_only and out < live_n:
                _note(out, live_n, "growOnly")
                out = live_n
        base_n = live_n
        if base_n is None and cap_pct > 0:
            c = containers.get(name)
            t_v = (((getattr(c, "template_resources", None) or {}).get("requests") or {}).get(resource))
            base_n = parse(t_v) if t_v else None
        if cap_pct > 0 and base_n:
            hi = int(base_n * (1 + cap_pct / 100.0))
            lo = -(-int(base_n * (100 - cap_pct)) // 100)
            _note(out, min(max(out, lo), hi), "maxChangePercent")
            out = min(max(out, lo), hi)
        # Damping: the step sizes around the pods' running requests, which follow what it wrote, so
        # without a deadband its own feedback crawls the request a few millicores per sync. A move
        # within the deadband of the live request is not made; the target is derived from the kept one.
        if live_n and rc.hpa_request_deadband_percent >= 0:
            floor_abs = 5 if resource == "cpu" else 8 * _MIB
            if abs(out - live_n) <= max(live_n * rc.hpa_request_deadband_percent / 100.0, floor_abs) \
                    and rc.hpa_request_deadband_percent > 0:
                _note(out, live_n, "hpaRequestDeadbandPercent")
                out = live_n
        if reasons:
            bound_hits.setdefault((name, resource), [])
            for why in reasons:
                if why not in bound_hits[(name, resource)]:
                    bound_hits[(name, resource)].append(why)
        if out != value:
            jl.info("  [hpa] %s: the %s request the step wanted (%s) is bounded to %s by growOnly / "
                    "shrinkOnly / maxChangePercent / the request deadband; the target is derived from the kept request",
                    who, resource, value, out)
        return out

    def _settle(entry: dict) -> dict | None:
        c = containers.get(entry["name"])
        return _hpa_settle_container(
            entry, bounds, rc=rc, template=getattr(c, "template_resources", None) or {},
            live=prev_res.get(entry["name"]),
            # The memory limit an OOM bump / sticky floor imposed on THIS container
            # (0 = none), never the limit the entry happens to carry: a limit a
            # previous step raised for another reason must be able to come back down.
            oom_limit=(oom_limits or {}).get(entry["name"], 0))

    def _unknown(reason: str, *, all_if_none: bool = False, code: str = "unknown"):
        scaled = ({e.get("resource") for e in (live_hpa or {}).get("metrics") or []}
                  | {m.resource for a in found for m in a.utilization_metrics()})
        scaled.discard(None)
        if not scaled and all_if_none:
            scaled = {"cpu", "memory"}
        states = _hpa_container_states(rec, payload, prev_res, pod_requests)
        moves = _hpa.hold_requests(states, scaled)
        jl.warning(
            "  [hpa] %s: %s — holding the %s request(s) at their current values and keeping "
            "spec.hpa unchanged until the autoscaler state is known",
            who, reason, "/".join(sorted(scaled)) or "(no)",
            extra={"namespace": rec.namespace, "workload": rec.target_name, "status": "hpa-unknown"})
        jl.outcome, jl.reason = "held_unknown", code
        return (payload if derive_only else _hpa_apply_moves(payload, moves, _settle, oom_containers, _bound),
                live_hpa, [], carried, jl)

    if rec.namespace in unreadable_namespaces:
        return _unknown("the live ResourceOverrides could not be read, so the anchor and the "
                        "baseline are unknown", all_if_none=True, code="unreadable_live_state")
    if rec.namespace in failed_namespaces:
        return _unknown("autoscaler discovery failed or was not permitted in this namespace "
                        "(see the earlier [hpa] warning)", all_if_none=True, code="discovery_failed")
    if rc.hpa_target_min > rc.hpa_target_max:
        return _unknown(f"effective hpaTargetMin ({rc.hpa_target_min}) > hpaTargetMax "
                        f"({rc.hpa_target_max}) after the helm<ns<workload merge; fix the "
                        f"conflicting annotation", code="bounds_conflict")
    owned = [a for a in found if a.owner]
    if owned:
        a = owned[0]
        return _unknown(f"HPA {a.name} is generated by {a.owner[0]}/{a.owner[1]}, so its target "
                        f"cannot be adjusted on the HPA itself; enable the matching scaler "
                        f"adapter in config.hpaAdapters", code="generated_without_adapter")
    # minReplicas == maxReplicas: the autoscaler does not scale horizontally,
    # so there is no scale point to keep — as if there were no HPA.
    live_found = []
    for a in found:
        if a.min_replicas is not None and a.max_replicas is not None and a.min_replicas == a.max_replicas:
            key = (a.namespace, a.kind, a.name)
            jl.once(key, "info", "  [hpa] %s %s/%s: minReplicas == maxReplicas (%d) — not horizontally "
                    "scaling; sized as if there were no autoscaler",
                    who, a.kind, a.name, a.min_replicas)
        else:
            live_found.append(a)
    found = live_found
    if not found:
        return payload, None, [], _carry_anchor(), jl
    if len(found) > 1:
        return _unknown("more than one autoscaler targets this workload ("
                        + ", ".join(f"{a.kind}/{a.name}" for a in found)
                        + "); keep one autoscaler per workload", code="ambiguous_autoscalers")
    a = found[0]
    if not a.metrics:
        return payload, None, [], _carry_anchor(), jl
    if pods_known and pod_requests is None:
        return _unknown("no running pod of the workload could be read, so the pod-level request sum "
                        "(including containers injected at admission) is unknown", code="no_running_pod")

    states = _hpa_container_states(rec, payload, prev_res, pod_requests, usage_skipped)
    if rc.hpa_mode == _hpa.ADJUST:
        # The headroom check needs the usage of EVERY container the metric is
        # computed over — also the ones the tool does not size.
        for resource in sorted({m.resource for m in a.utilization_metrics()}):
            for st in states:
                if st.new.get(resource) is None and st.usage.get(resource) is None and st.baseline.get(resource):
                    st.usage[resource] = _hpa_query_usage(cfg, rec, st.name, resource)
    stored = _hpa.parse_anchor(live_anns)
    if live_anns.get(_hpa.HPA_ANCHOR_ANNOTATION) and (not stored or stored.get("dropped")):
        jl.warning("  [hpa] %s: the stored scale-point anchor is unreadable (%s) — re-anchoring on "
                     "the autoscaler's own target", who,
                     "malformed" if not stored else f"{stored['dropped']} malformed entr(ies) dropped")
    load_fn = None
    if rc.hpa_mode == _hpa.ADJUST and rc.hpa_headroom_load_signal:
        skipped_usage = set(usage_skipped or ())

        def load_fn(name: str, resource: str) -> int | None:
            # A container held this sync (cooldown, health hold) is not queried, like its usage;
            # the load signal is cpu only (see hpa.plan_autoscaler).
            if name in skipped_usage or resource != "cpu":
                return None
            return _hpa_query_load(cfg, rec, name, resource)
    peak_fn = None
    if rc.hpa_mode == _hpa.ADJUST and rc.hpa_headroom_load_signal and rc.hpa_scale_out_floor_window:
        peak_memo: dict = {}

        def peak_fn(name: str, resource: str) -> int | None:
            # Read once per container per sync (the Prometheus helper caches too); cpu only,
            # over the scale-out floor window (see hpa.plan_autoscaler).
            if resource != "cpu":
                return None
            if name not in peak_memo:
                peak_memo[name] = _hpa_query_peak(cfg, rec, name, rc.hpa_scale_out_floor_window)
            return peak_memo[name]
    scale_out_fn = None
    if rc.hpa_mode == _hpa.ADJUST and rc.hpa_scale_out_floor_window:
        scale_out_memo: dict = {}

        def scale_out_fn(autoscaler) -> int | None:
            # Read once per autoscaler per sync (the Prometheus helper caches too); only an
            # autoscaling/v2 HPA has the kube-state-metrics series (see hpa.plan_autoscaler).
            if autoscaler.kind != _hpa.HPA_KIND:
                return None
            k = (autoscaler.namespace, autoscaler.name)
            if k not in scale_out_memo:
                scale_out_memo[k] = _hpa_query_scale_out(cfg, autoscaler, rc.hpa_scale_out_floor_window)
            return scale_out_memo[k]
    plan = _hpa.plan_autoscaler(a, states, rc, cr_hpa=live_hpa,
                                anchors=stored, oom_memory_up=oom_memory_up, load_fn=load_fn,
                                scale_out_fn=scale_out_fn, peak_fn=peak_fn)
    jl.autoscaler = f"{a.kind}/{a.name}"
    jl.anchor_in = dict(stored or {})
    new_payload = payload if derive_only else _hpa_apply_moves(
        payload, plan.requests, _settle, oom_containers, _bound, headroom_raises=plan.headroom_raises)

    final = {
        e["name"]: {
            "cpu": _parse_cpu_m(e["requests"]["cpu"]) if "cpu" in (e.get("requests") or {}) else None,
            "memory": (_parse_memory_bytes(e["requests"]["memory"])
                       if "memory" in (e.get("requests") or {}) else None),
        } for e in new_payload
    }
    for mp in plan.metrics:
        hits: list[str] = []
        for n in mp.scope:
            hits += [w for w in bound_hits.get((n, mp.resource), []) if w not in hits]
        mp.bound_reasons = tuple(hits)
    _hpa.finalize_plan(plan, states, final, rc)

    for note in plan.notes:
        if note.startswith("INFO "):
            jl.info("  [hpa] %s %s/%s: %s", who, a.kind, a.name, note[5:])
        else:
            jl.warning("  [hpa] %s %s/%s: %s", who, a.kind, a.name, note)
    for mp in plan.metrics:
        jl.info("  [hpa] %s %s/%s %s: target %d%% -> %d%% (%s)", who, mp.autoscaler_kind,
                mp.autoscaler_name, mp.resource, mp.old_target, mp.new_target, mp.detail,
                extra={"namespace": rec.namespace, "workload": rec.target_name})
    # The `seen` stamp is refreshed only when the anchor changes or it is a quarter of
    # the retention window old, so a steady-state sync rewrites nothing.
    anchor = plan.anchor_annotation(
        now_epoch, prior=stored,
        refresh_after=int(max(rc.hpa_anchor_retention_hours * 900, 3600)))
    jl.outcome = _hpa_workload_outcome(plan.metrics)
    jl.anchor_out = anchor or ""
    jl.plan = plan.metrics
    return (new_payload, plan.section(), plan.metrics,
            {_hpa.HPA_ANCHOR_ANNOTATION: anchor} if anchor else {}, jl)


def fetch_oom_floors(
    custom_objects_api,
    namespaces: list[str],
) -> dict[tuple[str, str], dict[str, int]]:
    """List ResourceOverride CRs across the given namespaces and pre-parse
    the `oom-floor` annotation per CR.

    Returns `{(namespace, cr_name): {container: bytes}}`. CRs without
    the annotation are absent from the map. Errors per namespace are
    swallowed with a warning so the slow-path still runs end-to-end on
    a partially-degraded apiserver — the worst-case is "no floor
    enforced for some namespaces this cycle," not "sync fails."

    Called once per `cmd_sync` cycle, before `write_back_webhook_all`.
    """
    from kubernetes.client.rest import ApiException
    out: dict[tuple[str, str], dict[str, int]] = {}
    for ns in sorted(set(namespaces)):
        try:
            result = custom_objects_api.list_namespaced_custom_object(
                group="kube-resource-updater.io",
                version="v1",
                namespace=ns,
                plural="resourceoverrides",
            )
        except ApiException as exc:
            _log.warning(
                "[oom-floor] failed to list ResourceOverrides in %s: %s — "
                "slow-path will skip floor enforcement for this namespace.",
                ns, exc,
            )
            continue
        for cr in result.get("items") or []:
            meta = cr.get("metadata") or {}
            cr_name = meta.get("name")
            if not cr_name:
                continue
            anns = meta.get("annotations") or {}
            floor_map = parse_oom_floors_from_annotations(anns)
            if floor_map:
                out[(ns, cr_name)] = floor_map
    return out


class ResourceOverrideCrdMissing(RuntimeError):
    """The `ResourceOverride` CRD is not installed: listing it returned 404.

    A namespaced custom-resource list never 404s for a missing namespace, so
    the only thing a 404 here can mean is "no such resource type". Reported
    once instead of as a failed read per namespace.
    """


def fetch_oom_state(
    custom_objects_api,
    namespaces: list[str],
    failed_namespaces: "set[str] | None" = None,
) -> dict[tuple[str, str], dict]:
    """Bundle apiserver-source CR state per workload.

    Returns `{(ns, cr_name): {"floor":       {container: bytes},
                              "last_event":  {container: rfc3339},
                              "history":     {container: str},
                              "annotations": {full annotations dict},
                              "labels":      {full labels dict},
                              "containers":  {container_name: {"requests": {...}, "limits": {...}}},
                              "hpa":         the CR's `spec.hpa` block ({} when absent)}}`.

    Used for:
      - `_render_cr_doc` carry-forward (annotations + labels survive rebuild)
      - `_apply_oom_bump` dedupe (last_event compared against fresh OomEvent.finished_at)
      - `_apply_grow_shrink` (containers feed the per-workload prev_res lookup
        so grow/shrink can compare against what's currently in the apiserver)
    """
    from kubernetes.client.rest import ApiException
    out: dict = {}
    for ns in sorted(set(namespaces)):
        try:
            result = custom_objects_api.list_namespaced_custom_object(
                group="kube-resource-updater.io",
                version="v1",
                namespace=ns,
                plural="resourceoverrides",
            )
        except ApiException as exc:
            if exc.status == 404:
                raise ResourceOverrideCrdMissing(
                    "the ResourceOverride CRD (resourceoverrides.kube-resource-updater.io) "
                    "is not installed in this cluster — install it with the chart "
                    "(crds.install: true, the default) or apply it yourself; the sync "
                    "reads it in every mode, including dry run"
                ) from exc
            _log.warning(
                "[oom] failed to list ResourceOverrides in %s: %s — "
                "skipping floor enforcement / dedupe / grow-shrink for this namespace.",
                ns, exc,
            )
            if failed_namespaces is not None:
                failed_namespaces.add(ns)
            continue
        for cr in result.get("items") or []:
            meta = cr.get("metadata") or {}
            cr_name = meta.get("name")
            if not cr_name:
                continue
            anns = meta.get("annotations") or {}
            # Per-container res snapshot from the live CR — the source of
            # truth for "what new pods are admitted with right now."
            # Apiserver wins over git for grow/shrink because:
            #   (1) it reflects the state ArgoCD has actually applied,
            #   (2) a hand-patched CR (operator override with selfHeal off)
            #       gets respected as the operator's source of truth,
            #   (3) MR-pending diffs in git haven't taken effect yet and
            #       shouldn't bias the grow/shrink decision.
            containers: dict = {}
            spec = cr.get("spec") or {}
            for c in spec.get("containers") or []:
                cname = c.get("name")
                if not cname:
                    continue
                containers[cname] = {"requests": dict(c.get("requests") or {})}
                if "limits" in c:
                    containers[cname]["limits"] = dict(c.get("limits") or {})
            cnames = list(containers)
            out[(ns, cr_name)] = {
                "floor": parse_oom_floors_from_annotations(anns, cnames),
                "last_event": parse_oom_last_events_from_annotations(anns, cnames),
                "history": parse_oom_boost_history_from_annotations(anns, cnames),
                # Sticky investigation-required flag per
                # container, set after `_OOM_BUMPS_BEFORE_INVESTIGATION`
                # consecutive bumps. Cleared by `oomFloorReset: true`.
                "investigation": parse_oom_investigation_from_annotations(anns, cnames),
                # Floor decay backoff and the throttle floor family (opt-in features).
                "decay_backoff": parse_decay_backoff_from_annotations(anns, cnames),
                "throttle_floor": parse_throttle_floors_from_annotations(anns, cnames),
                "throttle_last_event": parse_throttle_last_events_from_annotations(anns, cnames),
                "throttle_backoff": parse_throttle_backoff_from_annotations(anns, cnames),
                **parse_safety_state_from_annotations(anns, cnames),
                # When `oomFloorReset` last cleared the state, and when the live CR was created:
                # near-miss / throttle evidence older than either is not this CR's to act on.
                "reset_at": (anns.get(OOM_RESET_AT_KEY) or "") if _parse_rfc3339(anns.get(OOM_RESET_AT_KEY)) else "",
                "creation_ts": _normalize_rfc3339(meta.get("creationTimestamp")) or "",
                "annotations": dict(anns),
                "labels": dict(meta.get("labels") or {}),
                "containers": containers,
                # Direct write-back reads these to decide whether the CR
                # changed, which tracking metadata to strip, and which
                # object an Event refers to.
                "selector": dict((spec.get("selector") or {}).get("matchLabels") or {}),
                # The CR's HPA section — baseline for the next HPA plan and
                # the carry-forward when autoscalers cannot be read.
                "hpa": dict(spec.get("hpa") or {}),
                "managed_fields": list(meta.get("managedFields") or []),
                "uid": meta.get("uid", ""),
                "resource_version": meta.get("resourceVersion", ""),
            }
    return out


def _filter_skipped_containers(
    rec: WorkloadRecommendation,
) -> tuple[list, list[str]]:
    """Return (kept_containers, dropped_names).

    Reads `rec.skip_containers` (resolved upstream by main.cmd_sync) and
    drops every ContainerRecommendation whose name is in the set. Init
    containers were never put on `rec.containers` to begin with — see
    `src/workload.list_workloads_in_namespace` — so they don't need a
    second filter pass here.
    """
    skip_set = {n for n in (getattr(rec, "skip_containers", None) or []) if n}
    if not skip_set:
        return list(rec.containers), []
    kept: list = []
    dropped: list[str] = []
    for c in rec.containers:
        if c.container_name in skip_set:
            dropped.append(c.container_name)
        else:
            kept.append(c)
    return kept, dropped


# Per-container OOM annotation prefixes. Each container
# gets its OWN annotation per concept — `oom-floor.<container>`,
# `oom-last-event.<container>`, `oom-boost-history.<container>`.
# Operators get one line per concept per container in `kubectl describe`,
# and `kubectl get -o jsonpath='{...oom-floor.web}'` is a direct lookup.
#
# Migration:  used a single CSV-format key per concept
# (`oom-floor: "web=900Mi,cache=64Mi"`). The parsers below read both
# formats; renderers always emit the new per-container shape, so legacy
# CSVs migrate organically on the first sync after upgrade.
OOM_FLOOR_PREFIX = "kube-resource-updater.io/oom-floor."
OOM_LAST_EVENT_PREFIX = "kube-resource-updater.io/oom-last-event."
OOM_BOOST_HISTORY_PREFIX = "kube-resource-updater.io/oom-boost-history."
# Runaway-bump cap (since 1.22.11). After this many bumps recorded
# in the history annotation, the workload is presumed to have a structural
# memory bug (leak / misconfigured GC / wrong sizing model). Stop bumping;
# stamp `oom-investigation-required.<container>: "true"` so the operator
# sees the workload needs human attention. Sticky until cleared via
# `oomFloorReset: "true"` annotation (same operator escape hatch that
# clears floor / last-event / history).
OOM_INVESTIGATION_PREFIX = "kube-resource-updater.io/oom-investigation-required."

# Floor decay and throttle floors (opt-in; see docs/reference.md "Memory safety" and
# "Throttle-aware CPU"). `oom-decay-backoff.<c>` is the multiplier (1, 2, 4, 8) on
# `oomFloorDecayDays` a new OOM / near-miss earns; the three `throttle-*` keys are the
# sticky CPU limit floor in millicores, when it was last raised (RFC3339Z; the decay
# clock) and the same backoff multiplier.
OOM_DECAY_BACKOFF_PREFIX = "kube-resource-updater.io/oom-decay-backoff."
THROTTLE_FLOOR_PREFIX = "kube-resource-updater.io/throttle-floor."
THROTTLE_LAST_EVENT_PREFIX = "kube-resource-updater.io/throttle-last-event."
THROTTLE_BACKOFF_PREFIX = "kube-resource-updater.io/throttle-decay-backoff."
# Bumps in a row the throttle has not cleared from; the container is flagged
# `throttle-investigation-required` at `cpuThrottleMaxBumps`. `*-decayed-at` is when a floor last
# stepped down (the decay is time-based: one step per `oomFloorDecayStepIntervalHours`).
THROTTLE_BUMPS_PREFIX = "kube-resource-updater.io/throttle-bumps."
THROTTLE_INVESTIGATION_PREFIX = "kube-resource-updater.io/throttle-investigation-required."
OOM_DECAYED_AT_PREFIX = "kube-resource-updater.io/oom-floor-decayed-at."
THROTTLE_DECAYED_AT_PREFIX = "kube-resource-updater.io/throttle-floor-decayed-at."
# One CR-level stamp: when `oomFloorReset` last cleared the state. A near-miss (and throttle
# evidence) older than it is the history the operator just discarded.
OOM_RESET_AT_KEY = "kube-resource-updater.io/oom-reset-at"
_SAFETY_ANNOTATION_PREFIXES = (OOM_DECAY_BACKOFF_PREFIX, THROTTLE_FLOOR_PREFIX,
                               THROTTLE_LAST_EVENT_PREFIX, THROTTLE_BACKOFF_PREFIX,
                               THROTTLE_BUMPS_PREFIX, THROTTLE_INVESTIGATION_PREFIX,
                               OOM_DECAYED_AT_PREFIX, THROTTLE_DECAYED_AT_PREFIX)
DECAY_BACKOFF_CAP = 8
_ANNOTATION_NAME_MAX = 63


def _key_suffix(prefix: str, container: str) -> str:
    """The container part of a per-container annotation key. An annotation key's name is at most
    63 characters (`throttle-investigation-required.` alone is 32), so a container name that does
    not fit after the prefix is cut and followed by `-` and 8 hex digits of its SHA-1; one that fits
    is used as is (the historical key, so existing CRs read back unchanged)."""
    room = _ANNOTATION_NAME_MAX - len(prefix.rsplit("/", 1)[-1])
    if len(container) <= room:
        return container
    digest = hashlib.sha1(container.encode()).hexdigest()[:8]
    return f"{container[:max(1, room - 9)]}-{digest}"


def annotation_key(prefix: str, container: str) -> str:
    """The annotation key a per-container fact is stored under (see `_key_suffix`)."""
    return f"{prefix}{_key_suffix(prefix, container)}"


def _alias_hashed(out: dict, prefix: str, containers) -> dict:
    """Re-key entries stored under a shortened (hashed) suffix to the container's own name."""
    for name in containers or ():
        short = _key_suffix(prefix, name)
        if short != name and short in out:
            out[name] = out.pop(short)
    return out

# Legacy single-key forms.
_LEGACY_OOM_FLOOR_KEY = "kube-resource-updater.io/oom-floor"
_LEGACY_OOM_LAST_EVENT_KEY = "kube-resource-updater.io/oom-last-event"
_LEGACY_OOM_BOOST_HISTORY_KEY = "kube-resource-updater.io/oom-boost-history"

# Compatibility alias — pre-1.11.0 callers referenced this constant.
OOM_BOOST_HISTORY_KEY = _LEGACY_OOM_BOOST_HISTORY_KEY

_OOM_HISTORY_CAP = 10
# Runaway-bump cap. After 5 bumps the operator is auto-
# bumping a real bug. Stop and stamp investigation-required. Must be
# strictly less than `_OOM_HISTORY_CAP` so history always retains the
# evidence the operator needs to diagnose.
_OOM_BUMPS_BEFORE_INVESTIGATION = 5


def _is_oom_annotation(key: str) -> bool:
    """True if the annotation key is one of the OOM-aware tool's keys
    (per-container prefix form OR legacy single-key form). Used by the
    slow-path's `_render_cr_doc` to know which annotations the tool
    owns vs operator-added customs that must be carried forward
    untouched.
    """
    return (
        key.startswith(OOM_FLOOR_PREFIX)
        or key.startswith(OOM_LAST_EVENT_PREFIX)
        or key.startswith(OOM_BOOST_HISTORY_PREFIX)
        or key.startswith(_SAFETY_ANNOTATION_PREFIXES)
        or key == OOM_RESET_AT_KEY
        or key in (_LEGACY_OOM_FLOOR_KEY, _LEGACY_OOM_LAST_EVENT_KEY,
                   _LEGACY_OOM_BOOST_HISTORY_KEY)
    )


def _format_oom_boost_entry(boost: dict) -> str:
    """One history line for ONE container: `<RFC3339Z> <from>→<to> (×<factor>)`,
    plus ` near-miss` when the bump came from a near-miss instead of a kill.

    Per-container annotations keep history per container,
    so each entry is a single container's bump. Caller assembles full
    multi-line history via `_build_oom_boost_history`.
    """
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    tag = f" {boost['kind']}" if boost.get("kind") == "near-miss" else ""
    return f"{ts} {boost['from']}→{boost['to']} (×{boost['bump_factor']:g}){tag}"


def _parse_legacy_csv(annotation_value: str, value_parser=lambda v: v) -> dict[str, str]:
    """Parse the  single-key CSV format `c=v,c=v` to a dict.

    `value_parser` lets callers convert values during parse (e.g. memory
    quantity → bytes). On any per-entry failure, the entry is dropped.
    """
    out: dict = {}
    for entry in (annotation_value or "").split(","):
        entry = entry.strip()
        if not entry or "=" not in entry:
            continue
        name, raw = entry.split("=", 1)
        name = name.strip()
        raw = raw.strip()
        if not name or not raw:
            continue
        try:
            out[name] = value_parser(raw)
        except (ValueError, TypeError):
            # Malformed CSV entry — value didn't parse cleanly. Drop silently;
            # the next sync regenerates from apiserver state, so the bad
            # entry never sticks. Wider exceptions (AttributeError on a
            # surprise type, etc) should surface — they indicate a bug.
            continue
    return out


def parse_oom_floors_from_annotations(annotations: dict[str, str] | None, containers=()) -> dict[str, int]:
    """Read OOM floor entries from a CR's annotations dict.

    Returns `{container: bytes}`. Reads BOTH the per-container prefix
    format AND the single-key CSV format. Per-container entries take precedence on collision.
    Malformed entries are skipped silently.
    """
    if not annotations:
        return {}
    out: dict[str, int] = {}
    legacy = annotations.get(_LEGACY_OOM_FLOOR_KEY)
    if legacy:
        out.update(_parse_legacy_csv(legacy, _parse_memory_bytes))
    for k, v in annotations.items():
        if not k.startswith(OOM_FLOOR_PREFIX):
            continue
        container = k[len(OOM_FLOOR_PREFIX):]
        if not container:
            continue
        try:
            out[container] = _parse_memory_bytes(v)
        except (ValueError, TypeError):
            continue
    return _alias_hashed(out, OOM_FLOOR_PREFIX, containers)


def parse_oom_last_events_from_annotations(annotations: dict[str, str] | None, containers=()) -> dict[str, str]:
    """Read per-container `finishedAt` dedupe keys.

    Same dual-format support as `parse_oom_floors_from_annotations`.
    Values are kept as RFC3339 strings (cheap lex compare).
    """
    if not annotations:
        return {}
    out: dict[str, str] = {}
    legacy = annotations.get(_LEGACY_OOM_LAST_EVENT_KEY)
    if legacy:
        out.update(_parse_legacy_csv(legacy))
    for k, v in annotations.items():
        if not k.startswith(OOM_LAST_EVENT_PREFIX):
            continue
        container = k[len(OOM_LAST_EVENT_PREFIX):]
        if container and v:
            out[container] = v
    return _alias_hashed(out, OOM_LAST_EVENT_PREFIX, containers)


def parse_oom_boost_history_from_annotations(annotations: dict[str, str] | None, containers=()) -> dict[str, str]:
    """Read per-container OOM boost history (multi-line strings).

    Same dual-format support, but the legacy single-key CSV is rendered
    as one giant multi-line block, so we DO NOT parse it as CSV — we
    keep it under a sentinel key `__legacy__` so the migration write
    path knows to drop it. Operators rarely care; the new per-container
    history starts fresh post-migration.
    """
    if not annotations:
        return {}
    out: dict[str, str] = {}
    for k, v in annotations.items():
        if not k.startswith(OOM_BOOST_HISTORY_PREFIX):
            continue
        container = k[len(OOM_BOOST_HISTORY_PREFIX):]
        if container and v:
            out[container] = v
    return _alias_hashed(out, OOM_BOOST_HISTORY_PREFIX, containers)


def floor_annotation_key(container: str) -> str:
    """The `oom-floor.<container>` key — call this rather than concatenating
    by hand, so the prefix and the 63-character rule live in one place.
    """
    return annotation_key(OOM_FLOOR_PREFIX, container)


def last_event_annotation_key(container: str) -> str:
    return annotation_key(OOM_LAST_EVENT_PREFIX, container)


def history_annotation_key(container: str) -> str:
    return annotation_key(OOM_BOOST_HISTORY_PREFIX, container)


def investigation_annotation_key(container: str) -> str:
    """Annotation key for the runaway-bump investigation flag."""
    return annotation_key(OOM_INVESTIGATION_PREFIX, container)


def parse_oom_investigation_from_annotations(
    annotations: dict[str, str] | None, containers=(),
) -> dict[str, bool]:
    """Round-trip read for `oom-investigation-required.<container>` annotations.

    Returns `{container_name: True}` for every container the operator
    should investigate. Empty / None annotations → empty dict. Values
    other than the truthy strings (`"true"`, `"1"`, `"yes"`) are ignored
    — operator can clear via `oomFloorReset: true`, not by setting
    investigation-required to `"false"` (avoids accidental clears from
    tooling that emits empty values).
    """
    out: dict[str, bool] = {}
    if not annotations:
        return out
    for key, value in annotations.items():
        if not key.startswith(OOM_INVESTIGATION_PREFIX):
            continue
        container = key[len(OOM_INVESTIGATION_PREFIX):]
        if not container:
            continue
        if str(value).lower() in ("true", "1", "yes"):
            out[container] = True
    return _alias_hashed(out, OOM_INVESTIGATION_PREFIX, containers)


def _parse_prefixed(annotations: "dict[str, str] | None", prefix: str, parse) -> dict:
    """`{container: parse(value)}` for every `<prefix><container>` annotation; an entry
    that does not parse is dropped (the next sync rewrites it from the live state)."""
    out: dict = {}
    for k, v in (annotations or {}).items():
        if not k.startswith(prefix) or not v:
            continue
        container = k[len(prefix):]
        if not container:
            continue
        try:
            out[container] = parse(v)
        except (ValueError, TypeError):
            continue
    return out


def _parse_backoff(value: str) -> int:
    n = int(value)
    if not 1 <= n <= DECAY_BACKOFF_CAP:
        raise ValueError(value)
    return n


def _parse_throttle_floor(value: str) -> int:
    m = _parse_cpu_m(value)
    if m <= 0:
        raise ValueError(value)
    return m


def _parse_flag(value: str) -> bool:
    if str(value).lower() not in ("true", "1", "yes"):
        raise ValueError(value)
    return True


def _parse_count(value: str) -> int:
    n = int(value)
    if n < 1:
        raise ValueError(value)
    return n


def _parse_stamp(value: str) -> str:
    if _parse_rfc3339(value) is None:
        raise ValueError(value)
    return value


def parse_decay_backoff_from_annotations(annotations: dict[str, str] | None, containers=()) -> dict[str, int]:
    """`oom-decay-backoff.<container>` -> `{container: 1..8}`."""
    return _alias_hashed(_parse_prefixed(annotations, OOM_DECAY_BACKOFF_PREFIX, _parse_backoff),
                         OOM_DECAY_BACKOFF_PREFIX, containers)


def parse_throttle_floors_from_annotations(annotations: dict[str, str] | None, containers=()) -> dict[str, int]:
    """`throttle-floor.<container>` -> `{container: millicores}`."""
    return _alias_hashed(_parse_prefixed(annotations, THROTTLE_FLOOR_PREFIX, _parse_throttle_floor),
                         THROTTLE_FLOOR_PREFIX, containers)


def parse_throttle_last_events_from_annotations(annotations: dict[str, str] | None, containers=()) -> dict[str, str]:
    """`throttle-last-event.<container>` -> `{container: RFC3339Z}`."""
    return _alias_hashed(_parse_prefixed(annotations, THROTTLE_LAST_EVENT_PREFIX, str),
                         THROTTLE_LAST_EVENT_PREFIX, containers)


def parse_throttle_backoff_from_annotations(annotations: dict[str, str] | None, containers=()) -> dict[str, int]:
    """`throttle-decay-backoff.<container>` -> `{container: 1..8}`."""
    return _alias_hashed(_parse_prefixed(annotations, THROTTLE_BACKOFF_PREFIX, _parse_backoff),
                         THROTTLE_BACKOFF_PREFIX, containers)


def parse_safety_state_from_annotations(annotations: dict[str, str] | None, containers=()) -> dict:
    """The remaining per-container facts of the safety features, keyed like `fetch_oom_state`'s entry:
    `throttle_bumps`, `throttle_investigation`, `decayed_at`, `throttle_decayed_at`."""
    def fam(prefix, parse):
        return _alias_hashed(_parse_prefixed(annotations, prefix, parse), prefix, containers)
    return {"throttle_bumps": fam(THROTTLE_BUMPS_PREFIX, _parse_count),
            "throttle_investigation": fam(THROTTLE_INVESTIGATION_PREFIX, _parse_flag),
            "decayed_at": fam(OOM_DECAYED_AT_PREFIX, _parse_stamp),
            "throttle_decayed_at": fam(THROTTLE_DECAYED_AT_PREFIX, _parse_stamp)}


def _count_history_entries(prev_history: str) -> int:
    """Count non-blank lines in an `oom-boost-history.<container>` value."""
    if not prev_history:
        return 0
    return sum(1 for line in prev_history.splitlines() if line.strip())


def _build_oom_boost_history(prev_history: str, new_entry: str) -> str:
    """Prepend a new boost entry to the history string, capped at 10 lines.

    `prev_history` is the existing annotation value (may be empty / missing).
    Newest line goes first so `kubectl describe` shows the latest sync's
    boost on top. Older lines beyond the cap are dropped (FIFO).
    """
    lines = [new_entry]
    if prev_history:
        for line in prev_history.splitlines():
            stripped = line.strip()
            if stripped:
                lines.append(stripped)
    return "\n".join(lines[:_OOM_HISTORY_CAP])


def _log_grow_shrink_clamp(
    rec: WorkloadRecommendation,
    container: str,
    pre: dict,
    post: dict,
    grow_only: bool,
    shrink_only: bool,
) -> None:
    """One log line per container when grow/shrink policy actually clamped a value.

    Skipped when pre == post (no clamp applied). When a clamp does apply,
    the operator should see exactly which field and direction was held
    back, plus the policy flag responsible and how to disable it.
    """
    pre_reqs = (pre or {}).get("requests") or {}
    pre_lims = (pre or {}).get("limits") or {}
    post_reqs = (post or {}).get("requests") or {}
    post_lims = (post or {}).get("limits") or {}

    diffs: list[str] = []
    for section_name, p, q in [("req", pre_reqs, post_reqs), ("lim", pre_lims, post_lims)]:
        for key in ("cpu", "memory"):
            if key in p and p.get(key) != q.get(key):
                # The section is in pre but the value differs in post → clamped.
                # Format: "cpu_req 100m → 250m (held by growOnly)" or similar.
                direction = "growOnly" if grow_only else "shrinkOnly"
                diffs.append(f"{key}_{section_name} {p[key]} → {q.get(key, '—')} ({direction})")
    if not diffs:
        return
    flag = "growOnly" if grow_only and not shrink_only else (
        "shrinkOnly" if shrink_only and not grow_only else "growOnly+shrinkOnly"
    )
    _log.info(
        "  [grow-shrink-clamp] %s/%s/%s: %s — Prom recommended value held by %s; "
        "remove the annotation to allow the change.",
        rec.namespace, rec.target_name, container,
        "  ".join(diffs),
        flag,
    )


# A near-miss this close to a kill (or before it) is the same event.
_NM_SAME_EVENT_MIN = 10


def _container_cutoff(reset_at: str, created_at: str, seen: bool) -> str:
    """RFC3339Z time before which near-miss / throttle evidence is not this CR's to act on: the last
    `oomFloorReset`, and, for a container the CR has no record of, the CR's own creation (a
    recreated CR has no annotations, but the evidence window still holds the old history)."""
    cutoff = reset_at or ""
    if created_at and not seen:
        cutoff = max(cutoff, created_at)
    return cutoff


def _safety_window(base: str, cutoff: str, now: datetime) -> str:
    """`base` (a Prometheus window), shortened to whole hours since `cutoff` when that is shorter."""
    when = _parse_rfc3339(cutoff)
    if when is None:
        return base
    secs = int((now - when).total_seconds())
    if secs >= _prom.window_seconds(base):
        return base
    return f"{max(1, secs // 3600)}h"


def _peak_call(cfg, rec, name: str) -> tuple[tuple, dict]:
    return (cfg.prometheus_url, rec.namespace, name, rec.target_name, cfg.resource.mem_peak_window), {}


def _nm_call(cfg, rec, name: str) -> tuple[tuple, dict]:
    rc = cfg.resource
    return ((cfg.prometheus_url, rec.namespace, name, rec.target_name, rc.mem_request_window,
             rc.mem_near_miss_percent / 100.0), {"signal": rc.mem_near_miss_signal})


def _thr_call(cfg, rec, name: str, floor_m: int, cutoff: str, now: datetime) -> tuple[tuple, dict]:
    rc = cfg.resource
    return ((cfg.prometheus_url, rec.namespace, name, rec.target_name,
             _safety_window(rc.cpu_limit_window, cutoff, now)),
            {"floor_m": floor_m, "min_ratio": rc.cpu_throttle_threshold_percent / 100.0})


def _prefetch_safety(workloads_with_configs, state_lookup, collision_keys, eligibility_lookup,
                     floor_reset_lookup, max_workers: int = 4) -> None:
    """Issue every safety query the per-workload pass will ask, in parallel, so it finds them cached.

    The arguments come from the same `_peak_call` / `_nm_call` / `_thr_call` the pipeline uses, so
    a call that differs only costs a sequential query later, never a wrong answer. Gated only on
    what is static (the knob, the policy, the opt-in); anything else the pipeline still decides."""
    now = _utcnow()
    calls = []
    for rec, cfg in workloads_with_configs:
        rc = cfg.resource
        if not cfg.prometheus_url or getattr(rec, "resolve_failed", False):
            continue
        wl_key = (rec.namespace, rec.target_name)
        state = state_lookup.get((rec.namespace, cr_name_for(rec, collision_keys))) or {}
        reset = floor_reset_lookup.get(wl_key, False)
        skip = {n for n in (getattr(rec, "skip_containers", None) or []) if n}
        for c in rec.containers:
            name = c.container_name
            if name in skip:
                continue
            if rc.mem_peak_window and rc.effective_memory_limit_policy == _LP_COMPUTE:
                a, k = _peak_call(cfg, rec, name)
                calls.append(lambda a=a, k=k: _prom.query_mem_peak(*a, **k))
            reset_at = _rfc3339(now) if reset else (state.get("reset_at") or "")
            created = state.get("creation_ts") or ""
            if (rc.mem_near_miss_percent > 0 and rc.oom_detection_enabled
                    and eligibility_lookup.get(wl_key, True)):
                a, k = _nm_call(cfg, rec, name)
                calls.append(lambda a=a, k=k: _prom.query_mem_near_miss(*a, **k))
            if (rc.cpu_throttle_threshold_percent > 0 and rc.emit_cpu_limits
                    and rc.effective_cpu_limit_policy == _LP_COMPUTE):
                floor_m = 0 if reset else (state.get("throttle_floor") or {}).get(name, 0)
                seen = (not reset) and name in (state.get("throttle_last_event") or {})
                a, k = _thr_call(cfg, rec, name, floor_m, _container_cutoff(reset_at, created, seen), now)
                calls.append(lambda a=a, k=k: _prom.query_cpu_throttle(*a, **k))
    _prom.prefetch_safety_parallel(calls, max_workers=max_workers)


def _build_containers_payload(
    rec: WorkloadRecommendation,
    cfg: Config,
    *,
    oom_state: dict | None = None,
    oom_events: dict[str, OomEvent] | None = None,
    oom_eligible: bool = True,
    oom_floor_enabled: bool = True,
    oom_floor_reset: bool = False,
    health_gate_enabled: bool = True,
    hpa_step=None,
    hpa_out: dict | None = None,
) -> tuple[list[dict], dict[str, str], dict[str, str]]:
    """Compute requests/limits for every container; apply OOM bump + floor + grow/shrink.

    The opt-in safety features (`memPeakWindow`, `memNearMissPercent`, `oomFloorDecayDays`,
    `cpuThrottle*`) slot into the same order, see the "OPERATION ORDER" comment below and
    docs/reference.md. A near-miss is a soft OOM event: it takes the OOM bump path.

    `hpa_step` (optional) is the HPA-aware step: `hpa_step(payload, oom_memory_up=,
    oom_containers=, usage_skipped=)` (the containers whose usage was not queried because
    they are held this sync) returns `(payload, spec.hpa, per-metric plans, CR annotations,
    journal)`. It runs on the value that would be written, BEFORE the apply
    thresholds look at it (so a request it raises for headroom is what the deadband
    compares), and again on the held values when the thresholds hold the workload
    (so the target is derived from the request actually written and nothing moves).
    Its results land in `hpa_out`.

    Returns `(payload, oom_annotations, held)`:
      - `payload`: the `containers[]` list for the CR's spec.
      - `oom_annotations`: the per-container OOM annotation keys this
        sync should stamp on the CR (`oom-floor.<c>` / `oom-last-event.<c>`
        / `oom-boost-history.<c>`, and, for the opt-in memory-safety and
        throttle features, `oom-decay-backoff.<c>` / `throttle-floor.<c>` /
        `throttle-last-event.<c>` / `throttle-decay-backoff.<c>`). Empty
        when the workload had no relevant events and no prior state to
        migrate.
      - `held`: `{container: reason}` for containers whose recommendation
        was NOT recomputed because a sample-quality gate tripped.

    Inputs:
      - `cfg`: per-workload **effective** Config (resolver-merged through
        helm < ns < workload). `cfg.grow_only`, `cfg.shrink_only`, all
        bounds, percentile, margins, OOM toggles already reflect the
        hierarchy. The caller (`_build_entries`) is responsible for
        producing the resolved Config; this function does not re-resolve.
      - `oom_state`: live state for THIS CR from the apiserver
        (`fetch_oom_state`'s entry — see that function's docstring for
        keys). `containers` sub-map is also used as old_res for grow/shrink
        clamping. `None` / missing means no prior CR (first sync for this
        workload) — grow/shrink no-ops because there's no baseline.
      - `oom_events`: detected OOM events for this workload's containers
        keyed by container name. Each is processed with dedupe
        (`finished_at > last_event` from prior state) before bumping.
      - `oom_eligible`: result of `is_oom_detection_enabled` resolved
        through helm < ns < workload chain. When False, we don't bump
        but DO carry forward existing floor as the memory minimum
        (operator opted-out new bumps but historical floors stay
        respected — explicit removal goes through annotation deletion).
      - `health_gate_enabled`: result of `is_health_gate_enabled` resolved
        through the same chain. When True, each container is assessed
        against the sample-quality gates in `src/health.py` BEFORE its
        Prometheus values are read.
    """
    # Apiserver-source old_res for grow/shrink. Each container's previously
    # written `requests` / `limits` from the live CR — that's what new pods
    # admit with right now, the right baseline for "did this value change"
    # comparisons. None on first sync for the workload (no prior CR exists)
    # → grow/shrink no-ops, which is correct (nothing to compare against).
    prev_res_lookup: dict[str, dict] = (oom_state or {}).get("containers") or {}

    # Both flags active = freeze. Log loudly per workload — operator should
    # see this in every sync until they remove one flag (hopefully they
    # didn't set both by accident).
    if cfg.grow_only and cfg.shrink_only:
        _log.warning(
            "  [freeze] %s/%s: growOnly + shrinkOnly both active — workload frozen "
            "at current CR values (only floors/ceilings can still change values; "
            "OOM bumps will be suppressed by shrinkOnly with a separate warning). "
            "Remove one flag to resume normal operation.",
            rec.namespace, rec.target_name,
        )
    rc = cfg.resource
    bounds = ResourceBounds.from_config(
        cpu_cap_mult=rc.cpu_limit_multiplier,
        mem_cap_mult=rc.memory_limit_multiplier,
        min_cpu_limit_m=cfg.min_cpu_limit_m,
        min_memory_limit_mi=cfg.min_memory_limit_mi,
        rc=rc,
    )

    # `Config.validate` only checks the HELM-LEVEL
    # min/max bounds at startup. The per-workload resolver merge
    # (helm < ns < workload) can produce an effective config where
    # `min > max` for the same dimension — the silent-clamping order in
    # `_build_container_resources` (apply min, then apply max) would let
    # max win and produce a value BELOW the stated min. Detect here and
    # SKIP the workload with a clear warning so the operator sees the
    # bad combination rather than a silently-out-of-bounds CR.
    bound_pairs = [
        ("CpuRequest",    bounds.min_cpu_request_m,     bounds.max_cpu_request_m),
        ("MemoryRequest", bounds.min_memory_request_mi, bounds.max_memory_request_mi),
        ("CpuLimit",      bounds.min_cpu_limit_m,       bounds.max_cpu_limit_m),
        ("MemoryLimit",   bounds.min_memory_limit_mi,   bounds.max_memory_limit_mi),
    ]
    for name, min_v, max_v in bound_pairs:
        if min_v and max_v and min_v > max_v:
            _log.warning(
                "  [bounds] %s/%s: effective min%s (%d) > max%s (%d) after "
                "helm<ns<workload merge — workload skipped to avoid silent "
                "out-of-bounds CR. Remove the conflicting annotation (likely "
                "on the workload, lowest in the override chain).",
                rec.namespace, rec.target_name, name, min_v, name, max_v,
            )
            _runstats.skip_workload("bounds_conflict")
            return [], {}, {}

    kept, dropped = _filter_skipped_containers(rec)
    if dropped:
        _log.info(
            "  %s/%s skipping containers: %s",
            rec.namespace, rec.target_name, ", ".join(dropped),
        )
    # `skipContainers` listing every container in the workload silently
    # un-manages it (downstream `_build_entries` drops the workload with
    # an empty payload → ArgoCD prunes the CR → admission stops
    # patching). Operator-surprising: they wanted "ignore container X"
    # but got "stop managing this workload entirely" — that's what
    # `skip: "true"` is for. Warn so it's discoverable without
    # `kubectl get ro -A` diffing.
    if not kept and dropped:
        _log.warning(
            "  [skip-containers] %s/%s: ALL containers (%s) filtered by "
            "skipContainers — workload effectively unmanaged (equivalent to "
            "`kube-resource-updater.skip: \"true\"`). To manage some "
            "containers, remove names from skipContainers; to fully unmanage, "
            "use the skip annotation explicitly.",
            rec.namespace, rec.target_name, ", ".join(dropped),
        )
        _runstats.skip_workload("all_containers_skipped")

    prior_floor: dict[str, int] = (oom_state or {}).get("floor") or {}
    prior_last_event: dict[str, str] = (oom_state or {}).get("last_event") or {}
    prior_history: dict[str, str] = (oom_state or {}).get("history") or {}
    prior_investigation: dict[str, bool] = (oom_state or {}).get("investigation") or {}
    prior_backoff: dict[str, int] = (oom_state or {}).get("decay_backoff") or {}
    prior_thr_floor: dict[str, int] = (oom_state or {}).get("throttle_floor") or {}
    prior_thr_last: dict[str, str] = (oom_state or {}).get("throttle_last_event") or {}
    prior_thr_backoff: dict[str, int] = (oom_state or {}).get("throttle_backoff") or {}
    prior_thr_bumps: dict[str, int] = (oom_state or {}).get("throttle_bumps") or {}
    prior_thr_inv: dict[str, bool] = (oom_state or {}).get("throttle_investigation") or {}
    prior_decayed_at: dict[str, str] = (oom_state or {}).get("decayed_at") or {}
    prior_thr_decayed_at: dict[str, str] = (oom_state or {}).get("throttle_decayed_at") or {}
    prior_reset_at: str = (oom_state or {}).get("reset_at") or ""
    created_at: str = (oom_state or {}).get("creation_ts") or ""
    events: dict[str, OomEvent] = oom_events or {}
    now = _utcnow()

    # One-shot reset: operator marked the workload/ns
    # with `kube-resource-updater.oomFloorReset: "true"` to drop sticky
    # state from previous OOMs. Zero out the prior maps so this sync
    # writes a CR with no `oom-*` annotations and any fresh OOM event
    # is treated like a brand-new occurrence (no dedupe collision with
    # the deleted last-event timestamp). Also clears the investigation
    # flag (1.22.11) — operator has acknowledged the leak and wants a
    # fresh bump cycle.
    if oom_floor_reset and (prior_floor or prior_last_event or prior_history or prior_investigation
                            or prior_backoff or prior_thr_floor or prior_thr_last or prior_thr_backoff
                            or prior_thr_bumps or prior_thr_inv):
        _log.info(
            "  [oom-reset] %s/%s: clearing oom-floor / oom-last-event / "
            "oom-boost-history / oom-investigation-required / oom-decay-backoff and the "
            "throttle-* annotations (operator opt-in "
            "via oomFloorReset annotation; remove the annotation to avoid "
            "re-resetting on every sync)",
            rec.namespace, rec.target_name,
        )
        prior_floor = {}
        prior_last_event = {}
        prior_history = {}
        prior_investigation = {}
        prior_backoff = {}
        prior_thr_floor = {}
        prior_thr_last = {}
        prior_thr_backoff = {}
        prior_thr_bumps = {}
        prior_thr_inv = {}
        prior_decayed_at = {}
        prior_thr_decayed_at = {}
    if oom_floor_reset:
        # Everything the sync knew about the past is discarded: a near-miss or throttle evidence
        # from before this moment must not rebuild it (the window still holds it for days).
        prior_reset_at = _rfc3339(now)

    # Final per-container OOM state, post-this-sync. Initialized from
    # prior state; bump logic mutates in place.
    out_floor = dict(prior_floor)
    out_last_event = dict(prior_last_event)
    out_history = dict(prior_history)
    out_investigation = dict(prior_investigation)
    out_backoff = dict(prior_backoff)
    out_thr_floor = dict(prior_thr_floor)
    out_thr_last = dict(prior_thr_last)
    out_thr_backoff = dict(prior_thr_backoff)
    out_thr_bumps = dict(prior_thr_bumps)
    out_thr_inv = dict(prior_thr_inv)
    out_decayed_at = dict(prior_decayed_at)
    out_thr_decayed_at = dict(prior_thr_decayed_at)
    containers_by_name = {c.container_name: c for c in rec.containers}
    oom_limits: dict[str, int] = {}
    # This sync's sticky floors after decay, and the long peak bound, per container: the
    # written value and the threshold hold apply the same ones.
    floor_eff: dict[str, int] = {}
    thr_floor_eff: dict[str, int] = {}
    peak_bounds: dict[str, int] = {}
    soft_oom: set[str] = set()

    # Cooldown: a workload whose CR changed less than `cooldown_hours` ago
    # keeps its current values; only OOM-driven changes still apply (the
    # bump below runs on top of the preserved values).
    in_cooldown = False
    if rc.cooldown_hours > 0:
        last_changed = _parse_rfc3339(
            ((oom_state or {}).get("annotations") or {}).get(LAST_CHANGED_ANNOTATION))
        if last_changed is not None:
            age_h = (_utcnow() - last_changed).total_seconds() / 3600
            in_cooldown = age_h < rc.cooldown_hours
            if in_cooldown:
                _log.info(
                    "  [cooldown] %s/%s: last changed %s (%.1fh ago, cooldown %gh) — "
                    "keeping current values; only OOM-driven changes apply",
                    rec.namespace, rec.target_name, _rfc3339(last_changed),
                    age_h, rc.cooldown_hours,
                )

    payload: list[dict] = []
    held: dict[str, str] = {}
    # (container, wanted values, oom_driven) for the apply-threshold step.
    threshold_rows: list[tuple[str, dict, bool]] = []
    drs: list = []
    # Containers whose Prometheus values are not queried this sync (cooldown, health hold): the
    # HPA step reads their unknown usage as expected, not as missing data.
    usage_skipped: set[str] = set()
    for c in kept:
        dr = _decisions.begin(rec, c, cfg, live=prev_res_lookup.get(c.container_name),
                              oom_state=oom_state)
        drs.append(dr)
        cooled = prev_res_lookup.get(c.container_name) if in_cooldown else None
        # ── (0) Sample-quality gates ──────────────────────────────────────
        # Runs BEFORE the value queries. A percentile computed from a
        # crash-looping pod's failed-startup bursts, or from a handful of
        # samples, is not a recommendation — it's noise that the admission
        # webhook would then re-apply on every restart without ever
        # recomputing, so an undersized CR keeps the workload restarting
        # and keeps the samples bad. Skipped in cooldown: nothing is
        # recomputed from the window there.
        verdict = (
            assess_container(cfg.prometheus_url, rec.namespace, c.container_name,
                             rec.target_name, rc)
            if health_gate_enabled and cfg.prometheus_url and not cooled
            else NOT_HELD
        )
        if health_gate_enabled and cfg.prometheus_url and not cooled:
            dr.verdict(verdict)
        source_name = "prometheus"
        if cooled:
            # Cooldown: start from the values pods run with today. Steps
            # (2)-(5) still run, so a fresh OOM bumps memory on top.
            res = {
                "requests": dict(cooled.get("requests") or {}),
                "limits": dict(cooled.get("limits") or {}),
            }
            source_name = "cooldown"
            usage_skipped.add(c.container_name)
            dr.source("cooldown", res)
        elif verdict.held:
            held[c.container_name] = verdict.detail
            # PRESERVE, don't prune. Dropping the container here (and with
            # it, possibly the whole entry) would remove the CR doc from the
            # rebuilt namespace file → ArgoCD prunes the CR → the webhook
            # stops patching → pods silently fall back to deployment-spec
            # resources. Same trap `cmd_sync` documents for growOnly +
            # shrinkOnly, same resolution — emit what the apiserver already
            # has, so the CR is unchanged rather than gone.
            preserved = prev_res_lookup.get(c.container_name)
            if not preserved:
                # Nothing committed yet, so there is nothing to preserve and
                # nothing to prune either. Emitting the values we just
                # distrusted would be how the incident started; omit the
                # container and let its pods keep their deployment-spec
                # resources.
                _log.warning(
                    "  [health-hold] %s/%s/%s: %s — no ResourceOverride committed "
                    "yet, so the container is omitted from this sync (its pods keep "
                    "the resources in the workload spec). Set "
                    "`kube-resource-updater.healthGateEnabled: \"false\"` on the "
                    "workload to size it from the current window anyway.",
                    rec.namespace, rec.target_name, c.container_name, verdict.detail,
                    extra={"namespace": rec.namespace, "workload": rec.target_name,
                           "container": c.container_name, "status": "held",
                           "reason": verdict.reason},
                )
                dr.omit("health_hold_no_committed_cr")
                continue
            usage_skipped.add(c.container_name)
            _log.warning(
                "  [health-hold] %s/%s/%s: %s — recommendation NOT recomputed; "
                "the values already committed to the ResourceOverride are kept "
                "(req cpu=%s mem=%s, lim cpu=%s mem=%s). Fix the workload, or set "
                "`kube-resource-updater.healthGateEnabled: \"false\"` on it to size "
                "from the current window anyway.",
                rec.namespace, rec.target_name, c.container_name, verdict.detail,
                (preserved.get("requests") or {}).get("cpu", "—"),
                (preserved.get("requests") or {}).get("memory", "—"),
                (preserved.get("limits") or {}).get("cpu", "—"),
                (preserved.get("limits") or {}).get("memory", "—"),
                extra={"namespace": rec.namespace, "workload": rec.target_name,
                       "container": c.container_name, "status": "held",
                       "reason": verdict.reason},
            )
            # Feed the preserved values into the normal pipeline instead of
            # short-circuiting to them. Steps (2)-(5) below still run: an OOM
            # bump is driven by the kernel-observed trap limit from the pod
            # spec, not by Prometheus, so it stays trustworthy for a
            # crash-looping workload and must not be gated away. Floors and
            # grow/shrink are idempotent on values that already passed them.
            res = {
                "requests": dict(preserved.get("requests") or {}),
                "limits": dict(preserved.get("limits") or {}),
            }
            source_name = "health_hold"
            dr.source("health_hold", res)
        else:
            # Prometheus values are passed as scalar overrides to _build_container_resources;
            # any of them being None means "fall back to multipliers/VPA target".
            prom = _query_prom_values(c, rec, cfg.prometheus_url, rc) if cfg.prometheus_url else None
            if prom:
                dr.prometheus(prom)
            if prom is not None:
                # Kept for the HPA-aware step (usage the scale point must clear).
                c.observed_cpu_m = getattr(prom, "observed_cpu_m", None)
                c.observed_memory_bytes = getattr(prom, "observed_memory_bytes", None)

            res = _build_container_resources(
                c, bounds,
                cpu_request_m=prom.cpu_request_m if prom else None,
                memory_request_bytes=prom.memory_request_bytes if prom else None,
                cpu_limit_m=prom.cpu_limit_m if prom else None,
                memory_limit_bytes=prom.memory_limit_bytes if prom else None,
            )
            if not res or not res.get("requests"):
                # Normally we skip — without Prom data the webhook leaves the
                # container alone. EXCEPT when a fresh OOM event exists: the
                # workload would loop OOM forever waiting for Prom history.
                # Synthesize minimal resources from floors + the OOM trap so
                # the bump path below can break the loop.
                ev = events.get(c.container_name)
                stored = prior_last_event.get(c.container_name, "")
                fresh_oom = oom_eligible and ev is not None and ev.finished_at > stored
                if not fresh_oom:
                    dr.omit("no_prometheus_data")
                    continue
                cpu_floor_m = max(bounds.min_cpu_request_m, rc.cold_start_cpu_floor_m)
                cpu_cap_m = max(
                    int(round(cpu_floor_m * bounds.cpu_cap_mult)),
                    bounds.min_cpu_limit_m,
                    cpu_floor_m,
                )
                mem_req_b = max(bounds.min_memory_request_mi * (1 << 20), 1)
                # `_enforce_floors` only re-checks lim>=req when it changed
                # something else, so we must hold that invariant ourselves.
                mem_lim_b = max(ev.trap_limit_bytes, mem_req_b)
                res = {
                    "requests": {"cpu": f"{cpu_floor_m}m", "memory": _fmt_memory(str(mem_req_b))},
                    "limits": {"cpu": f"{cpu_cap_m}m", "memory": _fmt_memory(str(mem_lim_b))},
                }
                source_name = "cold_start_oom"
                dr.source("cold_start_oom", res)
            else:
                source_name = "prometheus" if prom else "target"
                dr.source(source_name, res)

        # ── (1b) Limit policy — seed ──────────────────────────────────────
        # keepLimits / raiseLimitsIfNeeded decide the limit from the pod's
        # own limits instead of the Prometheus peak. Seeded BEFORE the OOM
        # steps so the bump starts from the limit the pod really runs with
        # (the OOM trap), and asserted again after the policies below.
        cpu_lp = rc.effective_cpu_limit_policy
        mem_lp = rc.effective_memory_limit_policy
        lp_managed = cpu_lp != _LP_COMPUTE or mem_lp != _LP_COMPUTE
        lp_live = prev_res_lookup.get(c.container_name) if prev_res_lookup else None
        lp_template = getattr(c, "template_resources", None) or {}
        lp_passthrough: set[str] = set()
        if lp_managed:
            res, lp_passthrough, _lp_notes = apply_limit_policy(
                res, cpu_policy=cpu_lp, memory_policy=mem_lp,
                raise_ratio=rc.limit_raise_ratio, live=lp_live, template=lp_template,
                bounds=bounds, emit_cpu_limits=rc.emit_cpu_limits,
            )
        dr.stage("limit_policy_seed", res, evaluated=lp_managed,
                 cpu_policy=cpu_lp, memory_policy=mem_lp)

        # ── OPERATION ORDER ────────────────────────────────
        # 1. Initial floors/ceilings already applied inside _build_container_resources.
        # 1b. Limit policy, seed: a policy-managed limit starts from the pod's own limit.
        # 2a. Memory near-miss (memNearMissPercent): a working set that came within X% of
        #     the limit is a soft OOM event; it takes the bump below.
        # 2. OOM bump if fresh event (computes desired lim/req; may be reverted
        #    by grow/shrink below — that's intentional, operator policy wins).
        # 3a. Sticky-floor decay (oomFloorDecayDays), opt-in.
        # 3. Sticky OOM floor from prior bumps.
        # 3b. Long memory peak floor (memPeakWindow): limit only.
        # 3c-e. Throttle-aware CPU limit: bump, decay, sticky floor (cpuThrottle*).
        # 4. grow/shrink vs apiserver-source old_res.
        # 4b. Per-sync change cap (maxChangePercent).
        # 5. Final ceilings then floors pass (hard invariants always win over
        #    policy; floors last).
        # 5a. Limit policy, assert: last word on the limit of a managed resource
        #     (wins over the floors and the cap), then limit >= request.
        # 5b. CPU-limit emission policy.
        #     5-5b are `_finalize_resources`, shared with the apply-threshold
        #     comparison and the threshold hold.
        # 6. Detect "bump was reverted by policy": don't update oom_floor
        #    annotation, advance last_event for dedupe, log clear warning.
        # 7. (whole workload, after the loop) Apply thresholds: no container
        #    moved enough → every container keeps its live-CR values, which
        #    go through the same steps 5-5b (and the sticky OOM floor, 3-4).
        #    OOM / near-miss / peak-floor / throttle increases are never held.
        # ─────────────────────────────────────────────────────────────────

        name = c.container_name
        # What this sync computed BEFORE any safety signal: the value a decaying floor
        # may fall back to, never below.
        computed_mem_lim = (_parse_memory_bytes(res["limits"]["memory"])
                            if (res.get("limits") or {}).get("memory") else 0)
        computed_cpu_lim = (_parse_cpu_m(res["limits"]["cpu"])
                            if (res.get("limits") or {}).get("cpu") else 0)
        # A decaying floor falls back to a recommendation only when this sync computed one.
        fresh_source = source_name in ("prometheus", "target")

        # ── (3b, evaluated early) long peak bound ─────────────────────────
        # The signal is read here so the floor decay below can use it as its lower
        # bound; the floor itself is applied after the sticky OOM floor.
        peak_bound = 0
        peak_detail: dict = {"window": rc.mem_peak_window or None, "margin": rc.mem_peak_margin}
        peak_result = "not_applicable"
        if rc.mem_peak_window and cfg.prometheus_url:
            if mem_lp != _LP_COMPUTE:
                peak_detail["reason"] = f"memory limit policy is {mem_lp}"
            else:
                peak_args, peak_kwargs = _peak_call(cfg, rec, name)
                mp = _prom.query_mem_peak(*peak_args, **peak_kwargs)
                if mp is None:
                    peak_result = "no_data"
                else:
                    peak_bound = -(-int(mp.peak_bytes * (1.0 + rc.mem_peak_margin)) // _MIB) * _MIB
                    if rc.max_memory_limit_mi:
                        peak_bound = min(peak_bound, rc.max_memory_limit_mi * _MIB)
                    peak_result = "covered"
                    peak_detail.update(peak_bytes=mp.peak_bytes, bound_bytes=peak_bound,
                                       samples=mp.samples, expected=mp.expected, coverage=mp.coverage)
        peak_bounds[name] = peak_bound

        # Snapshot pre-bump for the suppression detector at the end.
        prev_lim_bytes_pre_bump = (
            _parse_memory_bytes(res["limits"]["memory"])
            if res.get("limits", {}).get("memory") else 0
        )

        # ── (2a) Memory near-miss: a soft OOM ─────────────────────────────
        real_ev = events.get(name)
        nm_ev: OomEvent | None = None
        nm_stamp = ""
        nm_result = "not_applicable"
        nm_detail: dict = {"threshold_percent": rc.mem_near_miss_percent or None,
                           "window": rc.mem_request_window}
        nm_on = bool(rc.mem_near_miss_percent > 0 and oom_eligible and rc.oom_detection_enabled
                     and cfg.prometheus_url)
        stored_ev = prior_last_event.get(name, "")
        real_fresh = real_ev is not None and real_ev.finished_at > stored_ev
        nm_absorbed = False      # the kill and this near-miss are one event (stamp the later)
        # Evidence from before an `oomFloorReset`, or from before this CR existed (a recreated CR
        # without annotations), is history this CR must not act on.
        nm_cutoff = _container_cutoff(prior_reset_at, created_at, name in prior_last_event)
        if nm_on:
            nm_args, nm_kwargs = _nm_call(cfg, rec, name)
            nm = _prom.query_mem_near_miss(*nm_args, **nm_kwargs)
            nm_detail.update(measured=rc.mem_near_miss_signal,
                             ratio=None if nm.ratio is None else round(nm.ratio, 4), limit_series=nm.metric or None)
            if nm.status != "ok":
                nm_result = "no_signal"
            elif nm.ratio < rc.mem_near_miss_percent / 100.0:
                nm_result = "below_threshold"
            elif nm.last_ts is None or not nm.trap_bytes:
                nm_result = "no_signal"
            else:
                nm_stamp = _rfc3339(datetime.fromtimestamp(nm.last_ts, tz=timezone.utc))
                nm_detail.update(at=nm_stamp, limit_bytes=nm.trap_bytes)
                if nm_stamp <= max(stored_ev, nm_cutoff):
                    nm_result = "deduplicated"      # handled already, or older than the reset / the CR
                elif real_fresh:
                    # A kill not yet handled takes precedence. A near-miss within minutes of it (or
                    # before it) is the same event; one hours later is its own, bumped next sync.
                    nm_result = "superseded"
                    k_at, n_at = _parse_rfc3339(real_ev.finished_at), _parse_rfc3339(nm_stamp)
                    nm_absorbed = bool(k_at and n_at and n_at - k_at <= timedelta(minutes=_NM_SAME_EVENT_MIN))
                else:
                    nm_result = "bumped"      # refined below once the bump is decided
                    nm_ev = OomEvent(rec.namespace, rec.target_name, name, nm_stamp, nm.trap_bytes,
                                     kind="near-miss", peak_ratio=nm.ratio)

        # ── (2) OOM bump ──────────────────────────────────────────────────
        # A kill already handled (stale) must not hide a near-miss newer than it.
        ev = real_ev if (real_ev is not None and (real_fresh or nm_ev is None)) else nm_ev
        # The dedupe key written for this event. A kill and the near-miss that led to it are
        # one event: stamp the later of the two, so the near-miss is not bumped again.
        event_stamp = (max(ev.finished_at, nm_stamp) if ev is not None and nm_absorbed
                       else (ev.finished_at if ev is not None else ""))
        oom_bump_attempted = False
        oom_bump_target_bytes = 0
        post_bump_lim_bytes = prev_lim_bytes_pre_bump
        event_capped = False
        if oom_eligible and ev is not None:
            stored = prior_last_event.get(c.container_name, "")
            if ev.finished_at > stored:
                # Runaway-bump cap (since 1.22.11). If this
                # container has already accumulated >=N bumps in history,
                # the workload has a structural memory bug (leak / GC /
                # sizing) that auto-bumping is masking. Stop bumping;
                # stamp investigation-required so operator sees it.
                # Still advance last_event so dedupe doesn't re-process
                # the same OOM every sync. Subsequent passes (sticky
                # floor, grow/shrink, final floors) run normally for the
                # container — only the bump-application is suppressed.
                prior_history_count = _count_history_entries(
                    prior_history.get(c.container_name, "")
                )
                bump_capped = prior_history_count >= _OOM_BUMPS_BEFORE_INVESTIGATION
                if bump_capped:
                    event_capped = True
                    if ev.kind == "near-miss":
                        nm_result = "suppressed"
                    out_investigation[c.container_name] = True
                    out_last_event[c.container_name] = event_stamp
                    _log.warning(
                        "  [oom-bump-capped] %s/%s/%s: %d prior bumps in "
                        "history exceed cap of %d; stamping "
                        "oom-investigation-required (workload likely has a "
                        "structural memory bug — leak, GC misconfig, or "
                        "wrong sizing model — auto-bumping is masking it). "
                        "Clear via `oomFloorReset: \"true\"` after fixing.",
                        rec.namespace, rec.target_name, c.container_name,
                        prior_history_count, _OOM_BUMPS_BEFORE_INVESTIGATION,
                    )
                else:
                    # Round UP to a whole Mi: limits and the recorded floor are
                    # formatted in Mi, and a target between two Mi values would
                    # otherwise format below itself — the bump would then fail
                    # the "did it take effect" comparison and be dropped.
                    oom_bump_target_bytes = int(ev.trap_limit_bytes * rc.oom_bump_factor)
                    oom_bump_target_bytes = -(-oom_bump_target_bytes // _MIB) * _MIB
                    # Cap at maxMemoryLimitMi (if set; 0 = unbounded). Operator
                    # ceiling beats bump — workload that exceeds wants explicit raise.
                    if rc.max_memory_limit_mi:
                        cap_bytes = rc.max_memory_limit_mi * (1 << 20)
                        if oom_bump_target_bytes > cap_bytes:
                            _log.warning(
                                "  [oom-bump-clamped] %s/%s/%s: bump wanted %d bytes "
                                "(%.0fMi) but maxMemoryLimitMi cap is %d Mi (%d bytes); "
                                "effective factor %.2f× instead of %.2f× — raise "
                                "maxMemoryLimitMi or lower oomBumpFactor to get the "
                                "full bump.",
                                rec.namespace, rec.target_name, c.container_name,
                                oom_bump_target_bytes,
                                oom_bump_target_bytes / (1 << 20),
                                rc.max_memory_limit_mi, cap_bytes,
                                cap_bytes / ev.trap_limit_bytes,
                                rc.oom_bump_factor,
                            )
                        oom_bump_target_bytes = min(oom_bump_target_bytes, cap_bytes)
                    if (ev.kind == "near-miss" and oom_floor_enabled
                            and prior_floor.get(name, 0) >= oom_bump_target_bytes):
                        # The sticky floor already carries this bump (the same near-miss
                        # seen again before the pods rolled to it): nothing to record.
                        nm_result = "covered"
                        out_last_event[name] = event_stamp
                        oom_bump_target_bytes = 0
                        _log.info(
                            "  [oom-noop] %s/%s/%s: near-miss at %.0f%% of the limit already covered "
                            "by the sticky floor %s", rec.namespace, rec.target_name, name,
                            (ev.peak_ratio or 0) * 100, _fmt_memory(str(prior_floor[name])))
                    else:
                        oom_bump_attempted = True
                        res = _apply_oom_floor(res, oom_bump_target_bytes, rc.memory_limit_multiplier)
                        post_bump_lim_bytes = _parse_memory_bytes(res["limits"]["memory"])
        elif ev is not None and ev.kind == "near-miss":
            nm_result = "not_applicable"

        if ev is not None:
            dr.oom_event_seen(trap_limit_bytes=ev.trap_limit_bytes, finished_at=ev.finished_at,
                              fresh=ev.finished_at > prior_last_event.get(c.container_name, ""),
                              kind=ev.kind)
        if oom_bump_attempted and ev is not None and ev.kind == "near-miss":
            soft_oom.add(name)
        dr.stage("oom_bump", res, evaluated=bool(oom_eligible and ev is not None),
                 attempted=oom_bump_attempted, kind=ev.kind if ev is not None else None,
                 trap_limit_bytes=ev.trap_limit_bytes if ev is not None else None,
                 target_bytes=oom_bump_target_bytes or None, factor=rc.oom_bump_factor)

        # ── (3a) Sticky-floor decay (oomFloorDecayDays; opt-in) ───────────
        floor_c = (prior_floor.get(name) or 0) if oom_floor_enabled else 0
        decay_detail: dict | None = None
        decay_result = "not_applicable"
        if floor_c and rc.oom_floor_decay_days > 0:
            if oom_bump_attempted or event_capped:
                decay_detail, decay_result = {"reason": "a new event this sync"}, "waiting"
            elif not fresh_source:
                decay_detail = {"reason": f"the values come from {source_name}, not a fresh recommendation"}
            elif mem_lp != _LP_COMPUTE:
                # Under keepLimits / raiseLimitsIfNeeded the floor IS the kept limit (and the request
                # follows it): decaying it would move requests the deadband promised to hold.
                decay_detail = {"reason": f"memory limit policy is {mem_lp}"}
            elif prior_investigation.get(name):
                # A container flagged for investigation keeps its floor: it is the evidence the
                # operator is meant to look at, not something to age out.
                decay_detail = {"reason": "investigation flag set"}
            else:
                new_floor, decay_detail = _decay_floor(
                    floor_c, unit=_MIB, last_event=prior_last_event.get(name),
                    backoff=prior_backoff.get(name, 1), days=rc.oom_floor_decay_days,
                    step_percent=rc.oom_floor_decay_step_percent,
                    bound=max(peak_bound, computed_mem_lim), now=now,
                    last_step=prior_decayed_at.get(name),
                    interval_hours=rc.oom_floor_decay_step_interval_hours)
                decay_result = decay_detail["status"]
                if decay_result in ("stepped", "removed"):
                    floor_c = new_floor or 0
                    if new_floor:
                        out_floor[name] = new_floor
                        out_decayed_at[name] = _rfc3339(now)
                    else:
                        out_floor.pop(name, None)
                        out_decayed_at.pop(name, None)
                    _log.info(
                        "  [floor-decay] %s/%s/%s: oom-floor %s → %s (%d days without an OOM or near-miss, "
                        "delay %gd = %gd × backoff %d)", rec.namespace, rec.target_name, name,
                        _fmt_memory(str(decay_detail["floor_from"])),
                        _fmt_memory(str(new_floor)) if new_floor else "removed",
                        int(decay_detail["age_days"]), decay_detail["delay_days"],
                        rc.oom_floor_decay_days, decay_detail["backoff"])
            dr.stage("oom_floor_decay", res, evaluated=True, fired=decay_result in ("stepped", "removed"),
                     result=decay_result, **(decay_detail or {}))
            _runstats.safety_signal(rec.namespace, "oom_floor_decay", decay_result)
        else:
            dr.stage("oom_floor_decay", res, evaluated=False)
        floor_eff[name] = floor_c

        # ── (3) Sticky OOM floor from prior bumps ─────────────────────────
        if oom_floor_enabled:
            if floor_c:
                res = _apply_oom_floor(res, floor_c, rc.memory_limit_multiplier)

        dr.stage("oom_floor", res, evaluated=bool(oom_floor_enabled and floor_c),
                 floor_bytes=floor_c or None)

        # Memory limit an OOM bump / sticky floor imposed (0 = none). Used by
        # the limit-policy assert below so a kept limit still rises for it.
        oom_limit_bytes = 0
        if oom_bump_attempted or (oom_floor_enabled and floor_c):
            oom_limit_bytes = max(
                oom_bump_target_bytes if oom_bump_attempted else 0,
                floor_c if oom_floor_enabled else 0,
            )
        oom_limits[c.container_name] = oom_limit_bytes

        # ── (3b) Long memory peak floor ───────────────────────────────────
        peak_binding = False
        if peak_bound:
            res_pre_peak = res
            res = _apply_mem_limit_floor(res, peak_bound)
            peak_binding = res is not res_pre_peak
            if peak_binding:
                peak_result = "raised"
                _log.info(
                    "  [mem-peak] %s/%s/%s: memory limit %s → %s (the %s peak of %s, +%g%%)",
                    rec.namespace, rec.target_name, name,
                    res_pre_peak["limits"]["memory"], _fmt_memory(str(peak_bound)),
                    rc.mem_peak_window, _fmt_memory(str(peak_detail["peak_bytes"])),
                    round(rc.mem_peak_margin * 100, 4))
        dr.stage("mem_peak_floor", res, evaluated=bool(rc.mem_peak_window and cfg.prometheus_url),
                 result=peak_result, **peak_detail)
        if rc.mem_peak_window and cfg.prometheus_url:
            dr.note_safety("mem_peak", result=peak_result, **peak_detail)
            _runstats.safety_signal(rec.namespace, "mem_peak", peak_result)

        # ── (3c-e) Throttle-aware CPU limit ───────────────────────────────
        thr_on = rc.cpu_throttle_threshold_percent > 0
        thr_floor_c = prior_thr_floor.get(name, 0)
        thr_applicable = bool(rc.emit_cpu_limits and cpu_lp == _LP_COMPUTE
                              and (res.get("limits") or {}).get("cpu"))
        thr_target_m = 0
        thr_attempted = False
        thr_result = "not_applicable"
        thr_detail: dict = {"threshold_percent": rc.cpu_throttle_threshold_percent or None,
                            "bump_factor": rc.cpu_throttle_bump_factor, "window": rc.cpu_limit_window}
        if thr_on and not thr_applicable:
            thr_detail["reason"] = (
                "no CPU limit is emitted (emitCpuLimits is false)" if not rc.emit_cpu_limits else
                f"the CPU limit policy is {cpu_lp}" if cpu_lp != _LP_COMPUTE else
                "this container has no CPU limit")
        elif thr_on and cfg.prometheus_url:
            thr_cutoff = _container_cutoff(prior_reset_at, created_at, name in prior_thr_last)
            thr_args, thr_kwargs = _thr_call(cfg, rec, name, thr_floor_c, thr_cutoff, now)
            sig = _prom.query_cpu_throttle(*thr_args, **thr_kwargs)
            thr_detail.update(ratio_p95=None if sig.ratio_p95 is None else round(sig.ratio_p95, 4),
                              samples=sig.samples, running_limit_m=sig.running_limit_m,
                              usage_ratio=None if sig.usage_ratio is None else round(sig.usage_ratio, 4),
                              limit_series=sig.metric or None, eligible_from_limit_m=thr_floor_c or None,
                              window=thr_args[4], bumps=prior_thr_bumps.get(name) or None,
                              max_bumps=rc.cpu_throttle_max_bumps)
            if sig.status == "no_limit":
                thr_result = "no_limit"
            elif sig.status != "ok":
                thr_result = "no_signal"
            elif (sig.samples or 0) < _prom.THROTTLE_MIN_SAMPLES:
                thr_result = "insufficient_samples"
            elif sig.ratio_p95 * 100.0 <= rc.cpu_throttle_threshold_percent:
                thr_result = "below_threshold"
                # It no longer throttles under the limit it has: the run of bumps is over.
                out_thr_bumps.pop(name, None)
            elif sig.usage_ratio is None:
                thr_result = "no_signal"
            elif sig.usage_ratio < _prom.THROTTLE_MIN_USAGE_RATIO:
                # Throttled while using well under its limit: short bursts against the CFS period,
                # which a bigger quota does not cure.
                thr_result = "low_usage"
            else:
                thr_target_m = -(-int(sig.running_limit_m * rc.cpu_throttle_bump_factor * 1000) // 1000)
                if rc.max_cpu_limit_m:
                    thr_target_m = min(thr_target_m, rc.max_cpu_limit_m)
                thr_detail["target_m"] = thr_target_m
                cur_cpu = _parse_cpu_m((res.get("limits") or {}).get("cpu") or "")
                if thr_target_m <= sig.running_limit_m:
                    thr_result, thr_target_m = "at_ceiling", 0
                elif thr_floor_c >= thr_target_m or cur_cpu >= thr_target_m:
                    # The floor, or the limit this sync computes anyway, already stands at or above
                    # it: nothing to raise, nothing to record.
                    thr_result, thr_target_m = "covered", 0
                elif prior_thr_inv.get(name) or prior_thr_bumps.get(name, 0) >= rc.cpu_throttle_max_bumps:
                    # `cpuThrottleMaxBumps` bumps in a row and it still throttles: the limit is not
                    # the problem (a quota that cannot be satisfied, a runaway loop). Stop raising it.
                    thr_result, thr_target_m = "capped", 0
                    if not prior_thr_inv.get(name):
                        out_thr_inv[name] = True
                        _log.warning(
                            "  [cpu-throttle-capped] %s/%s/%s: still throttled (p95 %.1f%% of periods, using "
                            "%.0f%% of its limit) after %d bumps; the CPU limit stays at %dm and the "
                            "container is flagged throttle-investigation-required (clear with "
                            "`oomFloorReset: \"true\"` after fixing)", rec.namespace, rec.target_name, name,
                            sig.ratio_p95 * 100, sig.usage_ratio * 100, prior_thr_bumps.get(name, 0),
                            max(thr_floor_c, cur_cpu))
                else:
                    thr_result, thr_attempted = "bumped", True
        if thr_attempted:
            res = _apply_cpu_limit_floor(res, thr_target_m)
        dr.stage("cpu_throttle_bump", res, evaluated=bool(thr_on and thr_applicable and cfg.prometheus_url),
                 fired=thr_attempted, attempted=thr_attempted, result=thr_result, **thr_detail)

        thr_decay_result = "not_applicable"
        thr_decay_detail: dict | None = None
        if thr_floor_c and rc.cpu_throttle_floor_decay_days > 0:
            if thr_attempted:
                thr_decay_detail, thr_decay_result = {"reason": "a new bump this sync"}, "waiting"
            elif not fresh_source or not thr_applicable:
                thr_decay_detail = {"reason": "no fresh recommendation / CPU limit to fall back to"}
            elif prior_thr_inv.get(name):
                thr_decay_detail = {"reason": "investigation flag set"}
            else:
                new_thr, thr_decay_detail = _decay_floor(
                    thr_floor_c, unit=1, last_event=prior_thr_last.get(name),
                    backoff=prior_thr_backoff.get(name, 1), days=rc.cpu_throttle_floor_decay_days,
                    step_percent=rc.oom_floor_decay_step_percent, bound=computed_cpu_lim, now=now,
                    last_step=prior_thr_decayed_at.get(name),
                    interval_hours=rc.oom_floor_decay_step_interval_hours)
                thr_decay_result = thr_decay_detail["status"]
                if thr_decay_result in ("stepped", "removed"):
                    thr_floor_c = new_thr or 0
                    if new_thr:
                        out_thr_floor[name] = new_thr
                        out_thr_decayed_at[name] = _rfc3339(now)
                    else:
                        out_thr_floor.pop(name, None)
                        out_thr_last.pop(name, None)   # the decay clock goes with the floor
                        out_thr_decayed_at.pop(name, None)
                        out_thr_bumps.pop(name, None)
                    _log.info(
                        "  [floor-decay] %s/%s/%s: throttle-floor %sm → %s (%d days without a throttle bump)",
                        rec.namespace, rec.target_name, name, thr_decay_detail["floor_from"],
                        f"{new_thr}m" if new_thr else "removed", int(thr_decay_detail["age_days"]))
            dr.stage("cpu_throttle_decay", res, evaluated=True,
                     fired=thr_decay_result in ("stepped", "removed"), result=thr_decay_result,
                     **(thr_decay_detail or {}))
            _runstats.safety_signal(rec.namespace, "throttle_floor_decay", thr_decay_result)
        else:
            dr.stage("cpu_throttle_decay", res, evaluated=False)
        thr_floor_eff[name] = thr_floor_c if thr_applicable else 0
        thr_binding = thr_attempted
        if thr_floor_c and thr_applicable:
            res_pre_thr = res
            res = _apply_cpu_limit_floor(res, thr_floor_c)
            thr_binding = res is not res_pre_thr or thr_attempted
        # The throttle limit this sync stands behind (its sticky floor, or the bump just made).
        thr_eff_m = max(thr_floor_c if thr_applicable else 0, thr_target_m if thr_attempted else 0)
        dr.stage("cpu_throttle_floor", res, evaluated=bool(thr_floor_c and thr_applicable),
                 floor_m=thr_floor_c or None)

        # ── (4) grow/shrink vs apiserver-source old_res ───────────────────
        # Operator policy — clamps res relative to what's currently in the
        # CR on the apiserver (source of truth for "what new pods will get").
        # Both flags true is a legitimate "freeze" configuration; the loop's
        # output ends up identical to old_res for all fields. Use case:
        # workload under change-freeze window where operator wants the tool
        # to keep managing admission (CR stays) but stop adjusting values.
        old_res = prev_res_lookup.get(c.container_name) if prev_res_lookup else None
        if (cfg.grow_only or cfg.shrink_only) and old_res:
            res_pre_clamp = res
            res = _apply_grow_shrink(
                res, old_res=old_res,
                grow_only=cfg.grow_only, shrink_only=cfg.shrink_only,
            )
            # Log when policy actually clamped a value (i.e. the new res
            # differs from the pre-clamp computation). Helps operator see
            # the cost of their flag.
            _log_grow_shrink_clamp(
                rec, c.container_name, res_pre_clamp, res, cfg.grow_only, cfg.shrink_only,
            )

        # The apply-threshold comparison (step 7) uses the value this sync
        # WANTS, before the change cap: a cap smaller than the threshold must
        # not hold a large wanted change forever — the capped step goes out.
        res_wanted = res

        dr.stage("grow_shrink", res, evaluated=bool((cfg.grow_only or cfg.shrink_only) and old_res),
                 grow_only=cfg.grow_only, shrink_only=cfg.shrink_only)

        # ── (4b) Per-sync change cap vs the current baseline ──────────────
        # Baseline = live CR (what pods are admitted with), else the pod
        # template, else nothing to compare against. OOM-driven memory growth
        # (fresh bump or sticky floor) is exempt on the way up: an OOMing pod
        # cannot wait several syncs.
        if rc.max_change_percent > 0:
            cap_baseline = old_res or (getattr(c, "template_resources", None) or None)
            if cap_baseline:
                res_pre_cap = res
                res = _apply_max_change(
                    res, cap_baseline, rc.max_change_percent,
                    # A sticky OOM floor is the same signal one sync later —
                    # capping below it would re-create the OOM.
                    exempt_memory_up=oom_bump_attempted or bool(
                        oom_floor_enabled and floor_c),
                    bounds=bounds,
                )
                if res != res_pre_cap:
                    _log.info(
                        "  [max-change] %s/%s/%s: change capped at %g%% of the current "
                        "values (wanted %s → capped %s, current %s)",
                        rec.namespace, rec.target_name, c.container_name,
                        rc.max_change_percent, _res_brief(res_pre_cap), _res_brief(res),
                        _res_brief(cap_baseline),
                    )

        # The long peak floor and the throttle floor are safety floors: the cap, which moves a
        # value a fraction of its baseline per sync, never takes the limit below them (the sticky
        # OOM floor is exempt from the cap the same way, one step earlier). `shrinkOnly` stays
        # absolute: step 4 took the floor back, and it is not put back here.
        floors_kept = False
        if (peak_bound or thr_eff_m) and not cfg.shrink_only:
            res_pre_floor = res
            res = _apply_cpu_limit_floor(_apply_mem_limit_floor(res, peak_bound), thr_eff_m)
            floors_kept = res != res_pre_floor
            if floors_kept:
                _log.info(
                    "  [max-change] %s/%s/%s: the %s floor holds against the %g%% cap (limit %s)",
                    rec.namespace, rec.target_name, name,
                    "peak / throttle" if peak_bound and thr_eff_m else "peak" if peak_bound else "throttle",
                    rc.max_change_percent, _res_brief(res))

        dr.stage("max_change", res, evaluated=rc.max_change_percent > 0, percent=rc.max_change_percent,
                 safety_floors_kept=floors_kept or None)

        # ── (5) Final ceilings + floors pass ───────────────────────────────
        # Hard invariants always win. Step 1 applied the bounds to the
        # Prometheus values only; values carried over from the live CR
        # (growOnly/shrinkOnly, cooldown, sample-quality hold) never passed
        # them, so a ceiling lowered since is re-applied here first, then the
        # floors. Floors run last and win: a min* floor above a max* ceiling
        # of the other dimension (minCpuRequestM > maxCpuLimitM) raises the
        # limit back to the floored request. Same-dimension min > max is
        # rejected earlier (workload skipped).
        res, res_pre_lp, lp_passthrough, lp_notes = _finalize_resources(
            res, bounds=bounds, rc=rc, cpu_lp=cpu_lp, mem_lp=mem_lp,
            lp_live=lp_live, lp_template=lp_template, oom_limit_bytes=oom_limit_bytes,
            on_stage=dr.stage,
        )
        if lp_managed:
            for note in lp_notes:
                _log.info("  [limit-policy] %s/%s/%s: %s",
                          rec.namespace, rec.target_name, c.container_name, note)
            if (cpu_lp != _LP_COMPUTE and not rc.emit_cpu_limits
                    and (lp_template.get("limits") or {}).get("cpu")):
                _log.info(
                    "  [limit-policy] %s/%s/%s: emitCpuLimits=false overrides cpuLimitPolicy=%s — "
                    "the template's CPU limit is removed",
                    rec.namespace, rec.target_name, c.container_name, cpu_lp)
            floor_req = (res_pre_lp.get("requests") or {})
            if (res.get("requests") or {}) != floor_req:
                _log.info(
                    "  [limit-policy] %s/%s/%s: request lowered to stay within the kept limit "
                    "(wins over minimum-request floors; a request above its limit is rejected "
                    "at admission)", rec.namespace, rec.target_name, c.container_name)

        # ── (6) OOM bump suppression detection ────────────────────────────
        bump_took_effect = False
        # Did the OOM bump's intended lim survive grow/shrink + final floors?
        # If not (typically because shrink_only reverted the growth), the
        # bump did NOT take effect on the actual CR limit. Don't record an
        # oom-floor annotation (truthful — floor reflects what was applied,
        # not what was attempted), don't add to history (same reason), but
        # DO advance last_event so dedupe doesn't re-process the same OOM
        # every sync.
        if oom_bump_attempted:
            final_lim_bytes = (
                _parse_memory_bytes(res["limits"]["memory"])
                if res.get("limits", {}).get("memory") else 0
            )
            out_last_event[c.container_name] = event_stamp
            bump_took_effect = final_lim_bytes >= post_bump_lim_bytes and final_lim_bytes > prev_lim_bytes_pre_bump

            if bump_took_effect:
                # "From" is the limit the container was running with when it was killed (the
                # trap), not the limit the pipeline held before the bump: after an earlier bump
                # the running limit is above the pod template's, which is what the pipeline
                # starts from under keepLimits / raiseLimitsIfNeeded.
                from_lim_bytes = ev.trap_limit_bytes or prev_lim_bytes_pre_bump
                from_txt = _fmt_memory(str(from_lim_bytes)) if from_lim_bytes else "—"
                if prev_lim_bytes_pre_bump and prev_lim_bytes_pre_bump != from_lim_bytes:
                    from_txt += f" (pre-bump {_fmt_memory(str(prev_lim_bytes_pre_bump))})"
                dr.oom_applied(from_bytes=from_lim_bytes, to_bytes=final_lim_bytes,
                               factor=rc.oom_bump_factor,
                               pre_bump_bytes=(prev_lim_bytes_pre_bump
                                               if prev_lim_bytes_pre_bump != from_lim_bytes else None))
                if oom_floor_enabled:
                    out_floor[c.container_name] = max(
                        prior_floor.get(c.container_name, 0), oom_bump_target_bytes,
                    )
                history_entry = _format_oom_boost_entry({
                    "from": _fmt_memory(str(from_lim_bytes)) if from_lim_bytes else "—",
                    "to": _fmt_memory(str(final_lim_bytes)),
                    "bump_factor": rc.oom_bump_factor,
                    "kind": ev.kind,
                })
                out_history[c.container_name] = _build_oom_boost_history(
                    out_history.get(c.container_name, ""), history_entry,
                )
                if rc.oom_floor_decay_days > 0:
                    # A new event doubles the delay before the floor may decay (capped).
                    out_backoff[name] = min(DECAY_BACKOFF_CAP, prior_backoff.get(name, 1) * 2)
                _log.info(
                    "  [oom-bump] %s/%s/%s: %s → %s (×%g%s)",
                    rec.namespace, rec.target_name, c.container_name,
                    from_txt,
                    _fmt_memory(str(final_lim_bytes)),
                    rc.oom_bump_factor,
                    f", near-miss at {(ev.peak_ratio or 0) * 100:.0f}% of the limit" if ev.kind == "near-miss" else "",
                )
            elif final_lim_bytes == prev_lim_bytes_pre_bump and post_bump_lim_bytes == prev_lim_bytes_pre_bump:
                if ev.kind == "near-miss":
                    nm_result = "covered"
                # Bump was a no-op because floors/ceilings already covered it.
                # Same as 1.11.0 / 1.12.0 behavior.
                _log.info(
                    "  [oom-noop] %s/%s/%s: trap=%s × %g already covered by limit %s",
                    rec.namespace, rec.target_name, c.container_name,
                    _fmt_memory(str(ev.trap_limit_bytes)),
                    rc.oom_bump_factor,
                    _fmt_memory(str(final_lim_bytes)),
                )
            else:
                # Bump computed and lim raised at step (2), but a downstream
                # operation reverted it. Almost certainly grow/shrink policy
                # (shrink_only specifically). Log loudly so operator knows
                # the pod will continue OOMing and can change the policy.
                if ev.kind == "near-miss":
                    nm_result = "suppressed"
                _log.warning(
                    "  [oom-bump-suppressed] %s/%s/%s: shrinkOnly clamped bump %s → %s back to %s; "
                    "pod will continue OOMing until operator removes shrinkOnly OR sets "
                    "oomDetectionEnabled=false on this workload.",
                    rec.namespace, rec.target_name, c.container_name,
                    _fmt_memory(str(prev_lim_bytes_pre_bump)) if prev_lim_bytes_pre_bump else "—",
                    _fmt_memory(str(post_bump_lim_bytes)),
                    _fmt_memory(str(final_lim_bytes)),
                )

        if nm_on:
            if nm_result == "bumped" and not bump_took_effect:
                nm_result = "suppressed"
            nm_detail["result"] = nm_result
            dr.stage("mem_near_miss", res, evaluated=True, fired=nm_result == "bumped", **nm_detail)
            dr.note_safety("near_miss", **nm_detail)
            _runstats.safety_signal(rec.namespace, "near_miss", nm_result)
        else:
            dr.stage("mem_near_miss", res, evaluated=False)

        # ── (6c) Throttle bump: did it survive the pipeline? ──────────────
        # Same rule as the OOM bump: the floor records what was APPLIED. A bump a ceiling
        # or shrinkOnly took back is not recorded, and the next sync tries again.
        if thr_attempted:
            final_cpu = _parse_cpu_m((res.get("limits") or {}).get("cpu") or "")
            if final_cpu >= thr_target_m:
                out_thr_floor[name] = max(prior_thr_floor.get(name, 0), thr_target_m)
                out_thr_last[name] = _rfc3339(now)
                out_thr_bumps[name] = prior_thr_bumps.get(name, 0) + 1
                if rc.cpu_throttle_floor_decay_days > 0:
                    out_thr_backoff[name] = min(DECAY_BACKOFF_CAP, prior_thr_backoff.get(name, 1) * 2)
                _log.info(
                    "  [cpu-throttle] %s/%s/%s: CPU limit %s → %s (p95 throttled %.1f%% of periods, "
                    "above %g%%; ×%g of the limit pods run with, %dm)",
                    rec.namespace, rec.target_name, name, f"{computed_cpu_lim}m",
                    f"{final_cpu}m", thr_detail["ratio_p95"] * 100, rc.cpu_throttle_threshold_percent,
                    rc.cpu_throttle_bump_factor, thr_detail["running_limit_m"])
            else:
                thr_result = "suppressed"
                dr.amend_stage("cpu_throttle_bump", fired=False, result="suppressed")
                _log.warning(
                    "  [cpu-throttle-suppressed] %s/%s/%s: the throttle bump to %dm was taken back "
                    "(shrinkOnly, a maxCpuLimitM ceiling or the limit policy); the container keeps "
                    "throttling until that changes", rec.namespace, rec.target_name, name, thr_target_m)
        if thr_on and cfg.prometheus_url:
            thr_detail["result"] = thr_result
            dr.note_safety("cpu_throttle", **thr_detail)
            _runstats.safety_signal(rec.namespace, "cpu_throttle", thr_result)

        # What the CR actually carries: limits the limit policy only keeps from the
        # pod template are not emitted (the webhook leaves the template's alone).
        dr.stage("limit_passthrough",
                 _emitted_resources(res, rc.emit_cpu_limits, lp_passthrough if lp_managed else None),
                 evaluated=lp_managed)
        entry = _payload_entry(
            c.container_name, res, rc.emit_cpu_limits,
            lp_passthrough=lp_passthrough if lp_managed else None,
        )
        if entry is None:
            dr.omit("empty_resources")
            continue
        payload.append(entry)
        if rc.apply_thresholds_enabled:
            # Same bounds pass as step 5, so the held and the written path
            # resolve a floor-vs-ceiling conflict identically (the ceiling
            # caps OOM growth) and consecutive syncs agree.
            # Same tail as the written value (bounds, limit policy, limit >=
            # request, CPU-limit emission) and the same emitted form: a limit
            # the limit policy only passes through from the pod template is not
            # in the live CR, so it is not compared against it either.
            wanted, _, wanted_pt, _ = _finalize_resources(
                res_wanted, bounds=bounds, rc=rc, cpu_lp=cpu_lp, mem_lp=mem_lp,
                lp_live=lp_live, lp_template=lp_template, oom_limit_bytes=oom_limit_bytes,
            )
            wanted = _emitted_resources(wanted, rc.emit_cpu_limits,
                                        wanted_pt if lp_managed else None)
            # OOM-driven only when the bump / sticky floor actually raises the
            # EMITTED memory (after policy, cap and bounds) above the live CR;
            # a floor that cannot land (shrinkOnly, freeze, ceiling) must not
            # exempt the workload from the deadband every sync.
            floor_b = floor_c if oom_floor_enabled else 0
            live_lim = ((old_res or {}).get("limits") or {}).get("memory")
            floor_lands = bool(floor_b) and (
                not live_lim or _parse_memory_bytes(live_lim) < floor_b)
            peak_lands = bool(peak_bound) and peak_binding and (
                not live_lim or _parse_memory_bytes(live_lim) < peak_bound)
            driven: bool | str = False
            if (bump_took_effect or floor_lands) and _memory_above(res, old_res):
                driven = True
            elif peak_lands and _memory_above(res, old_res):
                driven = "memory-peak"
            else:
                live_cpu = ((old_res or {}).get("limits") or {}).get("cpu")
                thr_lands = bool(thr_eff_m) and thr_binding and (
                    not live_cpu or _parse_cpu_m(live_cpu) < thr_eff_m)
                if thr_lands and _cpu_limit_above(res, old_res):
                    driven = "throttle"
            threshold_rows.append((c.container_name, wanted, driven))

    # ── (6b) HPA-aware step ────────────────────────────────────────────────
    # Last guard before the deadband: it may move a request (preserve modes,
    # headroom for an idle HPA, holds) and derives each autoscaler target from the
    # request that ends up in the CR. The thresholds then compare THIS value.
    hpa_state: dict = {}
    if hpa_step is not None and payload:
        floor_names = {c for c in out_floor
                       if c in containers_by_name and (c in {p["name"] for p in payload} or c in prior_floor)}
        floor_names |= soft_oom   # a near-miss bump is an OOM bump for the autoscaler step

        def _run_hpa(pl: list[dict], derive_only: bool = False):
            return hpa_step(
                pl, derive_only=derive_only,
                oom_memory_up=bool(events) or bool(floor_names),
                oom_containers={p["name"] for p in pl if p["name"] in events or p["name"] in floor_names},
                oom_limits=oom_limits, usage_skipped=usage_skipped)
        hpa_state["payload"], *hpa_state["rest"], hpa_state["journal"] = _run_hpa(payload)
        hpa_state["probe"] = bool(threshold_rows and prev_res_lookup)
        if hpa_state["probe"]:
            # A request the HPA step moved is the value the deadband must see.
            hpa_moved = False
            pre = {p["name"]: p for p in payload}
            post = {p["name"]: p for p in hpa_state["payload"]}
            rows = []
            for name, wanted, oom_driven in threshold_rows:
                a_, b_ = pre.get(name), post.get(name)
                if a_ is not None and b_ is not None:
                    # Only what the step MOVED replaces the wanted value: a resource it did
                    # not touch keeps the value the sync wants before the change cap, so a
                    # cap smaller than the threshold still converges.
                    wanted = {"requests": dict((wanted or {}).get("requests") or {}),
                              "limits": dict((wanted or {}).get("limits") or {})}
                    for sec in ("requests", "limits"):
                        for res_key in ("cpu", "memory"):
                            before, after = (a_.get(sec) or {}).get(res_key), (b_.get(sec) or {}).get(res_key)
                            if before != after:
                                hpa_moved = True
                                if after is None:
                                    wanted[sec].pop(res_key, None)
                                else:
                                    wanted[sec][res_key] = after
                rows.append((name, wanted, oom_driven))
            threshold_rows = rows
        for d in drs:
            d.hpa(hpa_state["journal"], entry=next(
                (p for p in hpa_state["payload"] if p["name"] == d.container), None))
    threshold_held = False

    # ── (7) Apply thresholds (deadband) ───────────────────────────────────
    # Whole-workload decision: one container moving enough writes them all.
    # Exempt: no live CR yet (first write), a container or field added or
    # removed, OOM-driven memory growth.
    dr_by_name = {d.container: d for d in drs}
    thresholds_ran = bool(threshold_rows and prev_res_lookup)
    if thresholds_ran:
        passing = _apply_threshold_reason(
            threshold_rows, prev_res_lookup, {p["name"] for p in payload}, rc)
        if passing is None:
            # What left nothing to write: the deadband itself, or an earlier step that
            # already put the wanted values back at the live ones.
            if in_cooldown:
                hold_reason = "in cooldown: the current values are kept"
            elif hpa_state.get("probe") and hpa_moved:
                hold_reason = ("the autoscaler step moved the request back to within the apply "
                               "thresholds of the current one")
            else:
                hold_reason = "no change reaches the apply thresholds"
            _log.info(
                "  [apply-threshold] %s/%s: %s (cpu >= %dm and >= %g%%, memory >= %dMi and "
                ">= %g%%) — keeping current values",
                rec.namespace, rec.target_name, hold_reason,
                rc.min_cpu_change_m, rc.min_cpu_change_percent,
                rc.min_memory_change_mi, rc.min_memory_change_percent,
            )
            held_payload: list[dict] = []
            for p in payload:
                old = prev_res_lookup[p["name"]]
                kept_res = {"requests": dict(old.get("requests") or {}),
                            "limits": dict(old.get("limits") or {})}
                # Same steps (3), (4), (5), (5b) as the written path, so both
                # resolve policy and bounds conflicts identically.
                floor_b = floor_eff.get(p["name"], 0) if oom_floor_enabled else 0
                if floor_b:
                    kept_res = _apply_oom_floor(kept_res, floor_b, rc.memory_limit_multiplier)
                # The long peak floor and the throttle floor are safety increases too: a
                # hold keeps the live values, never one below them.
                kept_res = _apply_mem_limit_floor(kept_res, peak_bounds.get(p["name"], 0))
                kept_res = _apply_cpu_limit_floor(kept_res, thr_floor_eff.get(p["name"], 0))
                if cfg.grow_only or cfg.shrink_only:
                    kept_res = _apply_grow_shrink(kept_res, old_res=old, grow_only=cfg.grow_only,
                                                  shrink_only=cfg.shrink_only)
                kept_c = containers_by_name.get(p["name"])
                kept_res, _, kept_pt, _ = _finalize_resources(
                    kept_res, bounds=bounds, rc=rc, cpu_lp=cpu_lp, mem_lp=mem_lp,
                    lp_live=old,
                    lp_template=getattr(kept_c, "template_resources", None) or {},
                    oom_limit_bytes=floor_b or 0,
                )
                kept_entry = _payload_entry(
                    p["name"], kept_res, rc.emit_cpu_limits,
                    lp_passthrough=kept_pt if lp_managed else None,
                )
                held_payload.append(kept_entry if kept_entry is not None else p)
            payload = held_payload
            threshold_held = True
            for p in payload:
                if p["name"] in dr_by_name:
                    dr_by_name[p["name"]].threshold(evaluated=True, held=True, entry=p,
                                                    reason=hold_reason)
        else:
            _log.debug("  [apply-threshold] %s/%s: written (%s)",
                       rec.namespace, rec.target_name, passing)
            for p in payload:
                if p["name"] in dr_by_name:
                    dr_by_name[p["name"]].threshold(evaluated=True, held=False, reason=passing)
    if not thresholds_ran:
        for d in drs:
            d.threshold(evaluated=False)

    if hpa_state:
        if threshold_held:
            # The deadband kept the live requests: derive the HPA targets from THOSE
            # (same requests, same anchor, so the target does not move). It may only derive
            # targets and the anchor: the requests stay exactly the live ones.
            hpa_state["payload"], *hpa_state["rest"], hpa_state["journal"] = _run_hpa(
                payload, derive_only=True)
            for d in drs:
                d.hpa(hpa_state["journal"], entry=next(
                    (p for p in hpa_state["payload"] if p["name"] == d.container), None))
        payload = hpa_state["payload"]
        hpa_state["journal"].flush()
        if hpa_out is not None:
            hpa_out["section"], hpa_out["report"], hpa_out["annotations"] = hpa_state["rest"]
            hpa_out["outcome"] = hpa_state["journal"].outcome

    # Build the per-container annotation map. Only emit annotations for
    # containers that have non-empty state. The rules are:
    #   - container is in the current workload spec (`rec.containers`)
    #     AND was rendered this sync → emit (normal path).
    #   - container is in the workload spec but skipped from rendering
    #     this sync (e.g. transient Prom miss + still in prior_floor)
    #     → emit (carry-forward, transient-miss safety).
    #   - container is NOT in the workload spec (removed from Deployment
    #     or renamed) → DROP, even if prior_floor still has an entry.
    #     The prior carry-forward was designed to survive Prom misses,
    #     not permanent container removal. Without this drop, an
    #     `oom-floor.<old-container>` annotation lingers forever
    #     after a rename — confuses `kubectl describe ro`.
    oom_annotations: dict[str, str] = {}
    rendered_names = {p["name"] for p in payload}
    current_container_names = {c.container_name for c in rec.containers}
    for container in sorted(out_floor):
        if container not in current_container_names:
            continue  # orphan from removed/renamed container
        if container not in rendered_names and container not in prior_floor:
            continue
        oom_annotations[floor_annotation_key(container)] = _fmt_memory(str(out_floor[container]))
    for container in sorted(out_last_event):
        if container not in current_container_names:
            continue
        if container not in rendered_names and container not in prior_last_event:
            continue
        oom_annotations[last_event_annotation_key(container)] = out_last_event[container]
    for container in sorted(out_history):
        if container not in current_container_names:
            continue
        if container not in rendered_names and container not in prior_history:
            continue
        oom_annotations[history_annotation_key(container)] = out_history[container]
    # Investigation flag. Same orphan-drop rule as the other
    # OOM annotations (skip containers that no longer exist; preserve flag
    # if it was already there from a prior sync).
    for container in sorted(out_investigation):
        if container not in current_container_names:
            continue
        if container not in rendered_names and container not in prior_investigation:
            continue
        oom_annotations[investigation_annotation_key(container)] = "true"
    # Floor decay backoff and the throttle floor family (opt-in features): same
    # orphan-drop rule, and nothing at all unless a feature wrote them.
    for out_map, prior_map, prefix, fmt in (
            (out_backoff, prior_backoff, OOM_DECAY_BACKOFF_PREFIX, str),
            (out_thr_floor, prior_thr_floor, THROTTLE_FLOOR_PREFIX, lambda v: f"{v}m"),
            (out_thr_last, prior_thr_last, THROTTLE_LAST_EVENT_PREFIX, str),
            (out_thr_backoff, prior_thr_backoff, THROTTLE_BACKOFF_PREFIX, str),
            (out_thr_bumps, prior_thr_bumps, THROTTLE_BUMPS_PREFIX, str),
            (out_thr_inv, prior_thr_inv, THROTTLE_INVESTIGATION_PREFIX, lambda v: "true"),
            (out_decayed_at, prior_decayed_at, OOM_DECAYED_AT_PREFIX, str),
            (out_thr_decayed_at, prior_thr_decayed_at, THROTTLE_DECAYED_AT_PREFIX, str)):
        for container in sorted(out_map):
            if container not in current_container_names:
                continue
            if container not in rendered_names and container not in prior_map:
                continue
            oom_annotations[annotation_key(prefix, container)] = fmt(out_map[container])
    if prior_reset_at:
        oom_annotations[OOM_RESET_AT_KEY] = prior_reset_at

    _decisions.finalize(drs, payload)
    return payload, oom_annotations, held


@dataclass
class OomEvent:
    """A detected OOMKilled event for a single container of a workload.

    Slow-path scans pod statuses at sync time and produces one of these
    per `(namespace, workload, container)` triple, using the MOST RECENT
    OOM seen across replicas. `trap_limit_bytes` is the value of
    `pod.spec.containers[c].resources.limits.memory` at OOM time —
    authoritative (kernel killed at this value).
    """
    namespace: str
    workload_name: str
    container: str
    finished_at: str        # RFC3339Z, used as the durable dedupe key
    trap_limit_bytes: int   # the limit that was killing the container
    # "oom": the kernel killed the container. "near-miss": its working set reached
    # `memNearMissPercent` of the limit (a soft OOM: same bump, same sticky floor; the
    # event time is the latest step at or above the threshold, not a kill).
    kind: str = "oom"
    peak_ratio: float | None = None


def list_pods(core_v1_api, namespaces: list[str]) -> tuple[dict[str, list], set[str]]:
    """`({namespace: [pod, ...]}, failed_namespaces)` — one listing per
    namespace, shared by OOM detection and the HPA-aware step (which reads a
    running pod's requests). A namespace that cannot be listed is reported,
    never guessed."""
    from kubernetes.client.rest import ApiException
    pods: dict[str, list] = {}
    failed: set[str] = set()
    for ns in sorted(set(namespaces)):
        try:
            pods[ns] = list(core_v1_api.list_namespaced_pod(ns).items or [])
        except ApiException as exc:
            _log.warning("[pods] failed to list pods in %s: %s", ns, exc)
            failed.add(ns)
    return pods, failed


def build_pod_requests_lookup(pods_by_ns: dict, workload_keys: set[tuple[str, str]]) -> dict:
    """`{(ns, workload): {container: {"cpu": m | None, "memory": bytes | None}}}`
    from the newest Running, non-terminating pod of each workload.

    An autoscaler's utilization is computed over every container of the pod —
    including ones injected at admission (service-mesh proxies and the like)
    that the workload's own spec does not list — so the pod, not the spec, is
    the source of the pod-level request sum. Init containers do not count.
    """
    out: dict = {}
    for ns, pods in pods_by_ns.items():
        best: dict = {}
        for pod in pods:
            if getattr(pod.status, "phase", None) != "Running" or pod.metadata.deletion_timestamp:
                continue
            wl = _resolve_workload_name_from_pod(pod)
            if not wl or (ns, wl) not in workload_keys:
                continue
            created = str(pod.metadata.creation_timestamp or "")
            if wl not in best or created > best[wl][0]:
                best[wl] = (created, pod)
        for wl, (_, pod) in best.items():
            reqs = {}
            for c in pod.spec.containers or []:
                r = getattr(c.resources, "requests", None) or {}
                reqs[c.name] = {
                    "cpu": (_parse_cpu_m(str(r["cpu"])) or None) if r.get("cpu") else None,
                    "memory": (_parse_memory_bytes(str(r["memory"])) or None) if r.get("memory") else None,
                }
            out[(ns, wl)] = reqs
    return out


def detect_oom_events(
    core_v1_api,
    namespaces: list[str],
    workload_keys: set[tuple[str, str]],
    failed_namespaces: "set[str] | None" = None,
    pods_by_ns: dict | None = None,
) -> dict[tuple[str, str, str], OomEvent]:
    """List pods in opted-in namespaces, scan `lastState.terminated`,
    and return the most-recent OOM per `(ns, workload, container)`.

    `workload_keys` is `{(ns, target_name)}` from `list_workloads` —
    we only emit events for pods that resolve to a known opt-in
    workload (filters out pods owned by non-controller resources or
    workload kinds we don't manage).

    Pods are mapped to workload via ownerReferences (Deployment via
    ReplicaSet, StatefulSet directly, DaemonSet directly). Pods with
    no resolvable workload are skipped silently.

    `pods_by_ns` is a listing already made by `list_pods` (shared with the
    HPA-aware step); without it the pods are listed here.
    """
    from kubernetes.client.rest import ApiException

    events: dict[tuple[str, str, str], OomEvent] = {}
    for ns in sorted(set(namespaces)):
        if pods_by_ns is not None:
            if ns not in pods_by_ns:
                # its listing failed (already warned by `list_pods`)
                if failed_namespaces is not None:
                    failed_namespaces.add(ns)
                continue
            items = pods_by_ns[ns]
        else:
            try:
                items = core_v1_api.list_namespaced_pod(ns).items or []
            except ApiException as exc:
                _log.warning("[oom] failed to list pods in %s: %s — skipping ns", ns, exc)
                if failed_namespaces is not None:
                    failed_namespaces.add(ns)
                continue
        for pod in items:
            workload_name = _resolve_workload_name_from_pod(pod)
            if not workload_name:
                continue
            if (ns, workload_name) not in workload_keys:
                continue
            spec_limits = _spec_memory_limits(pod)
            for cs in pod.status.container_statuses or []:
                last_state = cs.last_state
                term = last_state.terminated if last_state else None
                if not term or term.reason != "OOMKilled":
                    continue
                finished_at = _normalize_rfc3339(term.finished_at)
                if not finished_at:
                    continue
                trap_limit = spec_limits.get(cs.name, 0)
                if not trap_limit:
                    continue
                key = (ns, workload_name, cs.name)
                prev = events.get(key)
                if prev is None or finished_at > prev.finished_at:
                    events[key] = OomEvent(
                        namespace=ns,
                        workload_name=workload_name,
                        container=cs.name,
                        finished_at=finished_at,
                        trap_limit_bytes=trap_limit,
                    )
    return events


def _resolve_workload_name_from_pod(pod) -> str:
    """Extract Deployment/StatefulSet/DaemonSet name from pod ownerRefs."""
    meta = pod.metadata
    refs = (meta.owner_references if meta else None) or []
    for ref in refs:
        kind = ref.kind or ""
        name = ref.name or ""
        if not name:
            continue
        if kind in ("StatefulSet", "DaemonSet"):
            return name
        if kind == "ReplicaSet":
            # Strip pod-template-hash suffix: "myapp-79c8d8d8f" → "myapp".
            parts = name.rsplit("-", 1)
            if len(parts) == 2 and parts[1] and parts[1].isalnum():
                return parts[0]
            return name
    return ""


def _spec_memory_limits(pod) -> dict[str, int]:
    """`{container_name: limit_bytes}` from pod.spec.containers."""
    out: dict[str, int] = {}
    spec = pod.spec
    for c in (spec.containers if spec else None) or []:
        resources = c.resources
        if resources is None:
            continue
        limits = resources.limits or {}
        mem = limits.get("memory")
        if not mem:
            continue
        try:
            out[c.name] = _parse_memory_bytes(mem)
        except (ValueError, TypeError):
            continue
    return out


def _normalize_rfc3339(value) -> str | None:
    """Coerce `finishedAt` (datetime or string) to RFC3339Z string."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    s = str(value).strip()
    return s or None


def _res_brief(res: dict) -> str:
    """Compact `req=cpu/mem lim=cpu/mem` rendering for log lines."""
    r = res.get("requests") or {}
    lim = res.get("limits") or {}
    return (f"req={r.get('cpu', '—')}/{r.get('memory', '—')} "
            f"lim={lim.get('cpu', '—')}/{lim.get('memory', '—')}")


_MIB = 1 << 20

# (section, key) → hard maximum attribute on ResourceBounds (0 = unset).
_MAX_BOUND_ATTR = {
    ("requests", "cpu"): "max_cpu_request_m",
    ("requests", "memory"): "max_memory_request_mi",
    ("limits", "cpu"): "max_cpu_limit_m",
    ("limits", "memory"): "max_memory_limit_mi",
}


def _apply_max_change(
    res: dict,
    baseline: dict,
    percent: float,
    *,
    exempt_memory_up: bool,
    bounds: ResourceBounds,
) -> dict:
    """Clamp every request/limit to within ±`percent` of its baseline value.

    Fields without a baseline value (or a zero baseline) are left alone. With
    `exempt_memory_up`, memory may grow past the cap (OOM-driven growth) but
    a memory decrease is still capped. The configured max bounds are hard
    invariants and win over the cap's lower edge; `limits >= requests` is
    restored afterwards.
    """
    if percent <= 0 or not baseline:
        return res
    frac = percent / 100.0
    out: dict = {}
    for section in ("requests", "limits"):
        new_s = dict(res.get(section) or {})
        old_s = baseline.get(section) or {}
        for key in ("cpu", "memory"):
            new_v, old_v = new_s.get(key), old_s.get(key)
            if not new_v or not old_v:
                continue
            is_cpu = key == "cpu"
            unit = 1 if is_cpu else _MIB
            new_n = (_parse_cpu_m(new_v) if is_cpu else _parse_memory_bytes(new_v)) / unit
            old_n = (_parse_cpu_m(old_v) if is_cpu else _parse_memory_bytes(old_v)) / unit
            if old_n <= 0:
                continue
            upper = int(old_n * (1 + frac))          # floor: stay inside the cap
            lower = -int(-(old_n * (1 - frac)) // 1)  # ceil
            capped = new_n
            if new_n > upper and not (exempt_memory_up and not is_cpu):
                capped = upper
            elif new_n < lower:
                capped = max(lower, 0)
            if capped == new_n:
                continue
            max_v = getattr(bounds, _MAX_BOUND_ATTR[(section, key)], 0)
            if max_v:
                capped = min(capped, max_v)
            capped = int(capped)
            new_s[key] = f"{capped}m" if is_cpu else _fmt_memory(str(capped * _MIB))
        if new_s:
            out[section] = new_s
    for key, parse in (("cpu", _parse_cpu_m), ("memory", _parse_memory_bytes)):
        req = (out.get("requests") or {}).get(key)
        lim = (out.get("limits") or {}).get(key)
        if req and lim and parse(lim) < parse(req):
            out["limits"][key] = req
    return out


def _emitted_resources(res: dict, emit_cpu_limits: bool,
                       lp_passthrough: set[str] | None) -> dict:
    """What the CR carries for `res`: the limits the limit policy only passes
    through from the pod template are omitted (the webhook leaves the template's
    limits alone), unless `emitCpuLimits: false` forces the sub-tree to be
    replaced, in which case the kept memory limit is pinned."""
    limits = res.get("limits") or {}
    if (lp_passthrough is not None and emit_cpu_limits
            and not any(k not in lp_passthrough for k in limits)):
        out = dict(res)
        out.pop("limits", None)
        return out
    return res


def _finalize_resources(res: dict, *, bounds, rc, cpu_lp: str, mem_lp: str,
                        lp_live: dict | None, lp_template: dict,
                        oom_limit_bytes: int,
                        on_stage=None) -> tuple[dict, dict, set[str], list[str]]:
    """The single tail every emitted value goes through, in this order:

      (5)  ceilings, then floors (floors win)
      (5a) limit policy, the last word on the limit of a policy-managed
           resource; an OOM-imposed memory limit still raises a kept limit
      (5a') limit >= request
      (5b) CPU-limit emission policy (`emitCpuLimits: false`)

    Used for the value written, the value the apply thresholds compare and the
    value a threshold hold keeps, so the three cannot drift apart. `on_stage`
    (the decision record's `stage`) is told about each step of the written path
    only. Returns `(res, res_before_limit_policy, passthrough, notes)`.
    """
    def _note(name, value, **kw):
        if on_stage is not None:
            on_stage(name, value, **kw)

    cpu_limit = (res.get("limits") or {}).get("cpu")
    if not rc.emit_cpu_limits and cpu_limit:
        # The CPU limit is dropped at 5b anyway: it must not first lower a request that
        # growOnly / the live CR kept above it (`limit < request` lowers the request). It
        # is put back after the ceilings so 5b still shows it going.
        res = _clamp_to_ceilings(_drop_cpu_limit(res), bounds)
        res = {**res, "limits": {**(res.get("limits") or {}), "cpu": cpu_limit}}
    else:
        res = _clamp_to_ceilings(res, bounds)
    _note("ceilings_final", res)
    res = _enforce_floors(res, bounds)
    _note("floors_final", res)
    res_pre_lp = res
    passthrough: set[str] = set()
    notes: list[str] = []
    managed = cpu_lp != _LP_COMPUTE or mem_lp != _LP_COMPUTE
    if managed:
        # A grow/shrink that suppressed the OOM bump keeps it suppressed: the
        # OOM limit only applies while the memory limit still carries it.
        mem_now = (res.get("limits") or {}).get("memory")
        oom_survives = bool(mem_now) and _parse_memory_bytes(mem_now) >= oom_limit_bytes
        res, passthrough, notes = apply_limit_policy(
            res, cpu_policy=cpu_lp, memory_policy=mem_lp,
            raise_ratio=rc.limit_raise_ratio, live=lp_live, template=lp_template,
            bounds=bounds, oom_limit_bytes=oom_limit_bytes if oom_survives else 0,
            emit_cpu_limits=rc.emit_cpu_limits,
        )
    _note("limit_policy", res, evaluated=managed, cpu_policy=cpu_lp, memory_policy=mem_lp,
          passthrough=sorted(passthrough) or None)
    res = ensure_limit_covers_request(res)
    _note("limit_covers_request", res)
    if not rc.emit_cpu_limits:
        res = _drop_cpu_limit(res)
    _note("cpu_limit_policy", res, evaluated=not rc.emit_cpu_limits)
    return res, res_pre_lp, passthrough, notes


def _payload_entry(name: str, res: dict, emit_cpu_limits: bool,
                   lp_passthrough: set[str] | None = None) -> dict | None:
    """One `spec.containers[]` item from computed resources (None when empty)."""
    res = _emitted_resources(res, emit_cpu_limits, lp_passthrough)
    requests = res.get("requests") or {}
    limits = res.get("limits") or {}
    if not requests and not limits:
        return None
    entry: dict = {"name": name}
    if requests:
        entry["requests"] = dict(requests)
    if limits:
        entry["limits"] = dict(limits)
    elif not emit_cpu_limits:
        # Explicit empty `limits` tells the webhook to REMOVE the pod's
        # limits sub-tree; an absent key would leave a template CPU limit.
        entry["limits"] = {}
    return entry


def _memory_above(res: dict, live: dict | None) -> bool:
    """True when `res` emits a memory request or limit above the live one."""
    for section in ("limits", "requests"):
        new_v = (res.get(section) or {}).get("memory")
        old_v = ((live or {}).get(section) or {}).get("memory")
        if new_v and (not old_v or _parse_memory_bytes(new_v) > _parse_memory_bytes(old_v)):
            return True
    return False


def _cpu_limit_above(res: dict, live: dict | None) -> bool:
    """True when `res` emits a CPU limit above the live one (or there is none live)."""
    new_v = (res.get("limits") or {}).get("cpu")
    old_v = ((live or {}).get("limits") or {}).get("cpu")
    return bool(new_v) and (not old_v or _parse_cpu_m(new_v) > _parse_cpu_m(old_v))


def _change_passes(new_v: str, old_v: str, is_cpu: bool, rc) -> bool:
    """True when one field's move reaches BOTH thresholds of its resource.

    A resource whose two thresholds are 0 is not gated: any real change
    passes. Both comparisons are inclusive (exactly at a threshold passes).
    """
    if is_cpu:
        new_n, old_n = _parse_cpu_m(new_v), _parse_cpu_m(old_v)
        unit_thr, pct_thr = rc.min_cpu_change_m, rc.min_cpu_change_percent
    else:
        new_n = _parse_memory_bytes(new_v) / _MIB
        old_n = _parse_memory_bytes(old_v) / _MIB
        unit_thr, pct_thr = rc.min_memory_change_mi, rc.min_memory_change_percent
    delta = abs(new_n - old_n)
    if delta == 0:
        return False
    # Percent of the LARGER of the two values: symmetric, so a move and its
    # reverse are judged alike (relative-to-old lets 100→110 pass at 10% but
    # holds 110→100 at 9.1%, ratcheting values up). Always within (0, 100].
    # Rounded to drop float noise (9.999999 %) so the boundary is exact.
    pct = round(delta * 100.0 / max(old_n, new_n), 9)
    return round(delta, 9) >= unit_thr and pct >= pct_thr


def _apply_threshold_reason(
    rows: list[tuple[str, dict, bool]],
    live: dict[str, dict],
    payload_names: set[str],
    rc,
) -> str | None:
    """Why the workload's change is worth writing, or None to keep live values.

    `rows` holds `(container, wanted resources, driven)`; `live` is the live
    CR's per-container resources. `driven` is falsy, or a safety increase that
    is never held by the deadband: `True` (an OOM bump or sticky floor) or the
    label of the signal that raised the value (`memory-peak`, `throttle`).
    """
    if set(live) != payload_names:
        return "container set changed"
    for name, wanted, driven in rows:
        if driven:
            return f"{name}: {driven if isinstance(driven, str) else 'OOM'}-driven"
        old = live.get(name) or {}
        for section in ("requests", "limits"):
            new_s = wanted.get(section) or {}
            old_s = old.get(section) or {}
            if set(new_s) != set(old_s):
                return f"{name}: {section} fields changed"
            for key in ("cpu", "memory"):
                if key in new_s and _change_passes(new_s[key], old_s[key], key == "cpu", rc):
                    return f"{name}: {section}.{key}"
    return None


def _clamp_to_ceilings(res: dict, bounds: ResourceBounds) -> dict:
    """Lower every request/limit above its configured maximum (0 = unset).

    Restores `limits >= requests` afterwards by LOWERING the request to a
    clamped limit, so the result never exceeds any ceiling. Floors are the
    caller's next step (`_enforce_floors`) and win over this.
    """
    out = {s: dict(res.get(s) or {}) for s in ("requests", "limits") if res.get(s) is not None}
    for (section, key), attr in _MAX_BOUND_ATTR.items():
        max_v = getattr(bounds, attr, 0)
        val = (out.get(section) or {}).get(key)
        if not max_v or not val:
            continue
        if key == "cpu" and _parse_cpu_m(val) > max_v:
            out[section][key] = f"{max_v}m"
        elif key == "memory" and _parse_memory_bytes(val) > max_v * _MIB:
            out[section][key] = _fmt_memory(str(max_v * _MIB))
    for key, parse in (("cpu", _parse_cpu_m), ("memory", _parse_memory_bytes)):
        req = (out.get("requests") or {}).get(key)
        lim = (out.get("limits") or {}).get(key)
        if req and lim and parse(lim) < parse(req):
            out["requests"][key] = lim
    return out


def _drop_cpu_limit(res: dict) -> dict:
    """Return `res` without `limits.cpu` (and without an emptied `limits`)."""
    limits = dict(res.get("limits") or {})
    if "cpu" not in limits:
        return res
    limits.pop("cpu")
    out = dict(res)
    if limits:
        out["limits"] = limits
    else:
        out.pop("limits", None)
    return out


def _apply_oom_floor(res: dict, floor_bytes: int, multiplier: float) -> dict:
    """Clamp memory request/limit up to the OOM floor.

    The floor is the highest limit the webhook fast-path has bumped this
    container to after observing an OOMKilled. Recommendation never
    drops below that — re-OOMing at a smaller limit defeats the bump.

    `multiplier` is the memory limit multiplier; request rises
    proportionally so `lim/req` stays within the chart's expected ratio
    (typically 3x).
    """
    new_res = dict(res)
    new_res["limits"] = dict(new_res.get("limits") or {})
    new_res["requests"] = dict(new_res.get("requests") or {})

    current_lim = (new_res["limits"].get("memory") or "")
    current_lim_bytes = _parse_memory_bytes(current_lim) if current_lim else 0
    if floor_bytes > current_lim_bytes:
        new_res["limits"]["memory"] = _fmt_memory(str(floor_bytes))

    # Keep request:limit ratio sane — scale request to floor / multiplier
    # if the multiplier is set, otherwise leave the request alone (the
    # caller's enforce_floors run already enforced the configured min).
    mult = multiplier or 1.0
    target_req_bytes = int(floor_bytes / mult)
    current_req = (new_res["requests"].get("memory") or "")
    current_req_bytes = _parse_memory_bytes(current_req) if current_req else 0
    if target_req_bytes > current_req_bytes:
        new_res["requests"]["memory"] = _fmt_memory(str(target_req_bytes))

    return new_res


def _apply_mem_limit_floor(res: dict, floor_bytes: int) -> dict:
    """Raise `limits.memory` to `floor_bytes`; never lowers it, never touches the request
    (the long peak bound is a limit floor, unlike an OOM floor, which scales the request)."""
    lim = (res.get("limits") or {}).get("memory")
    if not floor_bytes or not lim or _parse_memory_bytes(lim) >= floor_bytes:
        return res
    out = dict(res)
    out["limits"] = {**res["limits"], "memory": _fmt_memory(str(floor_bytes))}
    return out


def _apply_cpu_limit_floor(res: dict, floor_m: int) -> dict:
    """Raise an emitted `limits.cpu` to `floor_m` millicores; never lowers it. A container
    with no CPU limit in `res` is left alone: a floor never invents a limit."""
    lim = (res.get("limits") or {}).get("cpu")
    if not floor_m or not lim or _parse_cpu_m(lim) >= floor_m:
        return res
    out = dict(res)
    out["limits"] = {**res["limits"], "cpu": f"{floor_m}m"}
    return out


def _decay_floor(floor: int, *, unit: int, last_event: str | None, backoff: int, days: float,
                 step_percent: float, bound: int, now: datetime,
                 last_step: str | None = None, interval_hours: float = 0.0) -> tuple[int | None, dict]:
    """One sync of sticky-floor decay: `(floor after, detail)`; `None` when it is removed.

    The floor may step down by at most `step_percent` per sync once `days` x `backoff`
    days have passed since its last event (`last_event`, RFC3339Z; none = no clock, no
    decay). It is never taken below `bound` (the long peak bound or the computed value,
    whichever is higher): a step that would reach it removes the floor, because from
    there it is redundant and the emitted value does not change. `unit` is 1 (CPU
    millicores) or a MiB (memory bytes), the granularity a step is rounded UP to. After the
    delay it steps at most once per `interval_hours` (measured from `last_step`; 0 = every call).
    """
    detail = {"floor_from": floor, "days": days, "backoff": backoff, "step_percent": step_percent,
              "delay_days": round(days * backoff, 4), "bound": bound or None}
    when = _parse_rfc3339(last_event)
    if when is None:
        return floor, {**detail, "status": "no_event_time"}
    age = (now - when).total_seconds() / 86400.0
    detail["age_days"] = round(age, 4)
    if age < days * backoff:
        return floor, {**detail, "status": "waiting"}
    stepped_at = _parse_rfc3339(last_step)
    if interval_hours > 0 and stepped_at is not None:
        since_h = (now - stepped_at).total_seconds() / 3600.0
        if since_h < interval_hours:
            # The delay has passed, but the decay is time-based: one step per interval, however
            # often the sync runs.
            return floor, {**detail, "status": "waiting", "reason": "interval",
                           "next_step_in_hours": round(interval_hours - since_h, 2)}
    step = floor * (1.0 - step_percent / 100.0)
    candidate = -(-int(step) // unit) * unit
    if candidate >= floor:
        candidate = floor - unit
    if floor <= bound or candidate <= bound:
        return None, {**detail, "status": "removed", "floor_to": None}
    return candidate, {**detail, "status": "stepped", "floor_to": candidate}


def _delta(new_val: str | None, old_val: str | None, is_cpu: bool) -> str:
    """Return a `(+N%)` / `(-N%)` suffix for the new vs old quantity, empty when
    the change is below 1% or one side is missing.
    """
    if not new_val or not old_val or new_val == old_val:
        return ""
    parse = _parse_cpu_m if is_cpu else _parse_memory_bytes
    try:
        n = parse(new_val); o = parse(old_val)
    except (ValueError, TypeError):
        return ""
    if o == 0:
        return ""
    pct = (n - o) * 100 // o
    if pct == 0:
        return ""
    return f" ({'+' if pct > 0 else ''}{pct}%)"


def _value_with_delta(new_val: str | None, old_val: str | None, is_cpu: bool) -> str:
    """Render `<value>` or `<old> → <new> (+/-N%)` depending on whether the
    value changed materially since the previous CR.

    The before→after form makes the log self-contained: the operator no
    longer needs to dig into the previous MR to learn what the value was
    BEFORE the proposed change. Falls back to the bare new value when
    there's no previous (first sync) or the change is below the 1%
    threshold `_delta` already uses.
    """
    new_disp = new_val or "—"
    if not new_val or not old_val or new_val == old_val:
        return new_disp
    delta = _delta(new_val, old_val, is_cpu=is_cpu)
    if not delta:
        return new_disp
    return f"{old_val} → {new_val}{delta}"


def _log_entry_deltas(entries: list[WebhookEntry], old_docs: dict[str, dict], path: str) -> None:
    """One-line-per-container summary of the resources written into each CR.

    `old_docs` maps relative file path → {cr_name: parsed_doc}. With the
    one-file-per-Namespace layout, a single file holds many ResourceOverride
    documents; we look up each entry's previous values by its CR name within
    the file's index.
    """
    by_ns: dict[str, list[WebhookEntry]] = {}
    for e in entries:
        by_ns.setdefault(e.namespace, []).append(e)

    # Blank line BEFORE every [OK] namespace block (including the first) so
    # the write-phase visually separates from the discovery-phase preamble
    # printed by main.cmd_sync. Log viewers like Argo CD's strip leading
    # whitespace per line, so blank lines are the only reliable separator
    # between dense per-container delta blocks.
    for ns, ns_entries in by_ns.items():
        _log.info("")
        first = ns_entries[0]
        rel = _cr_relpath(first, path)
        _log.info("[OK] %s: %s", ns, rel,
                  extra={"namespace": ns, "cr_path": rel, "status": "ok"})
        # Width of the `cr_name/container` column across this namespace's
        # entries — padding to the widest entry's label makes the per-line
        # `req=`/`lim=` blocks line up vertically, much easier to scan than
        # ragged-right output. Containers are emitted as a tree under the
        # `[OK] <ns>:` header using `├─` / `└─` connectors so the
        # hierarchy survives log viewers that strip leading whitespace
        # (Argo CD UI strips spaces, preserves Unicode box-drawing chars).
        ns_containers: list[tuple[WebhookEntry, dict]] = [
            (e, c) for e in ns_entries for c in e.containers
        ]
        label_w = max(
            (len(f"{e.cr_name}/{c['name']}") for e, c in ns_containers),
            default=0,
        )
        old_for_file = old_docs.get(rel) or {}
        for idx, (e, c) in enumerate(ns_containers):
            connector = "└─" if idx == len(ns_containers) - 1 else "├─"
            old_doc = old_for_file.get(e.cr_name) if isinstance(old_for_file, dict) else None
            old_containers = _old_containers_by_name(old_doc or {})
            req_cpu = c.get("requests", {}).get("cpu")
            req_mem = c.get("requests", {}).get("memory")
            lim_cpu = c.get("limits",   {}).get("cpu")
            lim_mem = c.get("limits",   {}).get("memory")
            old = old_containers.get(c["name"], {})
            old_req = old.get("requests", {}) or {}
            old_lim = old.get("limits", {}) or {}
            label = f"{e.cr_name}/{c['name']}".ljust(label_w)
            # Render each value as either `<v>` or `<old> → <new> (+/-N%)`
            # so the log is self-contained — the operator sees what
            # changed AND what it changed FROM without opening the MR.
            req_cpu_s = _value_with_delta(req_cpu, old_req.get("cpu"),    is_cpu=True)
            req_mem_s = _value_with_delta(req_mem, old_req.get("memory"), is_cpu=False)
            lim_cpu_s = _value_with_delta(lim_cpu, old_lim.get("cpu"),    is_cpu=True)
            lim_mem_s = _value_with_delta(lim_mem, old_lim.get("memory"), is_cpu=False)
            # "Unchanged" = every value either has no prior baseline (—)
            # or the new value equals the old. The text formatter renders
            # the whole line gray so the scan jumps past it.
            unchanged = (
                req_cpu_s == (req_cpu or "—")
                and req_mem_s == (req_mem or "—")
                and lim_cpu_s == (lim_cpu or "—")
                and lim_mem_s == (lim_mem or "—")
            )
            extras = {
                "namespace": ns,
                "workload": e.cr_name,
                "container": c["name"],
                "req_cpu": req_cpu,
                "req_mem": req_mem,
                "lim_cpu": lim_cpu,
                "lim_mem": lim_mem,
            }
            if unchanged:
                extras["unchanged"] = True
            _log.info(
                "  %s %s  req=cpu:%s mem:%s  lim=cpu:%s mem:%s",
                connector, label,
                req_cpu_s, req_mem_s,
                lim_cpu_s, lim_mem_s,
                extra=extras,
            )


def _old_containers_by_name(doc: dict) -> dict[str, dict]:
    """Index a previously committed CR's containers by name for delta lookup."""
    out: dict[str, dict] = {}
    for c in (doc.get("spec") or {}).get("containers") or []:
        if isinstance(c, dict) and c.get("name"):
            out[c["name"]] = c
    return out


# Stable subset of the k8s.io recommended labels — the keys we read from a
# workload's PodTemplate to build a selector that's unique enough that the
# admission webhook never matches two CRs to the same pod. Skipped on
# purpose:
#   - `version`     — changes on every chart upgrade, would invalidate the CR.
#   - `managed-by`  — typically the constant "Helm", adds nothing.
#   - `part-of`     — chart-author discretion, not always present and not
#                     always distinguishing (Loki sets "memberlist" only on
#                     some workloads, none on others).
# Combined, instance + name + component covers Bitnami, kube-prometheus-stack,
# Loki, Argo CD, n8n, sonarqube, grafana, jaeger and friends — every chart we
# have audited so far. See the comment block at the top of the module for the
# survey methodology.
_SELECTOR_LABEL_KEYS = (
    "app.kubernetes.io/instance",
    "app.kubernetes.io/name",
    "app.kubernetes.io/component",
)

# Labels that change per rollout, per chart version or per Job run: never part of a CR selector.
_VOLATILE_POD_LABELS = frozenset({
    "pod-template-hash", "controller-revision-hash", "statefulset.kubernetes.io/pod-name",
    "controller-uid", "job-name", "batch.kubernetes.io/controller-uid", "batch.kubernetes.io/job-name",
    "app.kubernetes.io/version", "app.kubernetes.io/managed-by", "helm.sh/chart",
})


def _derive_selector(rec) -> dict[str, str]:
    """Pick the most distinguishing stable subset of labels from the workload's
    PodTemplate so the CR's matchLabels never overlaps with a sibling CR.

    Loki specifically motivated this: its chart deploys four StatefulSets that
    share `instance: loki` AND `name: loki`; only `component`
    (`single-binary` / `memcached-chunks-cache` / `memcached-results-cache` /
    `gateway`) tells them apart. Pre-1.4.1 the selector was just
    `instance: loki`, every Loki pod matched every loki-* CR, the webhook
    fell back to "last write wins" with a `[mutate] container memcached
    matched by multiple overrides` warning per admission.

    Workloads with NONE of the recommended labels on their PodTemplate (raw
    kustomize, plain manifests, charts using `app:` / `run:`): the workload's
    own `spec.selector.matchLabels`, which the API server guarantees every pod
    of the workload carries. Without it (a CronJob, or a caller that did not
    capture it) the legacy guess `app.kubernetes.io/instance: <release>` or
    `app.kubernetes.io/name: <workload-name>` is used only when the template
    actually carries that label; otherwise the template's stable labels. A
    guessed label the pods do not carry makes a CR that never matches a pod:
    nothing is applied and nothing is restarted, silently.
    """
    template = dict(getattr(rec, "pod_template_labels", None) or {})
    selector = {k: template[k] for k in _SELECTOR_LABEL_KEYS if template.get(k)}
    if selector:
        return selector
    workload_selector = dict(getattr(rec, "selector_match_labels", None) or {})
    if workload_selector:
        return workload_selector
    # Legacy guesses, kept only where the pods really carry the label (or the template is unknown).
    if rec.helm_release:
        legacy = {"app.kubernetes.io/instance": rec.helm_release}
    else:
        legacy = {"app.kubernetes.io/name": rec.target_name}
    if not template or all(template.get(k) == v for k, v in legacy.items()):
        return legacy
    stable = {k: v for k, v in template.items() if k not in _VOLATILE_POD_LABELS}
    return stable or legacy


def _cr_relpath(e: WebhookEntry, cr_path: str) -> str:
    """Path of the CR file relative to the cloned repo root.

    One file per Namespace directly under `cr_path`. Multiple workloads in
    the same Namespace share this file as separate YAML documents (see
    _render_namespace_file).
    """
    return f"{cr_path}/{e.namespace}{CR_FILE_SUFFIX}"


# --------------------------------------------------------------------------- #
# YAML emission                                                                #
# --------------------------------------------------------------------------- #

def _render_cr_doc(e: WebhookEntry, prev_doc: dict | None = None) -> dict:
    """Build the in-memory ResourceOverride document for a single workload.

    Used by `_render_namespace_file` to aggregate multiple workloads of the
    same Namespace into a multi-document YAML file.

    `prev_doc` is the previously committed CR for this workload (parsed
    from the existing namespace file). Carry-forward strategy:

      - **OOM annotations** (`oom-floor.<c>` / `oom-last-event.<c>` /
        `oom-boost-history.<c>`, plus the legacy single-key forms): the
        slow-path's bump logic owns these, sets them via
        `WebhookEntry.oom_annotations`. We do NOT carry forward from
        prev_doc here — the bump logic already merged with prev state
        before producing `oom_annotations`. Legacy single-key annotations
        on prev_doc are dropped (migration to per-container completes
        on this write).
      - **Other operator-added annotations** (cost-center, team labels,
        etc): carried forward verbatim. The slow-path is the CR's
        rebuilder, but it must not wipe operator metadata.
      - **Labels**: same — the tool's `app.kubernetes.io/managed-by` is
        set unconditionally, plus everything else from prev_doc.
    """
    annotations: dict[str, str] = {}
    labels: dict[str, str] = {}
    if prev_doc:
        prev_meta = prev_doc.get("metadata") or {}
        for k, v in (prev_meta.get("annotations") or {}).items():
            if k == ARGOCD_TRACKING_ID_ANNOTATION:
                # Written by ArgoCD on the live object, never meaningful in
                # git; carrying it would make another Application claim the CR.
                continue
            if k == _hpa.HPA_ANCHOR_ANNOTATION:
                continue  # owned by the HPA step — set below from the entry
            if _is_oom_annotation(k):
                # Owned by the OOM logic — handled below via
                # e.oom_annotations. Skip here to drop legacy CSV keys
                # cleanly (the new per-container shape replaces them).
                continue
            annotations[k] = v
        labels.update(prev_meta.get("labels") or {})

    # OOM annotations come from the entry — bump logic merged with
    # prev state already, so this is the canonical post-merge view.
    if e.oom_annotations:
        annotations.update(e.oom_annotations)
    annotations.update(e.hpa_annotations or {})

    # Change audit: refreshed only when the container resources differ from
    # the previously committed doc, so a no-op sync renders identical bytes.
    _stamp_change_audit(
        annotations, e.containers,
        ((prev_doc or {}).get("spec") or {}).get("containers"),
        existed=prev_doc is not None,
    )

    # Tool-owned labels always present: the tool marker and, when the release
    # is known, its owner (always the current one, never carried from a prev doc).
    labels["app.kubernetes.io/managed-by"] = "kube-resource-updater"
    if e.owner:
        labels[OWNER_LABEL] = e.owner
    # No owner known: an owner label already committed stays exactly as it is.

    metadata: dict = {
        "name": e.cr_name,
        "namespace": e.namespace,
        "labels": labels,
    }
    if annotations:
        metadata["annotations"] = annotations

    # Force-quote every selector label value so ruamel emits them with
    # explicit quotes. Without this, label values that LOOK like YAML 1.1
    # booleans (`on`, `off`, `yes`, `no`) get emitted unquoted, and
    # downstream Go yaml.v2 parsers (ArgoCD, kubectl convert paths, the
    # apiserver's manifest reader) coerce them to `true`/`false` instead
    # of strings — apiserver then rejects the CR because matchLabels
    # values MUST be strings.
    match_labels = {
        k: DoubleQuotedScalarString(v) for k, v in e.selector_labels.items()
    }

    spec: dict = {
        "selector": {
            "matchLabels": match_labels,
        },
        "containers": [_ordered_container(c) for c in e.containers],
    }
    if e.hpa:
        spec["hpa"] = e.hpa
    return {
        "apiVersion": CR_API_VERSION,
        "kind": CR_KIND,
        "metadata": metadata,
        "spec": spec,
    }


def _render_namespace_file(
    entries_for_ns: list[WebhookEntry],
    prev_docs: dict[str, dict] | None = None,
    preserve_cr_names: set[str] | None = None,
) -> str:
    """Render all ResourceOverrides for one Namespace into a single file.

    Stable ordering: workloads sorted by their CR name so diffs across runs only
    reflect actual value changes. Multi-document YAML (`---` separator) per
    workload — kubectl, kubeval and ArgoCD all consume this format natively.

    `prev_docs` maps CR name → previously committed CR dict for this file,
    used to carry forward the `oom-boost-history` annotation across syncs.

    `preserve_cr_names` lists CR names whose previously-committed content should
    be re-emitted **verbatim** from `prev_docs` instead of being rendered from a
    new entry. Used during pass-1 of bucket-split writes: workloads in the OTHER
    bucket (e.g. MR bucket during a direct-push pass) carry forward unchanged so
    the on-disk file doesn't accidentally drop them. Workloads listed in both
    `entries_for_ns` AND `preserve_cr_names` are treated as new (the entry
    wins — defensive against caller confusion).
    """
    yaml = YAML()
    yaml.default_flow_style = False
    yaml.indent(mapping=2, sequence=4, offset=2)
    yaml.preserve_quotes = True
    yaml.explicit_start = True   # emit leading '---' on every document

    prev_docs = prev_docs or {}
    preserve = set(preserve_cr_names or ())
    rendered: list[tuple[str, dict]] = []

    # New entries: rendered through the normal _render_cr_doc path so they pick
    # up prev_doc carry-forward (non-OOM annotations, labels) automatically.
    new_names: set[str] = set()
    for e in entries_for_ns:
        new_names.add(e.cr_name)
        rendered.append((e.cr_name, _render_cr_doc(e, prev_docs.get(e.cr_name))))

    # Preserve entries: emit prev_doc directly. Skips anything that's also being
    # re-rendered as a new entry (new wins).
    for name in preserve - new_names:
        prev = prev_docs.get(name)
        if prev is not None:
            rendered.append((name, prev))

    rendered.sort(key=lambda kv: kv[0])
    buf = StringIO()
    for _, doc in rendered:
        yaml.dump(doc, buf)
    return buf.getvalue()


def _ordered_container(c: dict) -> dict:
    """Re-emit a container entry in the canonical order (name first, then requests, then limits)."""
    out = {"name": c["name"]}
    if c.get("requests"):
        out["requests"] = c["requests"]
    if c.get("limits") or c.get("limits") == {}:
        # An explicit empty map is meaningful (emitCpuLimits=false with no
        # other limit): the webhook removes the pod's limits.
        out["limits"] = c["limits"]
    return out


# --------------------------------------------------------------------------- #
# Direct write-back (server-side apply)                                       #
# --------------------------------------------------------------------------- #

def _argocd_tracking_metadata(live: dict) -> tuple[list[str], list[str]]:
    """Return `(annotation_keys, label_keys)` of ArgoCD tracking metadata on a
    live CR that direct write-back must remove.

    Rule (tracking metadata only — operator-set Argo CD options such as
    `sync-options` / `compare-options` are left alone):
      - the `argocd.argoproj.io/tracking-id` annotation (annotation tracking);
      - the `app.kubernetes.io/instance` label ONLY when a field manager
        whose name starts with `argocd` owns it (ArgoCD label tracking).
        The same label set by Helm, kustomize or a person is left alone —
        the tool cannot tell those apart from intent, managedFields can.

    Left in place, a tracking annotation/label makes ArgoCD treat the CR as
    belonging to the Application that used to render it, and auto-prune
    deletes it on the next sync.
    """
    anns = [k for k in sorted(live.get("annotations") or {})
            if k == ARGOCD_TRACKING_ID_ANNOTATION]
    labels: list[str] = []
    if ARGOCD_INSTANCE_LABEL in (live.get("labels") or {}):
        for mf in live.get("managed_fields") or []:
            if not str(mf.get("manager", "")).lower().startswith("argocd"):
                continue
            owned = (((mf.get("fieldsV1") or {}).get("f:metadata") or {})
                     .get("f:labels") or {})
            if f"f:{ARGOCD_INSTANCE_LABEL}" in owned:
                labels.append(ARGOCD_INSTANCE_LABEL)
                break
    return anns, labels


def _foreign_spec_managers(managed_fields) -> list[str]:
    """Field managers other than the tool that own anything under `spec`."""
    out = []
    for mf in managed_fields or []:
        manager = str(mf.get("manager", ""))
        if manager == FIELD_MANAGER:
            continue
        if "f:spec" in (mf.get("fieldsV1") or {}):
            out.append(manager)
    return sorted(set(out))


def _direct_apply_body(e: WebhookEntry, live: dict | None) -> dict:
    """Apply configuration for one CR: ONLY the fields the tool owns.

    Operator annotations/labels on the live object are deliberately not
    copied — under server-side apply they stay with their own manager, so
    nothing foreign is claimed (and with `force` nothing foreign is
    overwritten either).
    """
    live_anns = (live or {}).get("annotations") or {}
    annotations: dict[str, str] = {
        k: live_anns[k]
        for k in (LAST_CHANGED_ANNOTATION, PREVIOUS_RESOURCES_ANNOTATION)
        if k in live_anns
    }
    annotations.update(e.oom_annotations or {})
    annotations.update(e.hpa_annotations or {})
    _stamp_change_audit(
        annotations, e.containers,
        [{"name": n, **v} for n, v in ((live or {}).get("containers") or {}).items()],
        existed=live is not None,
    )
    spec: dict = {
        "selector": {"matchLabels": {k: str(v) for k, v in e.selector_labels.items()}},
        "containers": [_ordered_container(c) for c in e.containers],
    }
    if e.hpa:
        spec["hpa"] = e.hpa
    labels = {MANAGED_BY_LABEL: MANAGED_BY_VALUE}
    live_owner = ((live or {}).get("labels") or {}).get(OWNER_LABEL)
    if e.owner:
        labels[OWNER_LABEL] = e.owner
    elif live_owner:
        # Identity unknown: server-side apply would drop a label the body omits.
        labels[OWNER_LABEL] = live_owner
    return {
        "apiVersion": CR_API_VERSION,
        "kind": CR_KIND,
        "metadata": {
            "name": e.cr_name,
            "namespace": e.namespace,
            "labels": labels,
            "annotations": annotations,
        },
        "spec": spec,
    }


def _direct_unchanged(body: dict, live: dict | None, check_owner: bool = True) -> bool:
    """True when applying `body` would not change the live CR.

    With `check_owner=False` the owner label is not compared: True then means the
    only thing an apply would change is that label (owner stamping / adoption).
    """
    if live is None:
        return False
    live_containers = live.get("containers") or {}
    if _containers_index(body["spec"]["containers"]) != _containers_index(
            [{"name": n, **v} for n, v in live_containers.items()]):
        return False
    # An explicit empty `limits` differs from an absent one at admission.
    if {c["name"] for c in body["spec"]["containers"] if "limits" in c} != {
            n for n, v in live_containers.items() if "limits" in v}:
        return False
    if body["spec"]["selector"]["matchLabels"] != (live.get("selector") or {}):
        return False
    # A live `spec.hpa` the new state drops still needs an apply (SSA removes it).
    if (body["spec"].get("hpa") or {}) != (live.get("hpa") or {}):
        return False
    live_anns = live.get("annotations") or {}
    want = body["metadata"]["annotations"]
    if any(live_anns.get(k) != v for k, v in want.items()):
        return False
    # A tool-owned OOM annotation the new state drops (e.g. oomFloorReset)
    # still needs an apply so server-side apply removes it.
    if any((_is_oom_annotation(k) or k.startswith(OOM_INVESTIGATION_PREFIX)
            or k == _hpa.HPA_ANCHOR_ANNOTATION) and k not in want
           for k in live_anns):
        return False
    # Every label the tool owns (marker, and the release owner once known) must
    # already be on the live CR: a pre-0.3.2 CR is re-applied once to get stamped.
    live_labels = live.get("labels") or {}
    if any(live_labels.get(k) != v for k, v in body["metadata"]["labels"].items()
           if check_owner or k != OWNER_LABEL):
        return False
    anns, labels = _argocd_tracking_metadata(live)
    return not anns and not labels


def _ssa_apply(custom_objects_api, namespace: str, name: str, body: dict) -> dict:
    """Server-side apply one ResourceOverride.

    The generated client hard-codes `merge-patch+json` for custom objects,
    so the apply goes through `call_api` with the apply content type. `force`
    only re-acquires fields present in `body`, which holds tool-owned fields
    exclusively.
    """
    return custom_objects_api.api_client.call_api(
        "/apis/{group}/{version}/namespaces/{namespace}/{plural}/{name}", "PATCH",
        {"group": CR_GROUP, "version": CR_VERSION, "namespace": namespace,
         "plural": CR_PLURAL, "name": name},
        [("fieldManager", FIELD_MANAGER), ("force", "true")],
        {"Accept": "application/json", "Content-Type": "application/apply-patch+yaml"},
        body=body,
        response_type="object",
        auth_settings=["BearerToken"],
        _return_http_data_only=True,
    )


def _resource_change_summary(old: dict[str, dict], new: dict[str, dict]) -> str:
    """`app: requests.cpu 100m→200m, limits.memory 256Mi→512Mi; side: added`."""
    parts: list[str] = []
    for name in sorted(set(old) | set(new)):
        if name not in old:
            parts.append(f"{name}: added")
            continue
        if name not in new:
            parts.append(f"{name}: removed")
            continue
        diffs = []
        for section in ("requests", "limits"):
            o, n = old[name].get(section) or {}, new[name].get(section) or {}
            for key in ("cpu", "memory"):
                if o.get(key) != n.get(key):
                    diffs.append(f"{section}.{key} {o.get(key, '—')}→{n.get(key, '—')}")
        if diffs:
            parts.append(f"{name}: " + ", ".join(diffs))
    return "; ".join(parts) or "no resource change"


def _emit_change_event(core_v1_api, namespace: str, name: str, uid: str,
                       resource_version: str, message: str) -> None:
    """Record a `ResourcesUpdated` Event on the CR. Best effort — a failed
    Event never fails the sync (the CR annotations hold the same facts)."""
    if core_v1_api is None:
        return
    ts = _rfc3339(_utcnow())
    body = {
        "metadata": {"generateName": f"{name}.", "namespace": namespace},
        "involvedObject": {
            "apiVersion": CR_API_VERSION, "kind": CR_KIND, "name": name,
            "namespace": namespace, "uid": uid, "resourceVersion": resource_version,
        },
        "reason": "ResourcesUpdated",
        "message": message[:1024],
        "type": "Normal",
        "source": {"component": FIELD_MANAGER},
        "reportingComponent": FIELD_MANAGER,
        "reportingInstance": "sync",
        "firstTimestamp": ts,
        "lastTimestamp": ts,
        "count": 1,
    }
    try:
        core_v1_api.create_namespaced_event(namespace, body=body)
    except Exception as exc:  # noqa: BLE001 — audit Event is best effort
        _log.warning("[direct] could not record Event for %s/%s: %s", namespace, name, exc)


def _apply_direct(
    entries: list[WebhookEntry],
    *,
    state_lookup: dict[tuple[str, str], dict],
    global_dry_run: bool,
    custom_objects_api,
    core_v1_api,
    prune_scope: PruneScope | None = None,
    adopt_foreign: bool = False,
    owner: str = "",
    adopt_owners: "tuple[str, ...] | list[str]" = (),
) -> list[tuple[str, list[str]]] | None:
    """Server-side apply every entry and delete tool-owned CRs no longer wanted.

    A CR whose `spec` another field manager owns (still under an Argo CD
    Application, hand-applied) is skipped for apply and deletion with an
    error unless `adopt_foreign` — a forced apply would silently take it over.

    Orphan scope mirrors gitops pruning: a CR labelled
    `app.kubernetes.io/managed-by=kube-resource-updater` that no entry of this
    sync renders is deleted — a namespace that stopped opting in, a workload
    that went away. Nothing is pruned when the sync produced no entries at all
    (gitops never commits in that case either), when the listing fails, or
    for a per-workload dryRun entry. CRs without the label are never listed.

    With an `owner` (the release identity) only CRs carrying that owner label
    are this release's: another release's CRs are never pruned or overwritten.
    A CR written by <= 0.3.1 has no owner label; it is adopted only inside the
    namespaces this release selects (see `_prune_orphan_crs`).
    """
    from kubernetes.client.rest import ApiException

    applied: list[WebhookEntry] = []
    unchanged = 0
    failed = 0
    conflicts = 0
    adopt = set(adopt_owners)
    # CRs that only got (or would get) the owner label: no resource change, no Event.
    stamped: list[tuple[str, str]] = []
    unreadable = (prune_scope.unreadable_namespaces if prune_scope else set())
    for ns in sorted({e.namespace for e in entries} & unreadable):
        _log.warning("[direct] live ResourceOverrides in %s could not be read — skipping "
                     "apply and orphan deletion there this sync (no baseline to compare "
                     "against)", ns)
    for e in entries:
        if e.namespace in unreadable:
            continue
        live = state_lookup.get((e.namespace, e.cr_name))
        foreign = _foreign_spec_managers((live or {}).get("managed_fields"))
        if foreign and not adopt_foreign:
            failed += 1
            _log.error(
                "[direct] ResourceOverride %s/%s: spec is owned by %s, not by %s — skipped. "
                "Remove it from the Application / tool that manages it, or set "
                "config.direct.adoptForeignCRs=true for one migration sync to take it over.",
                e.namespace, e.cr_name, ", ".join(foreign), FIELD_MANAGER)
            continue
        live_owner = ((live or {}).get("labels") or {}).get(OWNER_LABEL)
        if owner and live_owner and live_owner != owner and live_owner not in adopt:
            failed += 1
            conflicts += 1
            note_owner_conflict(e.namespace, e.cr_name)
            _log.error(
                "[direct] ResourceOverride %s/%s carries owner %s, not %s — skipped (the sync "
                "exits non-zero). Either two releases select this namespace (give each a "
                "disjoint selection), or this release was renamed or moved: set config.owner to "
                "the owner its CRs already carry, or list that owner in config.adoptOwners.",
                e.namespace, e.cr_name, live_owner, owner)
            continue
        if e.carried_reason:
            # A placeholder (held, no data, build error): nothing is applied or deleted,
            # whether or not this is a dry run, so it is never a "would apply".
            _log.info("%s[direct] ResourceOverride %s/%s not applied — %s; the committed CR is "
                      "left as it is", "[DRY RUN] " if global_dry_run else "",
                      e.namespace, e.cr_name, e.carried_reason)
            continue
        body = _direct_apply_body(e, live)
        if _direct_unchanged(body, live):
            unchanged += 1
            continue
        label_only = live is not None and _direct_unchanged(body, live, check_owner=False)
        old_idx = _containers_index(
            [{"name": n, **v} for n, v in ((live or {}).get("containers") or {}).items()])
        new_idx = _containers_index(body["spec"]["containers"])
        summary = _resource_change_summary(old_idx, new_idx) if live else "created"
        if e.dry_run or global_dry_run:
            _log.info("[DRY RUN] would apply ResourceOverride %s/%s (%s)",
                      e.namespace, e.cr_name, summary)
            continue
        try:
            result = _ssa_apply(custom_objects_api, e.namespace, e.cr_name, body) or {}
            # A field another manager co-owns survives an apply that omits it
            # (e.g. `limits.cpu` written by ArgoCD before the switch to direct
            # mode). Replace the list wholesale when the result disagrees.
            got = _containers_index(((result.get("spec") or {}).get("containers")) or [])
            if got and got != new_idx:
                custom_objects_api.patch_namespaced_custom_object(
                    CR_GROUP, CR_VERSION, e.namespace, CR_PLURAL, e.cr_name,
                    body={"spec": {"containers": body["spec"]["containers"]}},
                    field_manager=FIELD_MANAGER,
                )
            strip_anns, strip_labels = _argocd_tracking_metadata(live or {})
            if strip_anns or strip_labels:
                meta: dict = {}
                if strip_anns:
                    meta["annotations"] = {k: None for k in strip_anns}
                if strip_labels:
                    meta["labels"] = {k: None for k in strip_labels}
                custom_objects_api.patch_namespaced_custom_object(
                    CR_GROUP, CR_VERSION, e.namespace, CR_PLURAL, e.cr_name,
                    body={"metadata": meta}, field_manager=FIELD_MANAGER,
                )
                _log.info("[direct] %s/%s: removed ArgoCD tracking metadata %s",
                          e.namespace, e.cr_name, ", ".join(strip_anns + strip_labels))
        except ApiException as exc:
            failed += 1
            _log.error("[direct] apply of ResourceOverride %s/%s failed: %s",
                       e.namespace, e.cr_name, exc)
            continue
        if label_only:
            # Only the owner label changed (stamping a 0.3.1 CR, adopting an old
            # identity): not a change to resources, so no Event.
            stamped.append((e.namespace, e.cr_name))
            unchanged += 1
            continue
        meta = result.get("metadata") or {}
        _emit_change_event(core_v1_api, e.namespace, e.cr_name,
                           meta.get("uid") or (live or {}).get("uid", ""),
                           meta.get("resourceVersion", ""), summary)
        _log.info("[direct] applied ResourceOverride %s/%s (%s)",
                  e.namespace, e.cr_name, summary)
        applied.append(e)

    deleted = _prune_orphan_crs(entries, global_dry_run=global_dry_run,
                                custom_objects_api=custom_objects_api,
                                prune_scope=prune_scope, adopt_foreign=adopt_foreign,
                                owner=owner, adopt_owners=adopt, stamped=stamped)
    if stamped:
        _log.info("[direct] stamped the owner label %s on %d ResourceOverride(s) (label only: no "
                  "resource change, no Event)", owner, len(stamped))
    _log.info("[direct] %d applied, %d unchanged, %d failed, %d orphan(s) deleted",
              len(applied), unchanged, failed, len(deleted))
    _runstats.note_apply_results(applied=len(applied), unchanged=unchanged, failed=failed,
                                 deleted=len(deleted), owner_conflicts=conflicts)
    if not applied and not deleted:
        return None
    namespaces = sorted({e.namespace for e in applied} | {ns for ns, _ in deleted})
    return [(f"apiserver ({len(applied)} applied, {len(deleted)} deleted)", namespaces)]


def _prune_orphan_crs(
    entries: list[WebhookEntry],
    *,
    global_dry_run: bool,
    custom_objects_api,
    prune_scope: PruneScope | None = None,
    adopt_foreign: bool = False,
    owner: str = "",
    adopt_owners: "set[str] | tuple[str, ...] | list[str]" = (),
    stamped: "list[tuple[str, str]] | None" = None,
) -> list[tuple[str, str]]:
    """Delete tool-labelled CRs whose workload is gone.

    Kept: every entry of this sync plus every workload in `prune_scope.keep`
    (discovered, even without an entry). Nothing is deleted in a blocked
    namespace. Without a scope only the entries are kept (unit callers).

    Ownership (`owner` = this release's identity):
      - a CR carrying this owner is ours;
      - a CR carrying another owner belongs to another release and is never
        touched, except an owner listed in `adopt_owners`, adopted inside the
        selected namespaces (`prune_scope.selected_namespaces` plus the namespaces
        of this sync's entries) like a legacy CR;
      - a CR with no owner label was written by <= 0.3.1: adopted inside the
        selected namespaces, left alone (and reported) anywhere else.
    An adopted CR that is kept but has no entry this sync (held, no data) gets the
    owner by a label-only patch: no spec change, no Event.
    With no `owner` (release identity unknown) only ownerless CRs inside the selected
    namespaces are ever deleted, and no owner label is added, changed or removed.
    """
    from kubernetes.client.rest import ApiException

    if not entries:
        return []
    keep = {(e.namespace, e.cr_name) for e in entries}
    entry_keys = set(keep)
    blocked: set[str] = set()
    selected = {e.namespace for e in entries}
    if prune_scope is not None:
        keep |= prune_scope.keep
        blocked = prune_scope.blocked_namespaces | prune_scope.unreadable_namespaces
        selected |= prune_scope.selected_namespaces
    adopt = set(adopt_owners)
    not_ours = 0
    own_stamps: list[tuple[str, str]] = []
    try:
        listing = custom_objects_api.list_cluster_custom_object(
            CR_GROUP, CR_VERSION, CR_PLURAL,
            label_selector=f"{MANAGED_BY_LABEL}={MANAGED_BY_VALUE}",
        )
    except ApiException as exc:
        _log.warning("[direct] could not list tool-owned ResourceOverrides (%s) — "
                     "orphan cleanup skipped this sync", exc)
        return []
    deleted: list[tuple[str, str]] = []
    for item in (listing or {}).get("items") or []:
        meta = item.get("metadata") or {}
        ns, name = meta.get("namespace"), meta.get("name")
        if not ns or not name:
            continue
        if (meta.get("labels") or {}).get(MANAGED_BY_LABEL) != MANAGED_BY_VALUE:
            continue  # defence in depth against a selector-ignoring API
        item_owner = (meta.get("labels") or {}).get(OWNER_LABEL)
        if owner:
            if item_owner and item_owner != owner and not (item_owner in adopt and ns in selected):
                continue  # another release's CR (or an adoptable owner outside the selection)
            if not item_owner and ns not in selected:
                if (ns, name) not in keep:
                    not_ours += 1
                continue  # written by <= 0.3.1, outside this release's selection
        elif item_owner or ns not in selected:
            # Identity unknown: a CR carrying an owner is never ours to delete, and an
            # ownerless one only inside the namespaces this release selects.
            continue
        if (ns, name) in keep:
            # Kept. An adopted CR without an entry gets the owner by a label-only patch.
            if (owner and item_owner != owner and (ns, name) not in entry_keys
                    and ns not in blocked
                    and (not _foreign_spec_managers(meta.get("managedFields")) or adopt_foreign)):
                if global_dry_run:
                    _log.info("[DRY RUN] would stamp the owner label on ResourceOverride %s/%s", ns, name)
                    continue
                try:
                    custom_objects_api.patch_namespaced_custom_object(
                        CR_GROUP, CR_VERSION, ns, CR_PLURAL, name,
                        body={"metadata": {"labels": {OWNER_LABEL: owner}}},
                        field_manager=FIELD_MANAGER)
                    own_stamps.append((ns, name))
                except ApiException as exc:
                    _log.error("[direct] could not stamp the owner label on ResourceOverride %s/%s: %s",
                               ns, name, exc)
            continue
        if ns in blocked:
            _log.info("[direct] keeping %s/%s: namespace had a discovery / query failure "
                      "this sync", ns, name)
            continue
        foreign = _foreign_spec_managers(meta.get("managedFields"))
        if foreign and not adopt_foreign:
            _log.error("[direct] not deleting orphan ResourceOverride %s/%s: its spec is "
                       "owned by %s", ns, name, ", ".join(foreign))
            continue
        if global_dry_run:
            _log.info("[DRY RUN] would delete orphan ResourceOverride %s/%s", ns, name)
            continue
        try:
            custom_objects_api.delete_namespaced_custom_object(
                CR_GROUP, CR_VERSION, ns, CR_PLURAL, name)
        except ApiException as exc:
            if getattr(exc, "status", None) != 404:
                _log.error("[direct] delete of orphan ResourceOverride %s/%s failed: %s",
                           ns, name, exc)
            continue
        _log.info("[direct] deleted orphan ResourceOverride %s/%s", ns, name)
        deleted.append((ns, name))
    if stamped is not None:
        stamped.extend(own_stamps)
    elif own_stamps:
        _log.info("[direct] stamped the owner label %s on %d ResourceOverride(s) (label only: no "
                  "resource change, no Event)", owner, len(own_stamps))
    if not_ours:
        _log.warning("[direct] %d legacy ResourceOverride(s) without an owner label outside the "
                     "selection are left alone — delete or relabel them (kubectl label "
                     "resourceoverride <name> -n <namespace> %s=<owner> --overwrite)",
                     not_ours, OWNER_LABEL)
    return deleted


# --------------------------------------------------------------------------- #
# Git commit / push / MR                                                       #
# --------------------------------------------------------------------------- #

def _commit_repo(
    repo_url: str,
    branch: str,
    path: str,
    entries: list[WebhookEntry],
    provider: GitProvider,
    git_author_name: str,
    git_author_email: str,
    mr_config: MrConfig | None = None,
    auto_rollout_by_namespace: "dict[str, bool] | None" = None,
    held_report: "list[HeldContainer] | None" = None,
    preserve_entries: "list[WebhookEntry] | None" = None,
    untouched_namespaces: "set[str] | None" = None,
) -> list[tuple[str, list[str]]]:
    """Clone the repo, bucket-split entries by per-workload `create_mr`, push.

    Files of `untouched_namespaces` are neither written nor pruned.

    `preserve_entries` (per-workload dryRun) are never written, but their
    committed docs are carried forward verbatim and their files are not
    pruned — rebuilding a namespace file without them would delete their CRs.

    Returns a list of (result_url, [namespace, ...]) — at most two entries:
    one for the direct push (when any entry has `create_mr=False`) and one
    for the MR (when any entry has `create_mr=True`). Empty list when nothing
    changed for either bucket.

    Bucketing details: the hierarchy helm < ns < workload is
    resolved per entry by the caller (`_build_entries`), so this function
    just trusts `entry.create_mr`. The two passes share a single clone and a
    single `_read_old_docs` snapshot — the second pass uses `git pull` to
    pick up the first pass's commit on the target branch before opening the
    MR branch, so the MR diff only shows the second bucket's changes.

    Orphan cleanup (files for namespaces that no longer have ANY entry) runs
    in the LAST pass that actually executes — direct-only or MR-only does it
    in its own pass, mixed runs do it in pass-2 (MR).

    `held_report` is sync-global rather than bucket-scoped: a workload held
    with no committed CR produces no entry, so there is no `create_mr` value
    to bucket it by. The MR description therefore reports every hold from
    this sync, not only the holds affecting the workloads in its own diff.
    """
    direct_entries = [e for e in entries if not e.create_mr]
    mr_entries = [e for e in entries if e.create_mr]

    # Per-workload createMr annotation can flip individual workloads to
    # MR-mode even when the helm-level `cfg.create_mr` is false. The
    # startup `Config.validate` only checks the helm-level toggle ×
    # token, so this combination escaped: helm false + token empty +
    # workload annotation `createMr=true`. The sync would clone the
    # repo, build the diff, and crash mid-flight with a 401 from the
    # GitLab MR-open call. Failing here — before any git I/O — gives
    # the operator a single clear error and preserves the same exit
    # code as the validate.yaml render-time check.
    if mr_entries and not provider.has_credentials():
        ns_list = sorted({e.namespace for e in mr_entries})
        wl_list = sorted({f"{e.namespace}/{e.cr_name}" for e in mr_entries})
        _log.error(
            "[mr] %d workload(s) annotated createMr=true but no git token is "
            "configured — the MR-open call would crash with 401 mid-sync. Affected: "
            "%s. Either configure git credentials in chart "
            "values, or remove the per-workload createMr=true annotations "
            "(workloads: %s) to fall back to direct push.",
            len(mr_entries),
            ", ".join(ns_list),
            ", ".join(wl_list[:5]) + (f", +{len(wl_list)-5} more" if len(wl_list) > 5 else ""),
        )
        return []

    auth_url = provider.auth_url(repo_url)
    results: list[tuple[str, list[str]]] = []

    with tempfile.TemporaryDirectory(prefix="aru-webhook-") as tmp:
        repo_dir = os.path.join(tmp, "repo")
        _run(["git", "clone", "--depth", "1", "--branch", branch, auth_url, repo_dir])

        # ONE read of the prior state, used by both passes. The same snapshot
        # also feeds the MR description and log deltas — those report against
        # the state before THIS sync started, regardless of bucket order.
        keep = list(preserve_entries or [])
        old_docs = _read_old_docs(repo_dir, entries + keep, path)

        _run(["git", "-C", repo_dir, "config", "user.name",  git_author_name])
        _run(["git", "-C", repo_dir, "config", "user.email", git_author_email])

        # ── Pass 1: direct push ────────────────────────────────────────
        # Writes the file with direct-bucket entries (new content) PLUS
        # carry-forward for any MR-bucket workloads in the same file
        # (so we don't accidentally drop them). Orphan cleanup deferred
        # to pass-2 unless pass-2 won't run.
        direct_pushed = False
        if direct_entries:
            changed = _write_namespace_files(
                repo_dir,
                entries=direct_entries,
                path=path,
                old_docs=old_docs,
                preserve_entries=mr_entries + keep,
            )
            deleted = _prune_orphan_files(repo_dir, entries + keep, path,
                                          untouched_namespaces=untouched_namespaces) if not mr_entries else []
            _log_entry_deltas(direct_entries, old_docs, path)

            if changed or deleted:
                if changed:
                    _run(["git", "-C", repo_dir, "add", "--", *changed])
                if deleted:
                    _run(["git", "-C", repo_dir, "rm", "--quiet", "--", *deleted])

                if _run(["git", "-C", repo_dir, "diff", "--cached", "--quiet"], allow_nonzero=True).returncode:
                    commit_msg = _commit_message(direct_entries, deleted)
                    _run(["git", "-C", repo_dir, "commit", "-m", commit_msg])
                    _push_with_rebase(repo_dir, branch)
                    direct_pushed = True
                    ns_list = sorted({e.namespace for e in direct_entries})
                    # Blank between the per-namespace trees and this
                    # commit-summary line (mirrors the MR path below).
                    _log.info("")
                    # `[push]` tag — was `[OK] webhook: ...`
                    # before; semantically `[OK]` belongs to per-namespace
                    # CR-file ACK, while this line reports the per-repo
                    # commit result. `[push]` mirrors `[mr]` on the
                    # MR-bucket path so the two outcomes look symmetric.
                    _log.info(
                        "[push] %d file(s), %d orphan(s) removed (%s@%s)",
                        len(changed), len(deleted), repo_url, branch,
                        extra={
                            "files_changed": len(changed),
                            "files_deleted": len(deleted),
                            "mode": "direct",
                            "namespaces": ns_list,
                            "repo_url": repo_url,
                            "branch": branch,
                        },
                    )
                    results.append((f"{repo_url}@{branch}", ns_list))
            else:
                _log.info("[OK] webhook: no direct-push CR changes for %s", repo_url)

        # ── Pass 2: MR branch ──────────────────────────────────────────
        # Forks from the up-to-date target branch (post-direct-push if pass 1
        # ran). Writes ALL entries — direct-bucket files now match what's on
        # main from pass 1 so they produce zero diff; MR-bucket files differ
        # and show up in the MR.
        if mr_entries:
            if direct_pushed:
                # Refresh our working copy so the MR branch forks from the
                # updated tip of `branch`, not the pre-push HEAD.
                _run(["git", "-C", repo_dir, "fetch", "origin", branch])
            work_branch = (mr_config.work_branch if mr_config else "") or "resource-updater/sync"
            _run(["git", "-C", repo_dir, "checkout", "-B", work_branch, f"origin/{branch}"])

            changed = _write_namespace_files(
                repo_dir,
                entries=entries,
                path=path,
                old_docs=old_docs,
                preserve_entries=keep,
            )
            deleted = _prune_orphan_files(repo_dir, entries + keep, path,
                                          untouched_namespaces=untouched_namespaces)
            _log_entry_deltas(mr_entries, old_docs, path)

            if changed or deleted:
                if changed:
                    _run(["git", "-C", repo_dir, "add", "--", *changed])
                if deleted:
                    _run(["git", "-C", repo_dir, "rm", "--quiet", "--", *deleted])

                if _run(["git", "-C", repo_dir, "diff", "--cached", "--quiet"], allow_nonzero=True).returncode:
                    commit_msg = _commit_message(mr_entries, deleted)
                    _run(["git", "-C", repo_dir, "commit", "-m", commit_msg])
                    # Force-push of the tool's own work branch: a rejection
                    # here is never a race (no rebase), only a permission or
                    # protection problem — surfaced the same clean way.
                    _push_with_rebase(repo_dir, work_branch, allow_rebase=False,
                                      extra_args=["--force", "--set-upstream"])

                    assignee_ids = provider.resolve_users(mr_config.assignees if mr_config else [])
                    reviewer_ids = provider.resolve_users(mr_config.reviewers if mr_config else [])
                    # Blank line between the per-namespace `[OK] ns:` tree
                    # blocks (last log call before this point) and the
                    # commit-summary lines ([mr] metadata + [OK] webhook:
                    # MR opened). Without this they ran into the last
                    # container tree line, hard to scan visually.
                    _log.info("")
                    if mr_config and (assignee_ids or reviewer_ids or mr_config.labels):
                        _log.info(
                            "[mr] metadata: assignees=%s reviewers=%s labels=%s squash=%s",
                            mr_config.assignees or "—",
                            mr_config.reviewers or "—",
                            mr_config.labels or "—",
                            mr_config.squash,
                            extra={
                                "assignees": mr_config.assignees,
                                "reviewers": mr_config.reviewers,
                                "labels": mr_config.labels,
                                "squash": mr_config.squash,
                            },
                        )
                    with _runstats.git_op(op="mr") as _mr_obs:
                        mr_url = _mr_obs.result(provider.open_or_update_pr(
                            source_branch=work_branch,
                            target_branch=branch,
                            title=_mr_title(mr_entries),
                            description=_mr_description(mr_entries, old_docs, path,
                                                         auto_rollout_by_namespace=auto_rollout_by_namespace,
                                                         held_report=held_report),
                            assignees=assignee_ids,
                            reviewers=reviewer_ids,
                            labels=(mr_config.labels if mr_config else None),
                            squash=(mr_config.squash if mr_config else False),
                            remove_source_branch=(mr_config.remove_source_branch if mr_config else True),
                            project_path=_project_path_from_url(repo_url),
                        ))
                    ns_list = sorted({e.namespace for e in mr_entries})
                    # `[mr] opened` — was `[OK] webhook: MR
                    # opened ...` before. `[OK]` is reserved for per-ns CR
                    # file ACK; this line is the per-repo MR result and
                    # belongs to the same `[mr]` family as the metadata
                    # line emitted just above.
                    _log.info("[mr] opened %s (branch %s → %s)",
                              mr_url, work_branch, branch,
                              extra={
                                  "mr_url": mr_url,
                                  "source_branch": work_branch,
                                  "target_branch": branch,
                                  "namespaces": ns_list,
                                  "mode": "mr",
                              })
                    results.append((mr_url, ns_list))
            else:
                _log.info("[OK] webhook: no MR CR changes for %s", repo_url)

        if not results:
            _log.info("[OK] webhook: no CR changes for %s", repo_url)

    return results


def _read_old_docs(repo_dir: str, entries: list[WebhookEntry], path: str) -> dict[str, dict]:
    """Parse the previously committed multi-doc CR file for each Namespace.

    Returns: relpath → list of CR dicts (one per workload). Each file holds many
    YAML documents; we index by relpath so callers can look up the file content
    by `_cr_relpath(entry, path)` and then extract the workload they care about
    by `metadata.name`.
    """
    out: dict[str, dict] = {}
    yaml = YAML()
    # Mirror the renderer's preserve_quotes so values round-trip with the
    # same quoting they were emitted with. Without this, selector label
    # values like `"yes"` get loaded as plain str, and the preserve-only
    # re-emit path in _render_namespace_file drops the quotes — producing
    # a spurious diff against the file _render_cr_doc just wrote in pass-1.
    yaml.preserve_quotes = True
    seen: set[str] = set()
    for e in entries:
        rel = _cr_relpath(e, path)
        if rel in seen:
            continue
        seen.add(rel)
        abs_path = os.path.join(repo_dir, rel)
        if not os.path.exists(abs_path):
            continue
        try:
            with open(abs_path, encoding="utf-8") as fh:
                docs = list(yaml.load_all(fh))
            by_cr_name = {}
            for d in docs:
                if isinstance(d, dict) and (d.get("metadata") or {}).get("name"):
                    by_cr_name[d["metadata"]["name"]] = d
            out[rel] = by_cr_name
        except (YAMLError, OSError) as exc:
            # Malformed YAML in the gitops repo OR disappearing file between
            # exists() and open(). Skip this file's prev_doc — the new write
            # will overwrite it from a clean state. Wider exceptions
            # (AttributeError on an unexpected doc shape, etc) indicate a
            # bug; let them surface.
            _log.warning("[webhook] could not read prior CR file %s: %s", rel, exc)
            continue
    return out


def _write_namespace_files(
    repo_dir: str,
    entries: list[WebhookEntry],
    path: str,
    old_docs: dict[str, dict] | None = None,
    preserve_entries: list[WebhookEntry] | None = None,
) -> list[str]:
    """Write one multi-doc YAML file per Namespace and return changed relpaths.

    Files whose content matches what was already on disk are not re-written, so
    `git add` only stages real changes.

    `old_docs` (relpath → {cr_name: prev_doc_dict}) feeds prior CR documents
    into the renderer so annotations like `oom-boost-history` survive across
    syncs.

    `preserve_entries` is the bucket-split companion: workloads whose CR
    document should be re-emitted from `old_docs` as-is (instead of from a
    fresh entry). The caller passes here the OTHER bucket's entries during
    each pass so the file on disk retains them while the current bucket
    writes its new content. Without this, pass-1 would write a file
    containing only its bucket's workloads and ArgoCD would prune the rest.
    """
    by_ns: dict[tuple[str, str], list[WebhookEntry]] = defaultdict(list)
    for e in entries:
        by_ns[(e.namespace, _cr_relpath(e, path))].append(e)

    # Group preserve entries by the same (ns, relpath) key so they can be
    # passed alongside the new entries for the matching file. Preserve entries
    # whose file ALSO has new entries get bundled; preserve entries whose file
    # has no new entries this pass need their own file write below.
    preserve_by_ns: dict[tuple[str, str], list[WebhookEntry]] = defaultdict(list)
    for e in preserve_entries or ():
        preserve_by_ns[(e.namespace, _cr_relpath(e, path))].append(e)

    old_docs = old_docs or {}
    changed: list[str] = []
    seen_files: set[tuple[str, str]] = set()

    for key, ns_entries in by_ns.items():
        _ns, rel = key
        seen_files.add(key)
        preserve_names = {e.cr_name for e in preserve_by_ns.get(key, [])}
        abs_path = os.path.join(repo_dir, rel)
        os.makedirs(os.path.dirname(abs_path), exist_ok=True)
        new_content = _render_namespace_file(
            ns_entries,
            prev_docs=old_docs.get(rel),
            preserve_cr_names=preserve_names,
        )

        old_content = ""
        if os.path.exists(abs_path):
            with open(abs_path, encoding="utf-8") as fh:
                old_content = fh.read()
        if new_content == old_content:
            continue
        with open(abs_path, "w", encoding="utf-8") as fh:
            fh.write(new_content)
        changed.append(rel)

    # Files with ONLY preserve entries this pass (no new content for this
    # namespace's file). Re-emit the prev_doc so the file retains the
    # workloads from the other bucket. Critical for namespaces where pass-1
    # has zero new content but pass-2 will land changes — the file must not
    # be deleted (orphan cleanup runs separately and would skip it because
    # it's a known namespace).
    for key, ns_preserve in preserve_by_ns.items():
        if key in seen_files:
            continue
        _ns, rel = key
        preserve_names = {e.cr_name for e in ns_preserve}
        abs_path = os.path.join(repo_dir, rel)
        if not os.path.exists(abs_path):
            # No prior file → no preserve possible. Skip; the other bucket
            # will create the file in its own pass.
            continue
        new_content = _render_namespace_file(
            [],
            prev_docs=old_docs.get(rel),
            preserve_cr_names=preserve_names,
        )
        with open(abs_path, encoding="utf-8") as fh:
            old_content = fh.read()
        if new_content != old_content:
            with open(abs_path, "w", encoding="utf-8") as fh:
                fh.write(new_content)
            changed.append(rel)

    return changed


def _prune_orphan_files(repo_dir: str, entries: list[WebhookEntry], path: str,
                        untouched_namespaces: "set[str] | None" = None,
                        owner: str = "") -> list[str]:
    """Delete any tool-managed CR file the current run did not write to.

    Two scenarios this covers:

    1. Namespace stopped opting in. Its file lingers in git with stale CRs;
       deleting it during the next sync MR keeps the gitops repo in lock-step
       with cluster intent.
    2. Pre-refactor file names. The previous layouts wrote per-Application
       (`<app-name>.resource-override.yaml`) or per-workload
       (`<ns>/<workload>.yaml`) — anything that isn't `<ns>.resource-override.yaml`
       for a currently-opted-in namespace gets pruned.

    A file is considered tool-managed when its first document has
    `metadata.labels[app.kubernetes.io/managed-by] == kube-resource-updater`.
    Static manifests at the path root (e.g. dockerhub-pull-secret.yaml) are
    skipped because they don't carry that label.

    A file whose CRs carry another owner label (`kube-resource-updater.io/owner`) is
    never pruned, and with no release identity of our own no owner-labelled file is.
    Files without an owner label (written by <= 0.3.1) are pruned as before. This only
    protects against pruning: two releases that write the same namespace file overwrite
    each other, so each release needs its own `crWriteback.path`.
    """
    if not path:
        return []
    owner = owner or next((e.owner for e in entries if e.owner), "")
    base = os.path.join(repo_dir, path)
    if not os.path.isdir(base):
        return []

    expected_files: set[str] = {_cr_relpath(e, path) for e in entries}
    untouched = set(untouched_namespaces or ())
    expected_files |= {f"{path}/{ns}{CR_FILE_SUFFIX}" for ns in untouched}
    yaml = YAML()
    pruned: list[str] = []

    def _is_tool_owned(abs_path: str) -> bool:
        try:
            with open(abs_path, encoding="utf-8") as fh:
                docs = list(yaml.load_all(fh))
        except (YAMLError, OSError):
            # Unparseable or vanished mid-walk — definitely don't claim ownership.
            return False
        for d in docs:
            if not isinstance(d, dict):
                continue
            md = d.get("metadata") or {}
            labels = md.get("labels") or {}
            if labels.get("app.kubernetes.io/managed-by") == "kube-resource-updater":
                file_owner = labels.get(OWNER_LABEL)
                # No owner on the file (<= 0.3.1): pruned as before. With an owner
                # label it must be ours; with no identity of our own, never.
                return not file_owner or file_owner == owner
        return False

    # Walk both the path root (current + per-Application legacy) and any
    # per-namespace subfolders (older legacy layout).
    for entry in sorted(os.listdir(base)):
        full = os.path.join(base, entry)
        if os.path.isdir(full):
            if entry in untouched:
                continue  # legacy per-namespace folder of an untouched namespace
            for fname in sorted(os.listdir(full)):
                if not fname.endswith(".yaml"):
                    continue
                abs_path = os.path.join(full, fname)
                if not _is_tool_owned(abs_path):
                    continue
                pruned.append(os.path.join(path, entry, fname))
            continue
        if not entry.endswith(CR_FILE_SUFFIX):
            continue
        rel = os.path.join(path, entry)
        if rel in expected_files:
            continue
        if _is_tool_owned(full):
            pruned.append(rel)
    return pruned


def _commit_message(entries: list[WebhookEntry], deleted_paths: list[str]) -> str:
    """One-line subject + summary of what changed."""
    n_ns = len({e.namespace for e in entries})
    n_workloads = len(entries)
    subject = f"chore(resources): update {n_workloads} ResourceOverride(s) across {n_ns} namespace(s)"
    lines = [subject, ""]
    if deleted_paths:
        lines.append(f"Pruned {len(deleted_paths)} orphan file(s) from previous layouts /"
                     " namespaces that no longer opt in.")
        lines.append("")
    lines.append("Generated by kube-resource-updater (webhook write-back mode).")
    return "\n".join(lines)


def _mr_title(entries: list[WebhookEntry]) -> str:
    n_ns = len({e.namespace for e in entries})
    n_workloads = len(entries)
    return f"chore(resources): update {n_workloads} ResourceOverride(s) across {n_ns} namespace(s)"


def _mr_description(
    entries: list[WebhookEntry],
    old_docs: dict[str, dict],
    path: str,
    auto_rollout_by_namespace: "dict[str, bool] | None" = None,
    held_report: "list[HeldContainer] | None" = None,
) -> str:
    """Markdown summary: per-container row with CPU/mem requests and limits,
    each annotated with `(+/-N%)` deltas vs the previously committed CR.

    When a sample-quality gate held workloads back this sync, they get their
    own table. Without it the reviewer sees a diff that is silent about the
    workloads whose values did NOT move, and cannot tell "nothing changed
    because usage is stable" apart from "nothing changed because the tool
    refused to trust the data".
    """
    rows: list[str] = []
    files: list[str] = []
    seen_files: set[str] = set()
    for e in sorted(entries, key=lambda x: (x.namespace, x.cr_name)):
        rel = _cr_relpath(e, path)
        if rel not in seen_files:
            files.append(f"`{rel}`")
            seen_files.add(rel)
        old_for_file = old_docs.get(rel) or {}
        old_doc = old_for_file.get(e.cr_name) if isinstance(old_for_file, dict) else None
        old_containers = _old_containers_by_name(old_doc or {})
        for c in e.containers:
            old = old_containers.get(c["name"], {})
            old_req = (old.get("requests") or {})
            old_lim = (old.get("limits") or {})
            new_cpu_req = (c.get("requests") or {}).get("cpu")
            new_mem_req = (c.get("requests") or {}).get("memory")
            new_cpu_lim = (c.get("limits") or {}).get("cpu")
            new_mem_lim = (c.get("limits") or {}).get("memory")
            cpu_req = _fmt_delta_cpu(new_cpu_req, old_req.get("cpu"), emoji=True) if new_cpu_req else "n/a"
            mem_req = _fmt_delta_mem(new_mem_req, old_req.get("memory"), emoji=True) if new_mem_req else "n/a"
            cpu_lim = _fmt_delta_cpu(new_cpu_lim, old_lim.get("cpu"), emoji=True) if new_cpu_lim else "n/a"
            mem_lim = _fmt_delta_mem(new_mem_lim, old_lim.get("memory"), emoji=True) if new_mem_lim else "n/a"
            rows.append(
                f"| `{e.namespace}` | `{e.cr_name}` "
                f"| `{c['name']}` | {cpu_req} | {mem_req} | {cpu_lim} | {mem_lim} |"
            )

    files_str = "\n".join(f"- {f}" for f in files)

    # Footer: group namespaces by their effective autoRollout state.
    # `auto_rollout_by_namespace` is computed at sync time by `cmd_sync`
    # using `is_auto_rollout_enabled(False, ns_annotations, {})` — workload-
    # level annotation overrides are not reflected (would require per-entry
    # resolution); the namespace-level signal is the common case and matches
    # how operators usually configure rollout. Per-workload annotation
    # overrides still take effect at admission time; the footer just
    # summarises the most operator-visible level.
    namespaces_in_mr = sorted({e.namespace for e in entries})
    auto_rollout = auto_rollout_by_namespace or {}
    rolling = [ns for ns in namespaces_in_mr if auto_rollout.get(ns, False)]
    static = [ns for ns in namespaces_in_mr if not auto_rollout.get(ns, False)]

    footer_parts: list[str] = [
        "These CRs are read by the `kube-resource-updater-webhook` admission webhook.",
        "",
    ]
    if rolling:
        rolling_str = ", ".join(f"`{ns}`" for ns in rolling)
        footer_parts.append(
            f"- {rolling_str} — **autoRollout enabled**: changes take effect "
            f"within ~30s of merge (webhook stamps `restartedAt` on the "
            f"PodTemplate; kubelet rolls pods respecting `maxUnavailable` / "
            f"PDB)."
        )
    if static:
        static_str = ", ".join(f"`{ns}`" for ns in static)
        footer_parts.append(
            f"- {static_str} — changes take effect on the next pod admission "
            f"(deploy / restart / scale event). To enable automatic rollout, "
            f"annotate the namespace with "
            f"`kube-resource-updater.autoRollout: \"true\"`."
        )

    held_section = ""
    if held_report:
        held_rows = "\n".join(
            f"| `{h.namespace}` | `{h.workload}` | `{h.container}` | {h.reason} |"
            for h in sorted(held_report,
                            key=lambda x: (x.namespace, x.workload, x.container))
        )
        held_section = (
            "## Held back\n\n"
            "These containers were **not** recomputed this sync — the samples in "
            "the window did not describe the workload doing its job. Values "
            "already committed to their `ResourceOverride` are kept unchanged "
            "(containers with no committed CR yet are omitted entirely, so their "
            "pods keep the resources in the workload spec).\n\n"
            "| Namespace | Workload | Container | Reason |\n"
            "|---|---|---|---|\n"
            f"{held_rows}\n\n"
            "Fix the workload, or set "
            "`kube-resource-updater.healthGateEnabled: \"false\"` on it to size "
            "from the current window anyway.\n\n"
        )

    footer = "\n".join(footer_parts)
    hpa_section = _hpa_mr_section(entries)
    body = (
        "## ResourceOverride CRs\n\n"
        "| Namespace | Workload | Container | CPU req | Mem req | CPU limit | Mem limit |\n"
        "|---|---|---|---|---|---|---|\n"
        + "\n".join(rows) + "\n\n"
        f"**Modified files:**\n{files_str}\n\n"
        f"{hpa_section}"
        f"{held_section}"
        f"{footer}\n\n"
        "---\n*Auto-generated by **kube-resource-updater** (webhook write-back mode).*\n"
    )
    return _truncate_mr_description(body)


def _hpa_mr_section(entries: list[WebhookEntry]) -> str:
    """The MR's "HPA targets" section: per autoscaler metric the old and new
    target, the request change and the scale-point math. Empty when no entry
    has an autoscaler decision to show.

    Row cells start without a backtick on purpose: `_count_container_rows`
    counts lines starting with "| `" as container rows.
    """
    rows: list[str] = []
    notes: list[str] = []
    needs_manual = False
    for e in sorted(entries, key=lambda x: (x.namespace, x.cr_name)):
        for mp in e.hpa_report:
            if mp.branch in ("unusable", "skipped"):
                continue
            q = lambda v: _hpa._fmt_qty(mp.resource, v)  # noqa: E731
            if not mp.needs_autoscaler_change:
                applied = "no change to the autoscaler"
            elif e.hpa_webhook:
                applied = "at admission (webhook)"
            else:
                applied = f"NOT applied: set the target to {mp.new_target}% by hand"
                needs_manual = True
            rows.append(
                f"| {e.namespace} | {e.cr_name} | {mp.autoscaler_kind}/{mp.autoscaler_name} "
                f"| {mp.resource}{f' ({mp.container})' if mp.container else ''} "
                f"| {q(mp.old_request)} -> {q(mp.new_request)} "
                f"| {mp.old_target}% -> {mp.new_target}% "
                f"| {q(round(mp.old_scale_point, 1))} -> {q(round(mp.new_scale_point, 1))} "
                f"| {applied} |"
            )
            notes.append(f"- {e.namespace}/{e.cr_name} {mp.autoscaler_kind}/{mp.autoscaler_name} "
                         f"{mp.resource}: {mp.detail}")
    if not rows:
        return ""
    intro = (
        "A workload below is scaled by an autoscaler on a `Utilization` target, which is a "
        "percentage of the pod's request: the scale point is `request x target`. The "
        "targets are recomputed so the scale point stays where it was.\n\n"
    )
    if needs_manual:
        intro += (
            "**Some targets are NOT applied automatically** (`webhook.hpa.enabled` is false): "
            "until the autoscaler's target is changed to the value below, the workload scales "
            "out earlier (or later) than before this change.\n\n"
        )
    else:
        intro += ("The webhook applies the targets to the autoscaler at admission "
                  "(`webhook.hpa.enabled`).\n\n")
    return (
        "## HPA targets\n\n" + intro
        + "| Namespace | Workload | Autoscaler | Metric | Request | Target | Scale point | Applied |\n"
        "|---|---|---|---|---|---|---|---|\n"
        + "\n".join(rows) + "\n\n"
        + "\n".join(notes) + "\n\n"
    )


def _truncate_mr_description(body: str, cap_bytes: int = _MR_DESCRIPTION_CAP_BYTES) -> str:
    """Cap MR descriptions below the provider's hard byte limit.

    GitLab API returns 422 mid-sync when a description exceeds 1 MiB — the
    commit has already been pushed, but `requests.post(/merge_requests)`
    rejects. The operator sees a half-done sync and the workload owner
    never gets a review hand-off. We measure in BYTES (UTF-8 encoded), not
    `len()` characters: a description full of `→` arrows or non-ASCII
    namespace names can balloon past the cap while `len()` looks safe.

    Since 1.22.11: when truncation triggers, the footer reports
    how many container rows were dropped so the operator opening the MR
    doesn't assume the visible set is complete. Row counting is purely
    textual: lines starting with `| \\`` followed by enough `|` to be a
    container-row in the standard 7-column table layout that
    `_mr_description` emits.
    """
    encoded = body.encode("utf-8")
    if len(encoded) <= cap_bytes:
        return body
    # Decode the truncation prefix with `errors="ignore"` so we never split
    # a multi-byte codepoint in half (would emit an invalid UTF-8 sequence
    # that GitLab's parser may reject). The truncate-to budget is cap-relative
    # so providers with a small cap (e.g. GitHub at 60 kB) still produce a
    # non-empty body after truncation — see _MR_DESCRIPTION_HEADROOM_BYTES.
    headroom = min(_MR_DESCRIPTION_HEADROOM_BYTES, cap_bytes // 4)
    truncate_to = max(cap_bytes - headroom, 0)
    truncated = encoded[:truncate_to].decode("utf-8", errors="ignore")
    rows_dropped = _count_container_rows(body) - _count_container_rows(truncated)
    return truncated + _MR_DESCRIPTION_TRUNCATION_FOOTER_FMT.format(
        n=max(rows_dropped, 0)
    )


def _count_container_rows(body: str) -> int:
    """Count container-rows in an MR description body.

    A container-row starts with `| \\`` (the namespace cell) and contains
    enough pipe characters to form the 7-column table layout that
    `_mr_description` emits (`| ns | wl | container | cpu_req | mem_req |
    cpu_lim | mem_lim |`). Header / separator rows don't start with
    backticked content. Robust to truncation that may have cut the last
    row mid-line — that line gets counted only if it still has >=7 pipes.
    """
    n = 0
    for line in body.split("\n"):
        if line.startswith("| `") and line.count("|") >= 7:
            n += 1
    return n


# --------------------------------------------------------------------------- #
# Push with bounded rebase                                                     #
# --------------------------------------------------------------------------- #

class GitPushError(RuntimeError):
    """A push the remote rejected for good. The message is operator-facing
    and already redacted — callers log it and exit non-zero, no traceback."""

    # Redacted by construction, so telemetry may record the message (see
    # `SpanHandle.error`); every other exception is recorded by type only.
    telemetry_safe = True


# git's wording for "the remote moved on": `(fetch first)` / `non-fast-forward`.
_NON_FAST_FORWARD_RE = re.compile(r"fetch first|non-fast-forward|tip of your current branch is behind")


def _push_with_rebase(repo_dir: str, branch: str, *, extra_args: list[str] | None = None,
                      allow_rebase: bool = True) -> None:
    """`git push origin <branch>`; on a non-fast-forward, rebase once and retry.

    Another writer (a second cluster sharing the repo, a human) can land a
    commit on the target branch between our clone and our push. One
    fetch + rebase + push resolves that; a second rejection, a rebase
    conflict or any other rejection (protected branch, missing permission)
    raises `GitPushError` with a redacted, actionable message.
    """
    cmd = ["git", "-C", repo_dir, "push", *(extra_args or []), "origin", branch]
    res = _run(cmd, allow_nonzero=True)
    if res.returncode == 0:
        return
    stderr = res.stderr or ""
    if allow_rebase and _NON_FAST_FORWARD_RE.search(stderr):
        _log.warning("[push] %s moved on since the clone — rebasing onto origin/%s "
                     "and retrying once", branch, branch)
        fetch = _run(["git", "-C", repo_dir, "fetch", "origin", branch], allow_nonzero=True)
        rebase = _run(["git", "-C", repo_dir, "rebase", f"origin/{branch}"], allow_nonzero=True) \
            if fetch.returncode == 0 else fetch
        if rebase.returncode != 0:
            _run(["git", "-C", repo_dir, "rebase", "--abort"], allow_nonzero=True)
            raise GitPushError(
                f"push to {branch!r} was rejected (remote has new commits) and rebasing onto "
                f"origin/{branch} failed — someone else changed the same CR files. The next "
                f"sync re-renders from the new tip. git said: "
                f"{_redact_auth((rebase.stderr or '').strip())[:500]}"
            )
        res = _run(cmd, allow_nonzero=True)
        if res.returncode == 0:
            return
        stderr = res.stderr or ""
    raise GitPushError(
        f"push to branch {branch!r} was rejected by the remote. If the branch is protected "
        f"or the token lacks write permission, grant the git credentials push permission "
        f"on {branch!r}, or set config.createMr=true so changes go through a merge/pull "
        f"request. git said: {_redact_auth(stderr.strip())[:500]}"
    )


# --------------------------------------------------------------------------- #
# Subprocess helper                                                            #
# --------------------------------------------------------------------------- #

# Default subprocess timeout for git calls. A degraded GitLab
# remote can hang `git clone` / `fetch` / `push` until the CronJob's
# activeDeadlineSeconds (default 1800s) hard-kills the pod, masking the
# failure as "slow run". 300s covers the 99th-percentile clone+push of
# the gitops repo (a few KB of YAML on `--depth 1`) with generous
# headroom; callers can override per-call when a specific git operation
# is expected to take longer.
_GIT_SUBPROCESS_TIMEOUT_S = 300


def _run(cmd: list[str], allow_nonzero: bool = False,
         timeout: float = _GIT_SUBPROCESS_TIMEOUT_S) -> subprocess.CompletedProcess:
    """Run a subprocess, raising on non-zero unless allow_nonzero is set.

    Timed and traced as `kru.git.<subcommand>`; argv is never recorded (it can
    carry the clone URL with a token).
    """
    with _runstats.git_op(cmd) as g:
        return g.result(_run_unobserved(cmd, allow_nonzero, timeout))


def _scrub_text(value):
    """`_redact_auth` for str or bytes (subprocess output is either), None passes through."""
    if value is None:
        return None
    if isinstance(value, bytes):
        return _redact_auth(value.decode("utf-8", "replace")).encode("utf-8")
    return _redact_auth(value)


def _scrub_subprocess_error(exc: subprocess.SubprocessError) -> None:
    """Strip credentials from a TimeoutExpired / CalledProcessError in place.

    The exception outlives this module: it is printed in tracebacks and, via
    str(exc), could be copied into a span or log line by any caller. Its argv
    carries the auth URL and its captured output echoes the clone URL.
    """
    cmd = getattr(exc, "cmd", None)
    if cmd:
        exc.cmd = [_redact_auth(c) if isinstance(c, str) else c
                   for c in (cmd if isinstance(cmd, (list, tuple)) else [cmd])]
    for attr in ("output", "stdout", "stderr"):
        if hasattr(exc, attr):
            try:
                setattr(exc, attr, _scrub_text(getattr(exc, attr)))
            except AttributeError:   # a read-only alias (stdout -> output)
                pass
    # BaseException.args is what repr(exc) prints, and it still holds the originals.
    exc.args = tuple(
        [_redact_auth(c) if isinstance(c, str) else c for c in a] if isinstance(a, (list, tuple))
        else _scrub_text(a) if isinstance(a, (str, bytes)) else a
        for a in exc.args)


def _run_unobserved(cmd: list[str], allow_nonzero: bool = False,
                    timeout: float = _GIT_SUBPROCESS_TIMEOUT_S) -> subprocess.CompletedProcess:
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        sanitized_cmd = [c if "@" not in c or "://" not in c else _strip_auth(c) for c in cmd]
        _log.error("git command timed out after %ss: %s",
                   timeout, " ".join(sanitized_cmd))
        _scrub_subprocess_error(exc)
        raise
    if result.returncode != 0 and not allow_nonzero:
        sanitized_cmd = [c if "@" not in c or "://" not in c else _strip_auth(c) for c in cmd]
        # stdout/stderr are scrubbed too: git fills stderr with the clone URL
        # (including the token) on a failed clone, and `_strip_auth` is for a
        # single URL — a multi-line blob needs the regex redactor.
        _log.error("git command failed: %s\nstdout: %s\nstderr: %s",
                   " ".join(sanitized_cmd), _redact_auth(result.stdout), _redact_auth(result.stderr))
        try:
            result.check_returncode()
        except subprocess.CalledProcessError as exc:
            # check_returncode() sets exc.cmd = the original argv, which carries
            # the auth URL (token), and exc.stderr/stdout echo it. Python prints
            # exc.cmd in the default traceback, so an unhandled exception would
            # leak the token even though the log above is scrubbed.
            _scrub_subprocess_error(exc)
            raise
    return result


# Redact `<scheme>://user:token@` credentials embedded anywhere in arbitrary
# text (e.g. git's multi-line error output) before logging.
_AUTH_IN_TEXT_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.\-]*://)[^/@\s]+@")


def _redact_auth(text: str) -> str:
    """Scrub `user:token@` from every URL inside an arbitrary text blob.

    Unlike `_strip_auth` (which assumes the whole string is one URL), this
    handles multi-line output that merely *contains* credential-bearing URLs.
    """
    return _AUTH_IN_TEXT_RE.sub(r"\1***@", text or "")


def _strip_auth(url: str) -> str:
    """Remove user:token from a single URL before logging."""
    if "://" not in url or "@" not in url:
        return url
    scheme, rest = url.split("://", 1)
    if "@" in rest:
        rest = rest.split("@", 1)[1]
    return f"{scheme}://{rest}"
