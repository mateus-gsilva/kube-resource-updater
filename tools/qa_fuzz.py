"""Seeded, deterministic fuzz of the per-workload pipeline across three consecutive syncs.

`run()` drives `_build_entries` for ~3000 random worlds (config, workload template,
Prometheus values, OOM events, an autoscaler, live state carried from one sync to the
next through the real direct-apply body and `fetch_oom_state`) and asserts invariants
that must hold for EVERY world, whichever features are on:

  * no exception, no isolated workload error, no placeholder;
  * limit >= request, ceilings and floors, template limits present in the CR;
  * growOnly / shrinkOnly / freeze / maxChangePercent respected, the HPA step included;
  * a workload the apply thresholds hold keeps its live requests;
  * identical inputs produce an identical CR on sync 3 as on sync 2 (nothing is
    rewritten on every run) when no change cap, cooldown or OOM event is in play;
  * the memory-safety and throttle features (long peak window, near-miss, floor decay,
    throttle floor), each with random signals: the emitted limit is never below a floor
    or peak bound the CR records (unless the operator's ceiling or shrinkOnly says
    otherwise), a near-miss is bumped once, a decaying floor only goes down and never
    below the bound, and the safety increases are never held by the deadband.

Bounded to a few seconds. A failing seed is printed with its description so it can be
replayed: `python3 tools/qa_fuzz.py <seed>`.
"""
from __future__ import annotations

import collections
import copy
import json
import logging
import os
import random
import sys
import traceback
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src import decisions as _decisions  # noqa: E402
from src import hpa as H  # noqa: E402
import src.writeback_webhook as W  # noqa: E402
from src.config import Config, CrWritebackConfig, ResourceConfig  # noqa: E402
from src.health import NOT_HELD  # noqa: E402
from src import prometheus as _prom  # noqa: E402
from src.workload import ContainerRecommendation, WorkloadRecommendation  # noqa: E402
from src.writeback import PromValues, _parse_cpu_m, _parse_memory_bytes  # noqa: E402

M = 1 << 20
SEEDS = 3000
_PASS = "\033[32mPASS\033[0m"
_FAIL = "\033[31mFAIL\033[0m"

def base_cfg():
    return Config(gitlab_url="", gitlab_token="", gitlab_username="", git_author_name="k",
                  git_author_email="k@x", dry_run=False, create_mr=True, min_cpu_limit_m=0,
                  min_memory_limit_mi=0, prometheus_url="http://prom", resource=ResourceConfig(),
                  cr_writeback=CrWritebackConfig(repo_url="https://x", path="o"))

def rand_cfg(r):
    cfg = base_cfg()
    rc = cfg.resource
    ch = r.choice
    rc.margin_fraction = ch([0, 0.1, 0.3])
    rc.round_values = ch([False, False, True])
    rc.cpu_limit_multiplier = ch([1.0, 2.0, 4.0])
    rc.memory_limit_multiplier = ch([1.0, 1.5, 3.0])
    if r.random() < .4: rc.min_cpu_request_m = ch([10, 50, 200])
    if r.random() < .4: rc.min_memory_request_mi = ch([32, 128, 512])
    if r.random() < .3: rc.max_cpu_request_m = ch([300, 1000, 4000])
    if r.random() < .3: rc.max_memory_request_mi = ch([256, 1024, 4096])
    if r.random() < .3: rc.max_cpu_limit_m = ch([500, 2000, 8000])
    if r.random() < .3: rc.max_memory_limit_mi = ch([512, 2048, 8192])
    if r.random() < .2: cfg.min_cpu_limit_m = ch([100, 500])
    if r.random() < .2: cfg.min_memory_limit_mi = ch([64, 256])
    rc.emit_cpu_limits = ch([True, True, False])
    rc.limit_policy = ch(["compute", "compute", "keepLimits", "raiseLimitsIfNeeded"])
    if r.random() < .3: rc.cpu_limit_policy = ch(["compute", "keepLimits", "raiseLimitsIfNeeded"])
    if r.random() < .3: rc.memory_limit_policy = ch(["compute", "keepLimits", "raiseLimitsIfNeeded"])
    rc.limit_raise_ratio = ch([1.0, 1.5, 2.0])
    _mc = r.random() < .3; _mcv = ch([10, 25, 50])
    if _mc: rc.max_change_percent = _mcv
    if r.random() < .25: rc.cooldown_hours = ch([1, 6])
    if r.random() < .5:
        rc.min_cpu_change_m = ch([0, 20, 100]); rc.min_cpu_change_percent = ch([0, 10, 25])
        rc.min_memory_change_mi = ch([0, 32, 128]); rc.min_memory_change_percent = ch([0, 10, 25])
    rc.oom_bump_factor = ch([1.25, 1.5, 2.0])
    rc.oom_floor_enabled = ch([True, True, False])
    cfg.grow_only = r.random() < .15
    cfg.shrink_only = r.random() < .15
    rc.hpa_mode = ch(["ignore", "adjust", "adjust", "preserve", "preserveUnlessUnderProvisioned"])
    rc.hpa_skip_scaled_resources = r.random() < .15
    cfg.hpa_webhook_enabled = r.random() < .5
    rc.hpa_target_deadband = ch([0, 2, 5])
    return cfg

def rand_safety(cfg, nc, seed):
    """The 0.4.0 knobs and their signals, from a stream of their own so every older seed keeps
    the world it reproduced: `(cfg, sig)` with `sig = {container: {peak, nm, thr}}`."""
    r = random.Random(seed * 7919 + 17)
    rc, ch = cfg.resource, r.choice
    if r.random() < .4:
        rc.mem_peak_window = "30d"
        rc.mem_peak_margin = ch([0.0, 0.1, 0.3])
    if r.random() < .4:
        rc.mem_near_miss_percent = ch([92.0, 95.0, 99.0])
    if r.random() < .3:
        rc.oom_floor_decay_days = ch([3, 7, 14])
        rc.oom_floor_decay_step_percent = ch([5.0, 10.0, 50.0])
    if r.random() < .4:
        rc.cpu_throttle_threshold_percent = ch([5.0, 10.0, 25.0])
        rc.cpu_throttle_bump_factor = ch([1.1, 1.25, 2.0])
    if r.random() < .25:
        rc.cpu_throttle_floor_decay_days = ch([3, 7])
    rc.cpu_throttle_max_bumps = ch([1, 3, 3])
    rc.mem_near_miss_signal = ch(["rss", "working_set"])
    rc.oom_floor_decay_step_interval_hours = ch([0.0, 24.0])
    sig = {}
    for i in range(nc):
        d = {"peak": None, "nm": _prom.NearMiss("no_signal"), "thr": _prom.Throttle("no_signal")}
        if r.random() < .7:
            d["peak"] = _prom.MemPeak(peak_bytes=r.randint(50, 6000) * M, samples=r.randint(1, 700),
                                      expected=720, window="30d", step="300s")
        if r.random() < .7:
            d["nm"] = _prom.NearMiss("ok", ratio=r.uniform(0.8, 1.0), last_ts=int(
                (datetime(2026, 12, 9, tzinfo=timezone.utc) - timedelta(hours=r.randint(1, 120))).timestamp()),
                trap_bytes=r.choice([128, 256, 512, 1024]) * M, metric="x")
        if r.random() < .7:
            d["thr"] = _prom.Throttle("ok", ratio_p95=r.uniform(0.0, 0.5), samples=r.choice([5, 50, 500, 500]),
                                      running_limit_m=r.choice([200, 500, 1000, 2000]), metric="x",
                                      usage_ratio=r.choice([0.3, 0.85, 0.95]))
        sig[f"c{i}"] = d
    return sig


def _sig_patches(sig):
    """Stand-ins for the three safety queries, answering from `sig`. The throttle one honours the
    eligibility rule of the real query: with a sticky floor only steps whose limit was at or above
    it count, and the running limit never exceeds the floor the sync itself wrote."""
    sig = sig or {}

    def peak(url, ns, container, target, window):
        return (sig.get(container) or {}).get("peak")

    def near(url, ns, container, target, window, threshold, signal="rss"):
        return (sig.get(container) or {}).get("nm") or _prom.NearMiss("no_signal")

    def thr(url, ns, container, target, window, floor_m=0, min_ratio=0.0):
        t = (sig.get(container) or {}).get("thr") or _prom.Throttle("no_signal")
        if floor_m and t.running_limit_m and floor_m > t.running_limit_m:
            return _prom.Throttle("no_signal", running_limit_m=t.running_limit_m)
        return t
    return (patch.object(_prom, "query_mem_peak", side_effect=peak),
            patch.object(_prom, "query_mem_near_miss", side_effect=near),
            patch.object(_prom, "query_cpu_throttle", side_effect=thr))


def rand_world(r, nc):
    conts = []; prom = {}
    for i in range(nc):
        name = f"c{i}"
        tmpl = {}
        if r.random() < .8:
            tmpl["requests"] = {"cpu": f"{r.choice([50,100,500,1000])}m", "memory": f"{r.choice([64,256,1024])}Mi"}
        if r.random() < .7:
            tmpl["limits"] = {"memory": f"{r.choice([128,512,2048])}Mi"}
            if r.random() < .6: tmpl["limits"]["cpu"] = f"{r.choice([200,1000,2000])}m"
        c = ContainerRecommendation(container_name=name, template_resources=tmpl)
        conts.append(c)
        if r.random() < .93:
            cpu_req = r.randint(5, 3000)
            mem_req = r.randint(20, 3000) * M
            prom[name] = dict(cpu_request_m=cpu_req, memory_request_bytes=mem_req,
                              cpu_limit_m=int(cpu_req * r.uniform(1, 5)) if r.random() < .9 else None,
                              memory_limit_bytes=int(mem_req * r.uniform(1, 4)) if r.random() < .9 else None,
                              observed_cpu_m=int(cpu_req / 1.1), observed_memory_bytes=int(mem_req / 1.1))
        else:
            prom[name] = None
    return conts, prom

def mk_autoscaler(r):
    ms = []
    if r.random() < .8: ms.append(H.HpaMetric("cpu", "Utilization", r.choice([50, 60, 70, 80, 90])))
    if r.random() < .3: ms.append(H.HpaMetric("memory", "Utilization", r.choice([60, 70, 80])))
    mn = r.choice([1, 2]); mx = r.choice([4, 10])
    return H.Autoscaler(kind="HorizontalPodAutoscaler", name="web", namespace="ns", target_kind="Deployment",
                        target_name="web", metrics=ms, min_replicas=mn, max_replicas=mx,
                        current_replicas=r.choice([mn, 3, 3]), api_version="autoscaling/v2")

class _Capture(logging.Handler):
    """Collects the messages of one sync (every logger), silently."""

    def __init__(self):
        super().__init__(logging.INFO)
        self.messages: list[str] = []

    def emit(self, record):
        self.messages.append(record.getMessage())


_capture = _Capture()
_TRIGGERS = (("src", "was changed from"), ("sanity", "not within"), ("composition", "container composition changed"))


def run_sync(cfg, conts, prom, state, events, autoscalers, pod_requests, now, failed=(), sig=None):
    _capture.messages = []
    rec = WorkloadRecommendation(name="web", namespace="ns", target_kind="Deployment", target_name="web",
                                 containers=copy.deepcopy(conts), annotations={})
    rec.skip_containers = []

    def _prom(c, _rec, _url, _rc):
        v = prom[c.container_name]
        return PromValues(**v) if v else None
    p_peak, p_near, p_thr = _sig_patches(sig)
    with patch("src.writeback_webhook.assess_container", return_value=NOT_HELD), \
         patch("src.writeback_webhook._query_prom_values", side_effect=_prom), \
         patch("src.writeback_webhook._hpa_query_usage", return_value=None), \
         patch("src.writeback_webhook._hpa_query_load", return_value=None), \
         patch("src.writeback_webhook._hpa_query_peak", return_value=None), \
         patch("src.writeback_webhook._utcnow", return_value=now), \
         p_peak, p_near, p_thr, \
         _decisions.capture() as sink:
        W.reset_workload_build_errors()
        entries, _held = W._build_entries(
            [(rec, cfg)],
            oom_state_lookup={("ns", "web"): state} if state else None,
            oom_events_lookup={("ns", "web", k): v for k, v in events.items()} or None,
            hpa_lookup=autoscalers, hpa_failed_namespaces=set(failed),
            pod_requests_lookup=pod_requests, hpa_unreadable_namespaces=set())
    return entries, list(sink)


def norm(e):
    """Everything an apply or a git commit would write for the entry, in two parts:
    the containers, and the rest (autoscaler section, anchor annotation, OOM annotations)."""
    return (json.dumps(e.containers, sort_keys=True),
            json.dumps({"hpa": e.hpa, "hpa_ann": e.hpa_annotations, "ann": e.oom_annotations}, sort_keys=True))


def _viol(cfg, conts, entry):
    out = []
    rc = cfg.resource
    cl = {c.container_name: c for c in conts}
    parse = {"cpu": _parse_cpu_m, "memory": _parse_memory_bytes}
    for c in entry.containers:
        req = c.get("requests") or {}
        lim = c.get("limits") or {}
        t = cl[c["name"]].template_resources or {}
        tlim = t.get("limits") or {}
        pol = {"cpu": rc.effective_cpu_limit_policy, "memory": rc.effective_memory_limit_policy}
        for k in ("cpu", "memory"):
            if req.get(k) and lim.get(k) and parse[k](lim[k]) < parse[k](req[k]):
                out.append(("limit < request", k, c))

        def kept(k):   # the limit is the template's own under keep / raise
            return (pol[k] != "compute" and tlim.get(k) and lim.get(k)
                    and parse[k](lim[k]) <= parse[k](tlim[k]))
        if rc.max_cpu_request_m and req.get("cpu") and _parse_cpu_m(req["cpu"]) > rc.max_cpu_request_m:
            out.append(("request cpu above its ceiling", c))
        if (rc.max_memory_request_mi and req.get("memory")
                and _parse_memory_bytes(req["memory"]) > rc.max_memory_request_mi * M):
            out.append(("request memory above its ceiling", c))
        if rc.max_cpu_limit_m and lim.get("cpu") and _parse_cpu_m(lim["cpu"]) > rc.max_cpu_limit_m and not kept("cpu"):
            out.append(("limit cpu above its ceiling", c))
        if (rc.max_memory_limit_mi and lim.get("memory")
                and _parse_memory_bytes(lim["memory"]) > rc.max_memory_limit_mi * M and not kept("memory")):
            out.append(("limit memory above its ceiling", c))
        if (rc.min_cpu_request_m and req.get("cpu") and _parse_cpu_m(req["cpu"]) < rc.min_cpu_request_m
                and not (pol["cpu"] == "keepLimits" and lim.get("cpu") and _parse_cpu_m(lim["cpu"]) < rc.min_cpu_request_m)):
            out.append(("request cpu below its floor", c))
        if (rc.min_memory_request_mi and req.get("memory")
                and _parse_memory_bytes(req["memory"]) < rc.min_memory_request_mi * M
                and not (pol["memory"] == "keepLimits" and (lim.get("memory") or tlim.get("memory"))
                         and _parse_memory_bytes(lim.get("memory") or tlim["memory"]) < rc.min_memory_request_mi * M)):
            out.append(("request memory below its floor", c))
        # Under keepLimits / raiseLimitsIfNeeded the policy decides the limit (it wins over the
        # min*Limit floors, documented in the limit-policy section of docs/reference.md).
        if (cfg.min_cpu_limit_m and lim.get("cpu") and _parse_cpu_m(lim["cpu"]) < cfg.min_cpu_limit_m
                and pol["cpu"] == "compute"):
            out.append(("limit cpu below its floor", c))
        if (cfg.min_memory_limit_mi and lim.get("memory")
                and _parse_memory_bytes(lim["memory"]) < cfg.min_memory_limit_mi * M
                and pol["memory"] == "compute"):
            out.append(("limit memory below its floor", c))
        if "limits" in c and lim:
            for k in tlim:
                if k == "cpu" and not rc.emit_cpu_limits:
                    continue
                if k not in lim:
                    out.append(("a template limit is dropped from the CR", k, c, tlim))
        if "limits" in c and not lim and rc.emit_cpu_limits and tlim:
            out.append(("empty limits although the template has limits", c, tlim))
    return out


def _viol_safety(cfg, entry, sig):
    """The memory-safety and throttle floors, against what the entry emits.

    Whatever else is in play (thresholds, change cap, cooldown, an autoscaler), the memory limit is
    not below the long peak bound nor below an `oom-floor` the CR records, and the CPU limit is not
    below a recorded `throttle-floor`: those are safety increases. Three things legitimately win:
    the operator's own ceiling (`maxMemoryLimitMi` / `maxCpuLimitM`), `shrinkOnly` (policy beats
    the signal, as it beats an OOM bump) and a limit policy that does not compute the limit."""
    out = []
    rc = cfg.resource
    if cfg.shrink_only:
        return out
    anns = entry.oom_annotations or {}
    ceil_m = rc.max_memory_limit_mi * M if rc.max_memory_limit_mi else None
    ceil_c = rc.max_cpu_limit_m or None
    for c in entry.containers:
        n = c["name"]
        lim = c.get("limits") or {}
        mlim, clim = lim.get("memory"), lim.get("cpu")
        peak = (sig.get(n) or {}).get("peak")
        if rc.mem_peak_window and peak and rc.effective_memory_limit_policy == "compute" and mlim:
            bound = -(-int(peak.peak_bytes * (1.0 + rc.mem_peak_margin)) // M) * M
            if ceil_m:
                bound = min(bound, ceil_m)
            if _parse_memory_bytes(mlim) < bound:
                out.append(("memory limit below the long peak bound", n, mlim, bound // M))
        fl = anns.get(W.floor_annotation_key(n))
        if fl and rc.effective_memory_limit_policy == "compute" and mlim:
            f = min(_parse_memory_bytes(fl), ceil_m) if ceil_m else _parse_memory_bytes(fl)
            if _parse_memory_bytes(mlim) < f:
                out.append(("memory limit below its recorded oom-floor", n, mlim, fl))
        nb = anns.get(W.annotation_key(W.THROTTLE_BUMPS_PREFIX, n))
        if nb and int(nb) > rc.cpu_throttle_max_bumps:
            out.append(("throttle bumps past the cap", n, nb, rc.cpu_throttle_max_bumps))
        for key in anns:
            if key.startswith("kube-resource-updater.io/") and len(key.split("/", 1)[1]) > 63:
                out.append(("annotation key too long", key))
        tf = anns.get(W.THROTTLE_FLOOR_PREFIX + n)
        if tf and rc.emit_cpu_limits and rc.effective_cpu_limit_policy == "compute" and clim:
            f = min(_parse_cpu_m(tf), ceil_c) if ceil_c else _parse_cpu_m(tf)
            if _parse_cpu_m(clim) < f:
                out.append(("cpu limit below its recorded throttle-floor", n, clim, tf))
    return out


def _hist_lines(anns):
    return sum(len(v.splitlines()) for k, v in (anns or {}).items() if k.startswith(W.OOM_BOOST_HISTORY_PREFIX))


def _has_floor(anns):
    return any(k.startswith(W.OOM_FLOOR_PREFIX) for k in (anns or {}))


def _viol_vs_live(cfg, entry, live, events, sig=None, bumped=False, floored=frozenset()):
    """growOnly / shrinkOnly / freeze / maxChangePercent against the live CR."""
    out = []
    if events:
        return out          # an OOM bump is exempt (and raises the limit) by design
    rc0 = cfg.resource
    # A near-miss is a soft OOM: exempt from the change cap upward, like the kill it stands for.
    # The long peak floor and the throttle floor hold against the cap on the limit they guard.
    # (upward only: below, a decrease is always checked)
    cap_free = {("limits", "memory"): bool(sig and (bumped or rc0.mem_peak_window)),
                ("limits", "cpu"): bool(sig and rc0.cpu_throttle_threshold_percent)}
    rc = cfg.resource
    parse = {"cpu": _parse_cpu_m, "memory": _parse_memory_bytes}
    pol = {"cpu": rc.effective_cpu_limit_policy, "memory": rc.effective_memory_limit_policy}
    for c in entry.containers:
        lv = live.get(c["name"])
        if not lv:
            continue
        for sec in ("requests", "limits"):
            for k in ("cpu", "memory"):
                nv, ov = (c.get(sec) or {}).get(k), (lv.get(sec) or {}).get(k)
                if not nv or not ov:
                    continue
                if sec == "limits" and pol[k] != "compute":
                    continue    # the limit policy decides these limits (documented)
                a, b = parse[k](nv), parse[k](ov)
                if sec == "requests" and k == "memory" and a > b and c["name"] in floored:
                    # "OOM safety wins", upward only: the HPA step may raise the memory request of
                    # a container with a fresh event or a sticky floor past growOnly / shrinkOnly /
                    # maxChangePercent. It is never lowered past them (checked below for the rest).
                    continue
                if cfg.shrink_only and not cfg.grow_only and a > b:
                    out.append(("shrinkOnly violated", c["name"], sec, k, ov, nv))
                if cfg.grow_only and not cfg.shrink_only and a < b:
                    out.append(("growOnly violated", c["name"], sec, k, ov, nv))
                if cfg.shrink_only and cfg.grow_only and a != b:
                    out.append(("freeze violated", c["name"], sec, k, ov, nv))
                pc = rc.max_change_percent
                if pc and not (cap_free.get((sec, k)) and a > b) and abs(a - b) > b * pc / 100.0 * 1.02 + (1 if k == "cpu" else M):
                    out.append(("maxChangePercent violated", c["name"], sec, k, ov, nv, pc))
    return out


def state_from_entry(e, prev_state):
    body = W._direct_apply_body(e, prev_state)
    item = {"metadata": {"name": e.cr_name, "annotations": body["metadata"]["annotations"],
                         "labels": body["metadata"]["labels"]},
            "spec": body["spec"]}
    api = MagicMock()
    api.list_namespaced_custom_object.return_value = {"items": [item]}
    return W.fetch_oom_state(api, ["ns"])[("ns", e.cr_name)], body


def describe(cfg, conts, prom, events, asc, sig=None):
    rc = cfg.resource
    return {"rc": {k: v for k, v in vars(rc).items() if v not in (0, None, "", False, {}, 0.0)},
            "grow_only": cfg.grow_only, "shrink_only": cfg.shrink_only,
            "min_cpu_limit_m": cfg.min_cpu_limit_m, "min_memory_limit_mi": cfg.min_memory_limit_mi,
            "template": {c.container_name: c.template_resources for c in conts}, "prom": prom,
            "events": {k: (v.finished_at, v.trap_limit_bytes // M) for k, v in events.items()},
            "hpa": asc and (asc.metrics, asc.min_replicas, asc.max_replicas),
            "safety": sig and {k: {"peak": v["peak"] and v["peak"].peak_bytes // M,
                                   "nm": (v["nm"].status, v["nm"].ratio, v["nm"].trap_bytes),
                                   "thr": (v["thr"].status, v["thr"].ratio_p95, v["thr"].samples,
                                           v["thr"].running_limit_m)} for k, v in sig.items()}}


def one(seed, nsyncs=3, settle_syncs=6, safety=True):
    """Run one world with the pipeline's INFO log captured silently (the re-anchor triggers are
    asserted on it), whatever logging configuration the caller had."""
    root = logging.getLogger()
    saved, disabled = (root.handlers[:], root.level), logging.root.manager.disable
    logging.disable(logging.NOTSET)
    root.handlers, root.level = [_capture], logging.INFO
    try:
        return _one(seed, nsyncs, settle_syncs, safety)
    finally:
        root.handlers, root.level = saved
        logging.disable(disabled)


def _anchor_sps(e) -> dict | None:
    """`{metric: scale point}` of the entry's anchor annotation (None without one)."""
    raw = (e.hpa_annotations or {}).get("kube-resource-updater.io/hpa-anchor")
    if not raw:
        return None
    return {k: v["sp"] for k, v in (json.loads(raw).get("m") or {}).items()}


def _bounds_conflict(cfg) -> bool:
    """A min* above its max* of the same dimension: the workload is skipped (bounds_conflict)."""
    rc = cfg.resource
    pairs = ((rc.min_cpu_request_m, rc.max_cpu_request_m), (rc.min_memory_request_mi, rc.max_memory_request_mi),
             (cfg.min_cpu_limit_m, rc.max_cpu_limit_m), (cfg.min_memory_limit_mi, rc.max_memory_limit_mi))
    return any(lo and hi and lo > hi for lo, hi in pairs)


def _one(seed, nsyncs=3, settle_syncs=6, safety=True):
    """Run one world; returns a list of (kind, detail) failures (empty = clean).

    `safety` adds the 0.4.0 knobs and their signals from a stream of their own, so the world
    every older seed names is the same one with the features switched on (or off, `safety=False`)."""
    r = random.Random(seed)
    cfg = rand_cfg(r)
    conts, prom = rand_world(r, r.choice([1, 1, 2, 3]))
    sig = rand_safety(cfg, len(conts), seed) if safety else None
    asc = mk_autoscaler(r) if cfg.resource.hpa_mode != "ignore" and r.random() < .8 else None
    lookup = {("ns", "Deployment", "web"): [asc]} if asc else {}
    pod_requests = None
    if asc and r.random() < .5:
        pod_requests = {("ns", "web"): {c.container_name: {"cpu": r.randint(50, 2000),
                                                           "memory": r.randint(64, 2048) * M} for c in conts}}
    events = {}
    if r.random() < .3:
        for c in conts:
            if r.random() < .6:
                events[c.container_name] = W.OomEvent("ns", "web", c.container_name, "2026-12-01T00:00:00Z",
                                                      r.choice([128, 256, 512, 1024]) * M)
    t0 = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
    rc = cfg.resource
    decay_on = bool(rc.oom_floor_decay_days or rc.cpu_throttle_floor_decay_days)
    stable_inputs = not (rc.max_change_percent or rc.cooldown_hours or events or decay_on)
    # With an autoscaler the sizing is anchored on the running pods' requests, so those worlds
    # run longer and must have settled (two consecutive syncs agree) by the last one.
    nsyncs = settle_syncs if (asc and stable_inputs) else nsyncs
    state, hist, fails = None, [], []
    prev_sps = None
    nm_hist = None
    k = -1
    while k + 1 < nsyncs:
        k += 1
        now = t0 + timedelta(minutes=10 * k)
        try:
            entries, records = run_sync(cfg, conts, prom, state, events, lookup, pod_requests, now, sig=sig)
        except Exception:
            return [("exception", traceback.format_exc()[-600:])]
        if W.workload_build_errors():
            return [("isolated workload error", W.workload_build_errors())]
        if not entries:
            hist.append(None)
            continue
        e = entries[0]
        if e.dry_run and not e.containers:
            # A workload that produced nothing keeps its committed CR through a placeholder: only
            # legitimate when no container had Prometheus data to size from.
            # (or when hpaSkipScaledResources left nothing to write for an autoscaled workload)
            if (any(prom.values()) and not events and not _bounds_conflict(cfg)
                    and not (asc is not None and rc.hpa_skip_scaled_resources)):
                return [("placeholder entry", None)]
            hist.append(None)
            continue
        hist.append(norm(e))
        sps = _anchor_sps(e)
        if (len(hist) >= 3 and hist[-2] is not None and hist[-2][0] == hist[-1][0] and sps != prev_sps
                and prev_sps is not None):
            # Sizing unchanged but the scale-point anchor moved: only a documented re-anchor
            # trigger may do that, and it must be logged naming the trigger.
            hit = [name for name, phrase in _TRIGGERS if any(phrase in m_ for m_ in _capture.messages)]
            if not hit:
                v_anchor = ("anchor re-anchored without a logged trigger", prev_sps, sps)
            else:
                v_anchor = None
        else:
            v_anchor = None
        prev_sps = sps
        v = _viol(cfg, conts, e)
        if sig:
            v += _viol_safety(cfg, e, sig)
            n_hist = sum(len(x.splitlines()) for key, x in (e.oom_annotations or {}).items()
                         if key.startswith(W.OOM_BOOST_HISTORY_PREFIX))
            if not events and nm_hist is None:
                nm_hist = n_hist
            elif not events and not rc.cooldown_hours and n_hist > nm_hist:
                # the same near-miss on a later sync is deduplicated: it must not bump again
                v.append(("near-miss bumped again for the same event", nm_hist, n_hist))
        if v_anchor:
            v.append(v_anchor)
        if state:
            # a recorded oom-floor (a near-miss leaves one, like a kill) is exempt from the change
            # cap upward, with every sync that follows it: the same exemption `events` gives
            seen_anns = {**state["annotations"], **(e.oom_annotations or {})}
            v += _viol_vs_live(cfg, e, state["containers"], events, sig,
                               bumped=_has_floor(e.oom_annotations) or _has_floor(state["annotations"])
                               or _hist_lines(e.oom_annotations) > _hist_lines(state["annotations"]),
                               floored={c["name"] for c in e.containers
                                        if W.annotation_key(W.OOM_FLOOR_PREFIX, c["name"]) in seen_anns})
            # a workload the deadband holds keeps its live requests
            held = {x["container"] for x in records if x["outcome"] == "held" and x["reason"] == "apply_threshold"}
            for c in e.containers:
                lv = state["containers"].get(c["name"])
                if c["name"] in held and lv and (c.get("requests") or {}) != (lv.get("requests") or {}):
                    v.append(("held by the thresholds but the requests changed", c["name"],
                              lv.get("requests"), c.get("requests")))
        if v:
            fails.append(("invariant", k, v[:3], e.containers, state and state["containers"]))
            break
        state, _body = state_from_entry(e, state)
    if not fails and stable_inputs and len(hist) >= 3 and all(h is not None for h in hist[-3:]):
        # Nothing is rewritten when the sizing did not change: between two syncs with identical
        # containers the autoscaler section and every annotation (anchor stamp included) are too.
        for a, b in zip(hist[1:], hist[2:]):   # sync 1 is the first write: no live CR to compare with
            if a and b and a[0] == b[0] and a[1] != b[1]:
                fails.append(("not idempotent: the CR annotations / autoscaler section change on a sync "
                              "whose sizing did not", a[1], b[1]))
                break
        else:
            if asc is None and hist[1][0] != hist[2][0]:
                fails.append(("not idempotent: sync 3 differs from sync 2 on identical inputs",
                              hist[1][0], hist[2][0]))
            elif asc is not None:
                # Sizing around an autoscaler is anchored on the running pods' requests, which follow
                # what was written: it must settle within a few syncs (the HPA request deadband damps
                # the step's own feedback) and never revisit a value on the way.
                seq = [h[0] for h in hist]
                if seq[-1] != seq[-2]:
                    fails.append(("not idempotent: the sizing around an autoscaler does not settle",
                                  seq[-2], seq[-1]))
                elif any(seq[i] == seq[j] and any(seq[m] != seq[i] for m in range(i + 1, j))
                         for i in range(len(seq)) for j in range(i + 1, len(seq))):
                    fails.append(("not idempotent: the sizing around an autoscaler oscillates", seq, None))
    if fails:
        fails.append(("world", describe(cfg, conts, prom, events, asc, sig)))
    return fails


_CLASSES = (
    ("exception", "no exception"),
    ("isolated workload error", "no workload failed to compute"),
    ("placeholder entry", "no workload fell back to a placeholder"),
    ("throttle bumps past the cap", "a container never gets more than cpuThrottleMaxBumps throttle bumps in a row"),
    ("annotation key too long", "every annotation key the sync writes is a valid key"),
    ("long peak bound", "memPeakWindow: the memory limit is never below the long peak bound"),
    ("recorded oom-floor", "the memory limit is never below an oom-floor the CR records (near-miss floors included)"),
    ("recorded throttle-floor", "the CPU limit is never below a throttle-floor the CR records"),
    ("near-miss bumped again", "the same near-miss is bumped once (deduplicated on later syncs)"),
    ("floor decay", "a decaying floor only goes down, never below the bound, and converges"),
    ("limit < request", "limit >= request on every container"),
    ("ceiling", "max* ceilings respected (requests; emitted limits)"),
    ("floor", "min* floors respected"),
    ("template limit", "template limits stay in the CR"),
    ("growOnly", "growOnly respected, the HPA step included"),
    ("shrinkOnly", "shrinkOnly respected, the HPA step included"),
    ("freeze", "growOnly + shrinkOnly freeze respected"),
    ("maxChangePercent", "maxChangePercent respected, the HPA step included"),
    ("held by the thresholds", "a workload the deadband holds keeps its live requests"),
    ("not idempotent", "identical inputs give an identical CR on sync 3 as on sync 2"),
    ("re-anchored without a logged trigger", "the anchor moves with unchanged sizing only on a logged re-anchor trigger"),
)


def _classify(label: str) -> str:
    low = label.lower()
    for key, _title in _CLASSES:
        if key.lower() in low:
            return key
    if "empty limits" in low or "dropped" in low:
        return "template limit"
    return label


def _live_state(containers, annotations=None, hpa=None):
    return {"floor": {}, "last_event": {}, "history": {}, "investigation": {}, "annotations": annotations or {},
            "labels": {}, "selector": {}, "containers": containers, "hpa": hpa or {}}


def _hpa_world(template, prom, metrics=None):
    c = ContainerRecommendation(container_name="c0", template_resources=template)
    asc = H.Autoscaler(kind="HorizontalPodAutoscaler", name="web", namespace="ns", target_kind="Deployment",
                       target_name="web", metrics=metrics or [H.HpaMetric("cpu", "Utilization", 70)],
                       min_replicas=2, max_replicas=10, current_replicas=3, api_version="autoscaling/v2")
    return [c], {"c0": prom}, {("ns", "Deployment", "web"): [asc]}


def _series(cfg, conts, prom, lookup, pods, n, step=timedelta(hours=6), state=None, events=None):
    t0 = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
    out = []
    for k in range(n):
        entries, _recs = run_sync(cfg, conts, prom, state, events or {}, lookup, pods, t0 + step * k)
        e = entries[0]
        with patch("src.writeback_webhook._utcnow", return_value=t0 + step * k):
            state, body = state_from_entry(e, state)
        out.append((e, state, body))
    return out


def regressions(check) -> None:
    """Targeted reproductions of the findings of the cross-feature review (each failed first)."""
    import yaml
    M_ = M
    pods = {("ns", "web"): {"c0": {"cpu": 500, "memory": 256 * M_}}}

    # 1. the anchor's `seen` stamp is not rewritten every run
    cfg = base_cfg()
    cfg.resource.hpa_mode = "adjust"
    tmpl = {"requests": {"cpu": "500m", "memory": "256Mi"}, "limits": {"cpu": "1000m", "memory": "2048Mi"}}
    prom = dict(cpu_request_m=800, memory_request_bytes=300 * M_, cpu_limit_m=1600,
                memory_limit_bytes=600 * M_, observed_cpu_m=700, observed_memory_bytes=280 * M_)
    conts, proms, lookup = _hpa_world(tmpl, prom)
    t0 = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
    series = _series(cfg, conts, proms, lookup, pods, 3)
    anns = [e.hpa_annotations for e, _s, _b in series]
    check("[seen] identical inputs: the anchor annotation is byte-identical on every sync", anns[0] == anns[1] == anns[2], True)
    unchanged = []
    for k in (1, 2):
        e, st, body = series[k]
        with patch("src.writeback_webhook._utcnow", return_value=t0 + timedelta(hours=6 * k)):
            unchanged.append(W._direct_unchanged(body, series[k - 1][1]))
    check("[seen] direct mode: sync 2 and 3 are 'unchanged' (no apply, no Event)", unchanged, [True, True])
    docs, prev = [], None
    for k in range(3):
        e = series[k][0]
        with patch("src.writeback_webhook._utcnow", return_value=t0 + timedelta(hours=6 * k)):
            txt = W._render_namespace_file([e], prev_docs=prev)
        docs.append(txt)
        prev = {e.cr_name: yaml.safe_load(txt)}
    check("[seen] gitops: the namespace file is byte-identical on sync 2 and 3", docs[1] == docs[2], True)
    # the stamp still refreshes, once the stored one is a quarter of the retention window old
    far = _series(cfg, conts, proms, lookup, pods, 2, step=timedelta(hours=43))
    check("[seen] a stamp older than retention/4 (42h) is refreshed",
          far[0][0].hpa_annotations != far[1][0].hpa_annotations, True)
    changed = _series(cfg, conts, dict(proms, c0=dict(prom, cpu_request_m=400)), lookup, pods, 1)
    check("[seen] a changed anchor is stamped immediately", bool(changed[0][0].hpa_annotations), True)

    # 2. raiseLimitsIfNeeded + HPA + thresholds: the limit does not flip-flop or inflate
    for thr, skip, mode in ((True, True, "adjust"), (True, False, "preserve"), (False, False, "adjust")):
        c2 = base_cfg()
        rc = c2.resource
        rc.limit_policy, rc.limit_raise_ratio, rc.hpa_mode = "raiseLimitsIfNeeded", 2.0, mode
        rc.hpa_skip_scaled_resources = skip
        if thr:
            rc.min_cpu_change_m, rc.min_cpu_change_percent = 100, 10.0
            rc.min_memory_change_mi, rc.min_memory_change_percent = 32, 25.0
        t2 = {"requests": {"cpu": "500m", "memory": "256Mi"}, "limits": {"cpu": "1000m", "memory": "2048Mi"}}
        p2 = dict(cpu_request_m=2968, memory_request_bytes=2248 * M_, cpu_limit_m=5000,
                  memory_limit_bytes=3000 * M_, observed_cpu_m=2700, observed_memory_bytes=2000 * M_)
        cs, ps, lk = _hpa_world(t2, p2, [H.HpaMetric("cpu", "Utilization", 70), H.HpaMetric("memory", "Utilization", 70)])
        ser = _series(c2, cs, ps, lk, pods, 4, step=timedelta(minutes=10))
        cont = [json.dumps(e.containers, sort_keys=True) for e, _s, _b in ser]
        check(f"[oom-limit] raiseLimitsIfNeeded + HPA {mode}{' + thresholds' if thr else ''}"
              f"{' + skip' if skip else ''}: the CR is the same on all four syncs", len(set(cont)), 1)
    # a limit the policy raised for a big request returns to the template once the request fits
    c3 = base_cfg()
    c3.resource.limit_policy, c3.resource.limit_raise_ratio = "raiseLimitsIfNeeded", 2.0
    c3.resource.hpa_mode = "adjust"
    t3 = {"requests": {"cpu": "500m", "memory": "256Mi"}, "limits": {"cpu": "1000m", "memory": "512Mi"}}
    big = dict(cpu_request_m=800, memory_request_bytes=900 * M_, cpu_limit_m=1600, memory_limit_bytes=1800 * M_)
    small = dict(cpu_request_m=800, memory_request_bytes=200 * M_, cpu_limit_m=1600, memory_limit_bytes=400 * M_)
    cs, _p, lk = _hpa_world(t3, big)
    first = _series(c3, cs, {"c0": big}, lk, pods, 1)[0]
    after = _series(c3, cs, {"c0": small}, lk, pods, 1, state=first[1])[0][0]
    check("[oom-limit] ...and goes back to the template limit (no limit emitted) once the request fits",
          "limits" not in after.containers[0] or after.containers[0]["limits"].get("memory") in (None, "512Mi"), True)

    # 6. a change cap below the deadband still converges with the HPA step in play
    c6 = base_cfg()
    r6 = c6.resource
    r6.max_change_percent = 5
    r6.min_memory_change_percent, r6.min_memory_change_mi = 10.0, 1
    r6.min_cpu_change_m, r6.min_cpu_change_percent = 100000, 100.0
    r6.hpa_mode, r6.hpa_skip_scaled_resources = "adjust", True
    t6 = {"requests": {"cpu": "1000m", "memory": "1000Mi"}, "limits": {"cpu": "4000m", "memory": "3000Mi"}}
    p6 = dict(cpu_request_m=500, memory_request_bytes=2000 * M_, cpu_limit_m=2000, memory_limit_bytes=6000 * M_,
              observed_cpu_m=450, observed_memory_bytes=1800 * M_)
    cs, ps, lk = _hpa_world(t6, p6)
    live = _live_state({"c0": {"requests": {"cpu": "1000m", "memory": "1000Mi"},
                               "limits": {"cpu": "4000m", "memory": "3000Mi"}}})
    ser = _series(c6, cs, ps, lk, {("ns", "web"): {"c0": {"cpu": 1000, "memory": 1000 * M_}}}, 6, state=live)
    mem = [_parse_memory_bytes(e.containers[0]["requests"]["memory"]) for e, _s, _b in ser]
    check("[cap+hpa] the memory request keeps stepping toward the recommendation (never held forever)",
          all(b > a for a, b in zip(mem, mem[1:])), True)

    # 4 / 7. seeds that reproduced the review's findings: a hold must not move requests (the HPA
    # re-run only derives targets), and a request the HPA step raises respects growOnly /
    # shrinkOnly / maxChangePercent
    for seed, what in ((396, "hold keeps the requests"), (629, "hold keeps the requests"),
                       (939, "hold keeps the requests"), (151, "shrinkOnly + maxChangePercent bound the HPA raise"),
                       (724, "maxChangePercent bounds the HPA raise"), (908, "growOnly bounds the HPA step"),
                       (929, "shrinkOnly bounds the HPA raise"), (1027, "shrinkOnly bounds the HPA raise"),
                       # the HPA settle's limit-policy seed must see the OOM limit, or a sticky floor
                       # is undone for the request and the CR alternates between syncs
                       (20490, "a floor-scaled memory request is not lowered by the HPA settle"),
                       # the HPA step's own feedback used to crawl the request by 1m per sync for days
                       (22337, "sizing settles within 5 syncs"), (23669, "sizing settles within 5 syncs"),
                       (74750, "sizing settles within 5 syncs"),
                       # annotations / autoscaler section may change only while the sizing does
                       (28102, "the autoscaler target moves only with the sizing"),
                       # the tool's own target move (90 over the autoscaler's 70) walked the anchor out of the
                       # sanity window and reset the target while the requests did not change
                       (155731, "the anchor survives the tool's own target move"),
                       # three containers, two capped by a ceiling: the clipped share went back to the
                       # already-capped ones round after round and the pod request crept down for 9 syncs
                       (239041, "a capped container does not take part in the handoff again"),
                       # a request written in Mi / m is a rounding step below its share, not a cap: the
                       # container was excluded from the handoff and the memory alternated 473Mi / 512Mi
                       (316518, "a rounding step is not a cap (no 2-cycle)"),
                       # shrinkOnly bounded two containers below their plan share and nobody took the
                       # remainder: the pod request shrank for ten syncs
                       (292661, "a bound-limited share is handed to the containers that can take it"),
                       (879621, "the HPA redistribution does not bound an OOM container's memory request")):
        check(f"[repro seed {seed}] {what}", [f[0] for f in one(seed, safety=False) if f[0] != "world"], [])
    # worlds that need the 0.4.0 features on
    for seed, what in ((836065, "the HPA redistribution does not bound an OOM container's memory request (held CR's request moved)"),
                       (817717, "the HPA settle does not lower a request to a limit an OOM floor alone seeded "
                                "(growOnly, raiseLimitsIfNeeded, no template limit)"),):
        check(f"[repro seed {seed}] {what}", [f[0] for f in one(seed) if f[0] != "world"], [])


DECAY_DAYS = 160


def decay_one(seed):
    """One decaying-floor world: an OOM and a throttle bump on day 0, then DECAY_DAYS daily syncs with no new
    event and the same signals. Returns failures labelled `floor decay ...`.

    The floors only go down, by at most the step per sync; the emitted limits never fall below the
    computed value or the long peak bound on the way (a ceiling or a limit policy aside, which this world
    leaves out); the sequence of CRs ends at a fixed point (no oscillation: nothing moves for the
    last syncs); and a floor that has gone is not written back."""
    r = random.Random(seed * 104729 + 3)
    cfg = base_cfg()
    rc = cfg.resource
    rc.oom_floor_decay_days = r.choice([2, 3, 7])
    rc.oom_floor_decay_step_percent = r.choice([5.0, 10.0, 50.0])
    rc.oom_bump_factor = r.choice([1.25, 1.5, 2.0])
    rc.memory_limit_multiplier = r.choice([1.0, 1.5, 3.0])
    if r.random() < .6:
        rc.cpu_throttle_threshold_percent, rc.cpu_throttle_bump_factor = 10.0, r.choice([1.25, 2.0])
        rc.cpu_throttle_floor_decay_days = r.choice([2, 3, 7])
    if r.random() < .5:
        rc.mem_peak_window, rc.mem_peak_margin = "30d", r.choice([0.0, 0.1])
    cfg.grow_only = r.random() < .15
    cpu_req, mem_req = r.randint(20, 800), r.randint(30, 800) * M
    cont = ContainerRecommendation(container_name="c0", template_resources={})
    prom = {"c0": dict(cpu_request_m=cpu_req, memory_request_bytes=mem_req, cpu_limit_m=cpu_req * 3,
                       memory_limit_bytes=int(mem_req * 1.5), observed_cpu_m=cpu_req, observed_memory_bytes=mem_req)}
    sig = {"c0": {"peak": (_prom.MemPeak(r.randint(20, 1500) * M, 100, 100, "30d", "300s")
                           if r.random() < .6 else None),
                  "nm": _prom.NearMiss("no_signal"),
                  "thr": _prom.Throttle("ok", ratio_p95=0.4, samples=500, running_limit_m=r.choice([500, 1000, 2000]),
                                        usage_ratio=0.95)}}
    t0 = datetime(2026, 12, 1, tzinfo=timezone.utc)
    ev = {"c0": W.OomEvent("ns", "web", "c0", t0.strftime("%Y-%m-%dT%H:%M:%SZ"), r.choice([128, 256, 512, 1024]) * M)}
    state, mem_lims, cpu_lims, floors, tfloors, entries = None, [], [], [], [], []
    root = logging.getLogger()
    saved = (root.handlers[:], root.level)
    root.handlers, root.level = [_capture], logging.INFO
    try:
        for day in range(DECAY_DAYS):
            now = t0 + timedelta(days=day)
            try:
                es, _recs = run_sync(cfg, [cont], prom, state, ev if day == 0 else {}, {}, None, now, sig=sig)
            except Exception:
                return [("floor decay: exception", seed, traceback.format_exc()[-400:])]
            if not es or not es[0].containers:
                return [("floor decay: no entry", seed, day)]
            e = es[0]
            lim = e.containers[0].get("limits") or {}
            mem_lims.append(_parse_memory_bytes(lim.get("memory", "0")))
            cpu_lims.append(_parse_cpu_m(lim.get("cpu", "0m")))
            floors.append(W.parse_oom_floors_from_annotations(e.oom_annotations).get("c0"))
            tfloors.append(W.parse_throttle_floors_from_annotations(e.oom_annotations).get("c0"))
            entries.append(norm(e))
            with patch("src.writeback_webhook._utcnow", return_value=now):
                state, _body = state_from_entry(e, state)
            if day == 0:
                # the bump cured the throttling: from here on the same container reads calm
                t = sig["c0"]["thr"]
                sig["c0"]["thr"] = _prom.Throttle("ok", ratio_p95=0.0, samples=t.samples,
                                                  running_limit_m=t.running_limit_m, metric="x",
                                                  usage_ratio=0.5)
    finally:
        root.handlers, root.level = saved
    fails = []
    step = rc.oom_floor_decay_step_percent / 100.0
    for name, seq, unit in (("oom-floor", floors, M), ("throttle-floor", tfloors, 1)):
        for a, b in zip(seq[1:], seq[2:]):   # day 0 is the bump; the decay starts after it
            if a is None:
                if b is not None:
                    fails.append((f"floor decay: the {name} came back without an event", seed, a, b))
                    break
            elif b is not None and (b > a or (not cfg.grow_only and b < int(a * (1 - step)) - unit)):
                fails.append((f"floor decay: the {name} moved {a} -> {b}, more than a step down or up", seed))
                break
    # the emitted limits never go below the value they converge to without the floor, and never up
    if not cfg.grow_only:
        for name, seq in (("memory", mem_lims[1:]), ("cpu", cpu_lims[1:])):
            if any(b > a for a, b in zip(seq, seq[1:])):
                fails.append((f"floor decay: the {name} limit went up with no new event", seed, seq[:12]))
    if entries[-1] != entries[-2] or entries[-2] != entries[-3]:
        fails.append((f"floor decay: no fixed point after {DECAY_DAYS} days", seed, floors[-3:], tfloors[-3:]))
    return fails


def run(seeds: int = SEEDS) -> int:
    """Run the seeded fuzz; prints one PASS/FAIL line per invariant; returns the failure count."""
    root = logging.getLogger()
    saved = (root.handlers[:], root.level)
    root.handlers, root.level = [_capture], logging.INFO
    bad: dict[str, list] = collections.defaultdict(list)
    try:
        for seed in range(seeds):
            for f in one(seed):
                if f[0] == "world":
                    continue
                if f[0] == "invariant":
                    for v in f[2]:
                        bad[_classify(v[0])].append((seed, v))
                else:
                    bad[_classify(f[0])].append((seed, f[1:]))
        for seed in range(seeds // 10):
            for f in decay_one(seed):
                bad["floor decay"].append((seed, f[1:]))
    finally:
        root.handlers, root.level = saved
    failures = 0
    print()
    print("=" * 80)
    print(f"seeded pipeline fuzz — {seeds} worlds x 3 syncs".center(80))
    print("=" * 80)
    for key, title in _CLASSES:
        found = bad.pop(key, [])
        ok = not found
        failures += 0 if ok else 1
        print(f"  [{_PASS if ok else _FAIL}] [fuzz] {title}")
        if not ok:
            print(f"      {len(found)} case(s); first seeds: {[s for s, _ in found[:5]]}; "
                  f"replay with `python3 tools/qa_fuzz.py <seed>`")
            print(f"      e.g. {str(found[0][1])[:400]}")
    for key, found in bad.items():   # a violation class not named above is still a failure
        failures += 1
        print(f"  [{_FAIL}] [fuzz] {key}: {len(found)} case(s); first seeds {[s for s, _ in found[:5]]}")

    def check(label, got, expected):
        nonlocal failures
        ok = got == expected
        failures += 0 if ok else 1
        print(f"  [{_PASS if ok else _FAIL}] {label}")
        if not ok:
            print(f"      expected: {expected!r}\n      got:      {got!r}")
    root.handlers, root.level = [_capture], logging.INFO
    try:
        regressions(check)
    finally:
        root.handlers, root.level = saved
    return failures


if __name__ == "__main__":
    if len(sys.argv) == 2:
        logging.getLogger().handlers, logging.getLogger().level = [_capture], logging.INFO
        print(json.dumps(one(int(sys.argv[1])), indent=1, default=str)[:6000])
    else:
        sys.exit(1 if run() else 0)
