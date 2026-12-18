# Changelog

Release history for `kube-resource-updater`. Pending work lives in [ROADMAP.md](ROADMAP.md).

---

## 0.5.9 — the webhook keeps resources it does not manage (2026-12-18)

### Fixed

- The admission patch replaced a container's whole `requests` and `limits` with the cpu and
  memory of the ResourceOverride, so every other key of the pod template was lost at admission:
  a pod under the webhook ran without its `ephemeral-storage` request and limit, and without
  any `hugepages-*` or extended resource (`nvidia.com/gpu`) it declared. The patch now carries
  those keys over from the template. cpu and memory behave as before, including the removal of
  a template CPU limit under `emitCpuLimits: false`.

### Upgrade notes

- Pods already admitted keep what they got; the template's unmanaged keys return at the next
  pod creation. No value or CRD change.

---

## 0.5.8 — the webhook knows its own names (2026-12-17)

### Fixed

- The chart did not tell the webhook the names of its own Service, MutatingWebhookConfiguration
  and serving-cert Secret, so the process used the names of a release called
  `kube-resource-updater`. With any other release name:
  - `webhook.tls.mode: existingSecret`: every start logged a false
    `[webhook-cert] mounted cert has no DNS SAN '…'` warning about a Service that does not exist.
  - `webhook.tls.mode: self` (the default): the generated certificate carried the SAN of that
    non-existent Service and the caBundle patch targeted a MutatingWebhookConfiguration that the
    webhook's RBAC does not grant, so the apiserver had no certificate it could verify.
  The Deployment now sets `WEBHOOK_SERVICE`, `WEBHOOK_MWC` and `WEBHOOK_CERT_SECRET`
  (`<webhook fullname>-cert`). A release named `kube-resource-updater` renders the same three
  names as before, so nothing changes for it.

---

## 0.5.7 — quieter webhook log (2026-12-17)

### Fixed

- The webhook wrote an access-log line for every kubelet probe (`/healthz`, `/readyz`) and every
  Prometheus scrape (`/metrics`): about 10 MB per pod every 17 hours, and nothing else in the log
  most of the time. The container log rotated on that alone, so the `[rollout]` and autoscaler
  lines of a sync were gone from `kubectl logs` a few hours later. The ops server (the plain-HTTP
  port) no longer writes an access log. The admission server keeps its own: one line per admission
  request.
- In `writebackMode: direct`, a held workload that has no ResourceOverride in the cluster was
  logged as "not applied — held, …; the committed CR is left as it is". There is no CR in that
  case. The line now ends with "none exists yet, so its pods keep the values of the workload
  spec"; with a CR in the cluster it reads as before.

---

## 0.5.6 — cpu peak check removed (2026-12-16)

### Removed

- The cpu peak check of 0.5.5 in the idle-HPA headroom rule (query kind `cpu_peak`, the `peak` /
  `peak_request` fields of the decision record's `hpa` stage). Measured on live clusters, the
  highest 1-minute average across a workload's pods does not predict a scale-out: pods starting
  up averaged several times the scale point (612m against 90m in one case) with the autoscaler
  staying at minReplicas every time, because a HorizontalPodAutoscaler leaves a starting pod's cpu
  out. The check therefore raised requests that had run for days without a scale-out, back toward
  the manifest's. The headroom rule is the percentile one again, and the scale-out floor
  (`hpaScaleOutFloorWindow`), which reacts to a scale-out that really happened, is unchanged.

---

## 0.5.5 — scale point kept above the cpu peak (2026-12-16)

### Fixed

- The first cut of a cpu request under an HPA could itself cause a scale-out. In `hpaMode: adjust`
  the idle-HPA headroom rule lets the scale point drop while `bound% x request` stays
  `hpaScalePointHeadroom` above the usage, and that usage is a percentile (p90 by default), which
  hides short bursts: the new scale point could sit below a burst the workload had in the last
  days, the HPA scaled out on the next one, and only the following sync's scale-out floor pinned
  the request back. The rule now also reads the peak of the HPA's own signal, the highest average
  cpu across the workload's pods over `hpaScaleOutFloorWindow`
  (`max_over_time(avg by(namespace)(max by(namespace, pod, container)(rate(container_cpu_usage_seconds_total{...}[1m])))[<window>:1m])`,
  query kind `cpu_peak`), and keeps the request at the larger of the percentile headroom's and
  `ceil(peak x 100 / bound)`. No margin is added to the peak (the HPA's tolerance is the margin);
  the ceiling (the request that restores the anchored scale point) and the bounds on a headroom
  raise (`maxChangePercent`, `shrinkOnly`, the request deadband) are unchanged. Cpu only,
  HorizontalPodAutoscalers and adapter-generated autoscalers alike; read only when the headroom
  rule applies, the usage is known and no container of the scope is held this sync. When the peak
  cannot be read the sync logs it at INFO and checks the percentile alone. The `[hpa]` line names
  the peak when it set the request, and the decision record's `hpa` stage carries `peak` and
  `peak_request`. No new setting: `hpaScaleOutFloorWindow` now governs this check too (`"0"` /
  `"off"` turns both off), and `hpaHeadroomLoadSignal: "false"` turns it off as well.

- A hold recorded at the apply-threshold step always said "no container change reaches the apply
  thresholds", also when an earlier step had already put the wanted values back at the live ones.
  The `[apply-threshold]` line and the stage's `detail.reason` now name what left nothing to
  write: `in cooldown: the current values are kept`, `the autoscaler step moved the request back
  to within the apply thresholds of the current one`, or the plain deadband text. The outcome
  stays `held` / `apply_threshold`.

---

## 0.5.4 — autoscaler re-admitted when its CR changes (2026-12-16)

### Fixed

- A changed `spec.hpa` did not reach the live autoscaler. The webhook applies the CR's targets
  only while the apiserver admits the autoscaler (its create or update), so a CR change alone left
  the old target in force until something else wrote the object: a CR carrying a memory target of
  58 sat next to an HPA still at 90, and the scale point the sync anchored was not the one in
  effect. With `webhook.hpa.enabled` the webhook now re-admits the autoscaler itself. When a
  ResourceOverride with `spec.hpa` is added or modified, and once for every CR at webhook startup
  (so existing drift is repaired by the upgrade), it reads the autoscaler the CR names and, when
  admission would rewrite a target on it, PATCHes the annotation
  `kube-resource-updater.io/hpa-readmitted-for: <CR uid>/<generation>` on it. The apiserver
  re-admits the object through the `autoscalers.kube-resource-updater.io` webhook entry, which
  writes the targets; the touch itself never writes `spec`. An autoscaler already at the CR's
  targets, one with `kube-resource-updater.skip: "true"`, and an HPA a scaler generated are not
  touched. Autoscalers are handled one at a time, 0.2s apart, 2s after the CR event. With several
  webhook replicas the first touch makes the targets equal and the others skip; two touches sent
  at once are separated by `resourceVersion` (409, one re-read). After the touch the autoscaler is
  read again: INFO with old → new, or one WARNING per CR generation when the targets still differ
  (the autoscaler entry has `failurePolicy: Ignore`), with no retry until the CR changes. A missing
  autoscaler, 403, a second 409 or a transport error is a WARNING. `config.dryRun` logs
  `DRY RUN: would re-admit ...`; a namespace the namespace policy does not select is skipped.
  New value `webhook.hpa.readmitOnChange` (default `true`, only with `webhook.hpa.enabled`); the
  webhook ClusterRole gains `get` + `patch` on `horizontalpodautoscalers.autoscaling` and on the
  resources of the adapters in `config.hpaAdapters`, rendered only when both are on. New metrics
  `resource_updater_webhook_hpa_readmitted_total{kind}`,
  `resource_updater_webhook_hpa_readmit_still_differs_total{kind}`,
  `resource_updater_webhook_hpa_readmit_errors_total{reason}` and
  `resource_updater_webhook_hpa_readmit_queue_depth`.

---

## 0.5.3 — autoRollout skips restarts already in effect (2026-12-16)

### Fixed

- autoRollout restarted workloads whose pods already ran the CR's values. A CR the webhook sees
  for the first time has no previous version to compare with, so on a fresh install every CR the
  first sync wrote restarted its workload, including those whose CR requests equalled the pod
  template's: a rolling restart that changed nothing. Before scheduling a restart the webhook now
  lists the workload's pods (`spec.selector.matchLabels`) and skips it when every running pod
  (not terminating, phase not `Succeeded` / `Failed`) has every container the CR names with every
  `requests` / `limits` value the CR sets, compared by quantity (`100m` == `0.1`). Keys the CR
  does not set are ignored; pod status is not read. Zero running pods, a selector without
  `matchLabels`, or a failed pod listing (WARNING) restart as before. A restart still pending for
  an earlier change of the same CR is withdrawn. The in-place resize fallback is not affected.
  Logged at INFO (`[rollout] ... already in effect on all N running pods, no restart`;
  `DRY RUN: would skip ...` in dry run) and counted in the new
  `resource_updater_webhook_rollout_skipped_already_in_effect_total{kind}`. The chart now grants
  the webhook `get`/`list` on `pods` whenever `webhook.autoRollout.enabled` is on (before, only
  with `webhook.inPlaceResize.enabled`).

---

## 0.5.2 — HPA scale-out floor (2026-12-16)

### Fixed

- `hpaMode: adjust` could lower a cpu request until the HPA scaled out, then raise it back, in a
  loop. The headroom check reads a percentile of the usage, but the HPA reacts to bursts that
  percentile does not show; with the request cut (say 100m to 50m at a 90% target) those bursts
  scaled the HPA from 2 to 4-8 replicas, each extra pod idling at its own baseline kept the
  average up, and once the replicas returned to minReplicas the request was lowered again. New
  scale-out floor: for the cpu metric of an autoscaling/v2 HPA, when the HPA ran more replicas
  than `minReplicas` in the last `hpaScaleOutFloorWindow` (kube-state-metrics'
  `kube_horizontalpodautoscaler_status_current_replicas`), the cpu request is not lowered below
  the request the scale point was anchored on, and is raised back toward it within
  `maxChangePercent`. It never goes above that anchored request. When the replica history cannot
  be read the cpu request is not lowered that sync. Memory is not floored; a scale-out driven by
  memory also floors cpu. New setting `hpaScaleOutFloorWindow` (default `7d`, `"0"` / `"off"`
  turns it off; config, `HPA_SCALE_OUT_FLOOR_WINDOW`, namespace / workload annotation), new request
  actions `raised-for-scale-out` / `held-for-scale-out` / `held-scale-out-unknown`, and a new HPA
  outcome `scale_out_floor`.

---

## 0.5.1 — HPA headroom from workload load (2026-12-15)

### Fixed

- `hpaMode: adjust` lowered a cpu request below what the HPA needs when load is uneven across pods.
  The idle-HPA headroom check compared the scale point with a per-container percentile of the pod
  samples, but the HPA scales on the average across pods at each instant: with one hot pod and the
  others near idle the check passed, the request dropped, and the HPA scaled out. For cpu the check
  now uses the workload load at minReplicas: the request percentile of the usage summed across the
  workload's pods (`max by(namespace, pod, container)` first, so a restarted pod's duplicate cAdvisor
  series is counted once), divided by the autoscaler's `minReplicas`, never less than the per-pod
  usage. Only the workload's own pods are summed: the pod regex follows the workload kind
  (`<name>-<hash>-<5>` for a Deployment, `<name>-<ordinal>` for a StatefulSet, ...), so another
  workload sharing the name prefix is not counted. Memory keeps the per-pod usage: a pod's working
  set does not shrink when the load is spread over more pods. The query runs only when the headroom
  rule applies and no container of the scope is held this sync; when it fails the per-pod usage is
  used and the log says so. New setting `hpaHeadroomLoadSignal` (default `true`; config,
  `HPA_HEADROOM_LOAD_SIGNAL`, namespace / workload annotation) turns it off.
- The headroom raise was capped at the current request, so it could stop a drop but never give an
  HPA stuck above minReplicas the scale point it needs to scale back in. It may now go above the
  current request, up to the request that restores the anchored scale point at the bound, and still
  within `maxChangePercent`, growOnly / shrinkOnly and the request deadband. This holds for the
  memory of a container with a fresh OOM or a sticky OOM floor too: the OOM exemption from those
  bounds covers the OOM-driven value only, and a bounded raise never drops below it.
- The `[hpa]` line said "request raised so the scale point stays X% above observed usage" even when
  the request did not move. It now gives the real move (`raised 280m -> 330m`, `held at 70m`), the
  usage and which signal it came from, and why a raise stopped short (`capped by maxChangePercent`,
  `shrinkOnly`, `kept by hpaRequestDeadbandPercent`, or the anchored scale point).

---

## 0.5.0 — In-place pod resize (2026-12-15)

### Added

- In-place pod resize (`webhook.inPlaceResize.enabled`, off by default). When a ResourceOverride
  changes, the webhook resizes the running pods of an opted-in workload through the `pods/resize`
  subresource (Kubernetes 1.35+ GA) instead of restarting them, so singletons, StatefulSets and JVMs
  get the new requests without a restart. Opt-in per workload with the
  `kube-resource-updater.inPlaceResize` annotation (workload > Namespace > `defaultEnabled`), like
  autoRollout. Requests and limit increases (an OOM bump reaches the pod at once); limit decreases
  only with `webhook.inPlaceResize.limits`, else they wait for the next restart; the target is computed by the
  admission code itself; the QoS class never changes; containers with a `RestartContainer` resize
  policy are skipped unless `allowRestartContainer`. Only pods the mutating webhook would admit are
  resized (its namespaceSelector and objectSelector are passed to it). A workload opted in here is
  not restarted on a CR change: it falls back to the autoRollout restart (when enabled for it) only
  for pods the kubelet reports `Infeasible` or a change that cannot be applied in place. Needs
  Kubernetes 1.33+: the chart checks the version and the webhook checks for `pods/resize` at start.
  Upgrade note: `helm template` without a cluster uses the Helm client's built-in Kubernetes
  version; on Helm 3 clients where that is older than 1.33, rendering with
  `webhook.inPlaceResize.enabled: true` fails unless `--kube-version` or
  `webhook.inPlaceResize.skipKubeVersionCheck: true` is passed (Argo CD passes the cluster's
  version). Paced per workload
  (`maxConcurrent`, `podIntervalSeconds`, debounce), one resize per pod across webhook replicas
  (`resourceVersion`-guarded PATCH), never on webhook start. RBAC (`pods` get/list, `pods/resize`
  patch) is rendered only when enabled. New metrics `resource_updater_webhook_inplace_resized_total`,
  `resource_updater_webhook_inplace_fallback_total` and two gauges; `explain` prints the decision.

### Fixed

- A workload in cooldown (or held by the health gate) logged a WARNING per autoscaled resource,
  "observed usage of the pod's containers is unknown, so the scale-point headroom cannot be
  checked". Those containers skip the Prometheus fetch on purpose, so the unknown usage is expected,
  and the request was already held. It is now one INFO line saying the usage was not queried. A
  usage that should have been read and came back empty is still a WARNING, and the request is held
  in both cases as before.
- The `[oom-bump]` log, the `oom-boost-history` annotation and the decision record named the limit
  the pipeline held before the bump as the bump's origin, which under `keepLimits` and
  `raiseLimitsIfNeeded` is the pod template's. After a first bump the container runs with the bumped
  limit, so the second bump read `384Mi → 864Mi` for a container killed at 576Mi. The origin is now
  the limit the container ran with (`576Mi → 864Mi`); the log adds `(pre-bump 384Mi)` when the two
  differ, and the decision record keeps it as `pre_bump_bytes`. The written limit and the sticky
  floor are unchanged. The `trap=` field of the log is gone, since it is now the origin itself.

---

## 0.4.4 — Rollout on selector change (2026-12-15)

### Fixed

- The auto-rollout ignored a ResourceOverride whose selector changed while its resources did not. The
  0.4.3 selector fix corrects such a CR from a label its pods never carried to one they do: its
  resources were never applied, yet the workload was not restarted and kept running on the old
  values until its next unrelated restart. The rollout change signature now covers the selector too.

## 0.4.3 — CR selector from labels the pods carry (2026-12-15)

### Fixed

- A workload whose pods carry none of `app.kubernetes.io/{instance,name,component}` (a chart using
  `run:` or `app:`) got a ResourceOverride selecting `app.kubernetes.io/name: <workload>`, a label its
  pods never have: the webhook matched no pod, so the recommendation was never applied and the
  auto-rollout never restarted the workload, with nothing in the logs. The selector now falls back to
  the workload's own `spec.selector.matchLabels` (then the template's stable labels for a CronJob),
  and the old guess is used only when the pods really carry it. Existing CRs get the corrected
  selector on the next sync.

## 0.4.2 — Throttle signal after restarts, quieter logs (2026-12-15)

### Fixed

- Throttle-aware CPU never got a signal right after a container restart. cAdvisor exports the
  old and the new container of a pod side by side for a few minutes (they differ only in `id`),
  and the unaggregated `/ on(namespace, pod, container)` in the throttle ratio then failed the
  whole query with "found duplicate series for the match group" (a 422 from Mimir), on every
  sync whose window held a restart. Both operands are now summed per (namespace, pod, container)
  before the division.
- The tool's own state annotations (`kube-resource-updater.io/rolled-for` on a rolled-out
  workload) were logged as "unknown annotation ... typo?" on every sync. Keys under
  `kube-resource-updater.io/` are skipped by the configuration-annotation parser.
- A held workload was logged as `[DRY RUN] would apply ... (created)` on a live release. A workload
  with nothing to write this sync (every container held by a sample-quality gate with no committed CR
  to preserve, no recommendation computed, or a build error) is carried forward as a placeholder that
  is flagged `dryRun` internally only so the write-back leaves it alone, and that flag leaked into the
  log. Direct mode now logs `[direct] ResourceOverride <ns>/<name> not applied — held, <container>:
  <hold reason>; the committed CR is left as it is` (prefixed `[DRY RUN]` only when the run is a dry
  run), and gitops mode logs a `[webhook] ns=... not written — ...` line instead of counting it in the
  `[DRY RUN] webhook mode` summary. Real dry runs and real applies log exactly as before.

---

## 0.4.1 — Auto-rollout opt-in visibility (2026-12-10)

No behaviour change by default: with `webhook.autoRollout.defaultEnabled` unset, exactly the
same workloads are restarted as before.

### Added

- **`webhook.autoRollout.defaultEnabled`** (chart, default `false`; webhook env
  `WEBHOOK_AUTO_ROLLOUT_DEFAULT_ENABLED`): the release-wide default of the auto-rollout opt-in,
  for workloads whose Namespace and workload do not set `kube-resource-updater.autoRollout`.
  It replaces the hard-coded `false`. An annotation `"false"` on a Namespace or workload still
  opts out. The chart fails when it is `true` while `webhook.enabled` or
  `webhook.autoRollout.enabled` is off, where it would do nothing.
- **Not-opted-in changes are no longer silent.** With the machinery on, a ResourceOverride
  change that restarts nothing because the workload is not opted in logs one INFO line per CR
  generation (`[auto-rollout] <ns>/<kind>/<name>: override changed but auto-rollout is not
  enabled for this workload (...)`) and counts
  `resource_updater_webhook_rollout_skipped_not_opted_in_total{kind}`.
- **`explain` says whether a CR change restarts the workload**: machinery off, enabled or not
  enabled, and which layer decided (workload annotation, Namespace annotation, release default).
  Text output only; `--json` is unchanged. The chart passes `autoRolloutEnabled` /
  `autoRolloutDefaultEnabled` to the sync's ConfigMap for this and for the MR footer, which
  now resolves with the release default too.

### Fixed

- **Docs said `webhook.autoRollout.enabled` was the cluster-wide default of the opt-in.** It
  only turns on the machinery (watcher + RBAC); a workload is restarted only when opted in by
  annotation (workload > Namespace). values.yaml, the chart README, the README and the
  reference now say so and show how to opt in.

---

## 0.4.0 — Memory safety and throttle-aware CPU (2026-12-10)

Everything below is opt-in and off by default: a bare upgrade renders the same ResourceOverrides.
The failure it answers: a workload stabilises, the 7-day limit window forgets a peak, the limit
shrinks back, and the next peak is an OOM. No upgrade steps; the new annotations
(`oom-decay-backoff.*`, `throttle-*`) are written only by the features that own them, and
`oomFloorReset` now clears them too.

### Added

- **`memPeakWindow`** (env `MEM_PEAK_WINDOW`, default `""` = off, e.g. `30d`) and
  **`memPeakMargin`** (env `MEM_PEAK_MARGIN`, default `0.10`): the emitted memory **limit** is
  never below `max_over_time(working_set[memPeakWindow]) x (1 + memPeakMargin)`. The request is
  not touched. The query is a subquery at the scrape interval x 20, so a 30-day sweep stays
  cheap; a window longer than the Prometheus retention uses the history that exists and the
  decision record reports the coverage; no data means no floor, never a failed sync. Only for a
  computed limit (not under `keepLimits` / `raiseLimitsIfNeeded`); `maxMemoryLimitMi` and
  `shrinkOnly` still win.
- **`memNearMissPercent`** (env `MEM_NEAR_MISS_PERCENT`, default `0` = off, e.g. `95`) and
  **`memNearMissSignal`** (env `MEM_NEAR_MISS_SIGNAL`, `rss` (default) or `working_set`): memory
  that reached that share of the memory limit the pods ran with, inside `memRequestWindow`,
  is a soft OOM and takes the OOM bump. The default measure is `container_memory_rss`, not the
  working set: page cache is reclaimable and never OOMs, and a cache-heavy container would
  otherwise ratchet its own floor. The ratio is a subquery at the scrape interval x 4: the same `oomBumpFactor`, the same sticky `oom-floor`, an
  `oom-boost-history` line tagged `near-miss`, the same runaway-bump cap, no crash needed. The
  ratio is evaluated step by step against the limit in force at that step
  (`kube_pod_container_resource_limits`, else cAdvisor's `container_spec_memory_limit_bytes`).
  The time of the last step at or above the threshold is the dedupe key in `oom-last-event`, so
  one near-miss bumps once; a kill and its near-miss are one event; a near-miss the sticky floor
  already covers adds nothing. A startup warning fires for a threshold at or under
  `100 / (1 + memLimitMargin)`, where a limit this tool sized itself already sits.
- **`oomFloorDecayDays`** (env `OOM_FLOOR_DECAY_DAYS`, default `0` = never) and
  **`oomFloorDecayStepPercent`** (env `OOM_FLOOR_DECAY_STEP_PERCENT`, default `10`): after that
  many days without an OOM or near-miss the sticky `oom-floor` steps down by at most that
  percentage per sync, never below the long peak bound nor the value the sync computed (a step
  that would reach it removes the floor). Each new OOM or near-miss doubles the delay, stored as
  `oom-decay-backoff.<container>` (2, 4, 8; capped at 8x). The decay is **time-based**:
  **`oomFloorDecayStepIntervalHours`** (env `OOM_FLOOR_DECAY_STEP_INTERVAL_HOURS`, default `24`)
  is the least time between two steps (stamp `oom-floor-decayed-at.<container>`), so a 6-hour
  CronJob decays one step per day. A floor flagged `oom-investigation-required` never decays.
- **`cpuThrottleThresholdPercent`** (env `CPU_THROTTLE_THRESHOLD_PERCENT`, default `0` = off, e.g.
  `10`), **`cpuThrottleBumpFactor`** (env `CPU_THROTTLE_BUMP_FACTOR`, default `1.25`) and
  **`cpuThrottleFloorDecayDays`** (env `CPU_THROTTLE_FLOOR_DECAY_DAYS`, default `0`): when the p95
  over `cpuLimitWindow` of `rate(container_cpu_cfs_throttled_periods_total) /
  rate(container_cpu_cfs_periods_total)` exceeds the threshold and a CPU limit is emitted, the CPU
  limit is raised by the factor from the limit the pods run with, as a sticky
  `throttle-floor.<container>` (with `throttle-last-event` and, when the decay is on,
  `throttle-decay-backoff`). The ratchet is bounded: **`cpuThrottleMaxBumps`** (env
  `CPU_THROTTLE_MAX_BUMPS`, default `3`) bumps in a row without the throttling clearing
  (`throttle-bumps.<container>`) stop the bumping and flag the container
  `throttle-investigation-required` (WARNING `[cpu-throttle-capped]`, cleared by `oomFloorReset`);
  and a bump needs the container to use at least 80% of its limit (p95 CPU usage over the same
  steps): throttled while idle is a burst artifact a bigger quota does not cure (`low_usage`). A
  bump is recorded only when it raised the limit this sync computes. A startup warning asks for
  `maxCpuLimitM` (and `maxMemoryLimitMi` for the near-miss). p95 rather than "time above the threshold" because they are the same
  test, in the unit operators read (documented). Throttling seen under a lower limit than the
  floor is not counted again, so a bump the pods have not rolled to is not compounded. Not
  applicable (reported, nothing queried) when no CPU limit is emitted (`emitCpuLimits: false`, a
  CPU limit policy other than `compute`).
- Every key above: ConfigMap key and env var, chart value (`values.yaml`, `values.schema.json`,
  chart README), per-namespace and per-workload annotation
  (`kube-resource-updater.<key>`, malformed values ignored with a warning), an `[override]` log
  entry, and the startup validation.
- **Decision records:** six stages in the clamp order, `mem_near_miss` (2a), `oom_floor_decay`
  (3a), `mem_peak_floor` (3b), `cpu_throttle_bump` (3c), `cpu_throttle_decay` (3d) and
  `cpu_throttle_floor` (3e), shown by `explain` with what they measured and decided; a new
  `inputs.safety` object; `inputs.oom.event.kind` (`oom` or `near-miss`).
- **`resource_updater_sync_safety_signals{namespace, signal, result}`**: what each feature did for
  how many containers in the last run, a fixed vocabulary per signal. Log tags `[mem-peak]`,
  `[floor-decay]`, `[cpu-throttle]`, `[cpu-throttle-suppressed]`; the existing `[oom-bump]` line
  says `near-miss at N% of the limit` when it was one.

- **Safety queries run in the worker pool, under a time budget.** Before the per-workload pass,
  every safety query is issued four at a time and cached; **`safetyQueryBudgetSeconds`** (env
  `SAFETY_QUERY_BUDGET_SECONDS`, default `600`, `0` = none, global only) bounds the whole phase:
  the remaining containers get no signal, with one warning, and the sync carries on. A safety query
  that fails or times out is never recorded as a Prometheus error of its namespace, so it cannot
  hold back pruning. The cost per container is estimated in docs/reference.md.
- **`oomFloorReset` stamps `oom-reset-at`** on the CR, and a near-miss (and throttle evidence)
  older than it, or older than the CR's `creationTimestamp` for a container the CR has no record
  of, is ignored: the 8-day window still holds the history that was just discarded.
- **Annotation keys stay valid.** One function builds every per-container key; a container name that
  does not fit after the prefix (`throttle-investigation-required.` is 32 characters) is cut and
  followed by 8 hex digits of its SHA-1. A name that fits keeps its historical key, so existing CRs
  read back unchanged. (A container name over 44 characters already produced an invalid
  `oom-boost-history.<container>` key before.)

### Behaviour of the new safety increases

- Placed in the one clamp order (docs/reference.md): near-miss before the OOM bump, decay before
  the sticky floor, the peak and throttle floors after it, all before `growOnly` / `shrinkOnly`.
- Never held by the apply thresholds (reason `<container>: memory-peak-driven`, `throttle-driven`,
  or `OOM-driven` for a near-miss), including the hold path, which applies the peak and throttle
  floors to the kept live values.
- Never cut by `maxChangePercent`: a near-miss bump is exempt upward like an OOM bump; the peak
  and throttle floors are put back after the cap.
- `shrinkOnly` takes a near-miss or throttle bump back (no floor, `[oom-bump-suppressed]` /
  `[cpu-throttle-suppressed]`, and the decision record's `cpu_throttle_bump` / `mem_near_miss`
  stage is not FIRED, result `suppressed`); the `max*` ceilings cap them.
- A real OOM event that was already handled no longer hides a newer near-miss.
- Fix (found by the fuzz, pre-existing for sticky OOM floors): under `raiseLimitsIfNeeded` with no
  template limit, the HPA step's re-settle seeded the limit from the OOM floor and the ceilings then
  lowered the request to it (2000Mi to 320Mi under `growOnly`). The limit now follows the request
  there; `keepLimits` still clamps the request to the kept limit. The fuzz models the HPA step's
  "OOM safety wins" exactly: the memory request of a container with a fresh event or a floor may
  go up past growOnly / shrinkOnly / maxChangePercent, never down past them.
- The decay does not run in the sync of a new event, on cooldown / hold / cold-start values, with
  no event time on the CR, or under a `keepLimits` / `raiseLimitsIfNeeded` memory policy.

### QA

- New section `section_memory_safety_and_throttle` (PromQL shapes, each stage, hold and deadband
  semantics, decay sequences, backoff, annotations, records, explain, metrics, chart); the seeded
  fuzz draws the new knobs and signals from a stream of their own (older seeds keep their world) and
  asserts the floors against what the CR records, near-miss deduplication, and a 160-day decay world
  per ten seeds (floors only go down, never below the bound, no oscillation, a fixed point).

---

## 0.3.2 — Multi-release safety (2026-12-10)

Fixes found while designing a two-release install on one cluster (one dry-run release for some
namespaces, one live release for others), plus two chart options for running the webhook with
a small blast radius.

### Upgrade note: the owner label

Every `ResourceOverride` the tool writes now carries `kube-resource-updater.io/owner:
<releaseName>.<releaseNamespace>` (hashed when it would exceed 63 characters). The chart
passes both names through the ConfigMap (`releaseName` is new next to `releaseNamespace`), so
chart and image must be upgraded together. A ConfigMap without `releaseName` (image bumped
first, image-only bump, chart rollback) leaves the tool without an identity: it then deletes
only CRs that carry no owner label and only inside the namespaces it selects (never
cluster-wide), never deletes or relabels one that carries an owner, and logs one WARNING per
run.

- **Keep the identity of a renamed, reinstalled or moved release.** The owner is derived from
  the release name and namespace, so renaming the release or moving it to another namespace
  makes every CR it wrote look foreign: each is skipped with an ERROR, the sync exits 1, and
  `owner_conflicts` shows in the run summary and in `resource_updater_sync_apply_results`.
  Set `config.owner` to the value the CRs already carry, or list the former value in
  `config.adoptOwners` (CRs carrying it are relabelled to the current owner and pruned when
  orphaned, only inside the selected namespaces), or relabel by hand with `kubectl label
  resourceoverride <name> -n <namespace> kube-resource-updater.io/owner=<new> --overwrite`.

- **CRs written by 0.3.1 or earlier carry no owner.** A release adopts an ownerless CR only
  when its namespace is selected by that release right now: the next sync re-applies the CRs it
  keeps (a label-only apply per CR: no resource change, so no `ResourcesUpdated` Event, and one
  INFO line with the count) and prunes the orphans in that selection as before. A CR it keeps
  but has no entry for this sync (held, no Prometheus data) gets the label by a label-only
  patch. An ownerless CR in a namespace the release does not select is never pruned and is
  reported in a WARNING (`N legacy ResourceOverride(s) without an owner label outside the
  selection are left alone`, also when the selection is empty): delete or relabel it. In
  gitops mode the committed docs gain the same label once (one commit, or one MR, on the
  first sync after the upgrade).
- **A single release changes nothing else:** its CRs are all ownerless until the first sync,
  then all stamped, and prune behaves as before.
- If you ran two 0.3.1 releases that overlap on a namespace, give them disjoint selections
  before upgrading: a release now skips (with an error, and exit 1) a CR that carries another
  release's owner instead of applying over it.

### Fixed

- **Two releases in one cluster no longer delete each other's ResourceOverrides.** Direct-mode
  orphan pruning listed every `managed-by: kube-resource-updater` CR cluster-wide, so a release
  deleted the CRs of the other release's namespaces on every sync. Prune, and the "managed CRs
  remain" warning, now consider only CRs carrying this release's owner (plus, for the upgrade,
  ownerless CRs inside the release's selection). gitops mode never pruned across releases (each
  release prunes inside its own `crWriteback.path`); a file carrying another release's owner is
  now also kept when two releases share a path. The validating webhook was already
  release-agnostic and stays so: a CR overlapping another release's CR in the same namespace is
  rejected. Documented in docs/reference.md, "Two releases in one cluster" (the second release
  sets `crds.install: false`).
- **autoRollout with two or more webhook replicas restarted a workload once per replica.**
  Each replica handled the CR watch event. Before stamping `restartedAt`, a replica now reads
  the workload and PATCHes `kube-resource-updater.io/rolled-for: <CR uid>/<generation>` with
  the restart, guarded by the `resourceVersion` it read. The replica that wins restarts; the
  others get a `409`, re-read, see the marker and skip. The marker is a per-CR `uid/generation`
  map merged on write, so a lagging replica never restarts for, or overwrites, an older
  generation, and a replica that saw only some of the workload's CRs is covered by a marker
  written for all of them (residual: one extra rollout when a replica fires for CR 1 alone
  just before another fires for CRs 1 and 2). One CR change is one rollout, with no new
  infrastructure and no new RBAC (a Lease per workload would have needed both). New
  counter `resource_updater_webhook_rollout_deduplicated_total{kind}`.

### Added

- **`config.owner`** and **`config.adoptOwners`** (env `RELEASE_OWNER`, `ADOPT_OWNERS`; schema
  validated, label-value syntax): keep or hand over the identity of a renamed, reinstalled or
  moved release (see the upgrade note). New `owner_conflicts` count in the run summary and in
  `resource_updater_sync_apply_results{result="owner_conflicts"}`.
- **`webhook.topologySpreadConstraints`** (list, default `[]`) on the webhook Deployment. A
  constraint without its own `labelSelector` gets the webhook's pod selector. Example in
  `values.yaml`: spread over nodes (hard) and zones (soft), with `matchLabelKeys:
  [pod-template-hash]` (Kubernetes 1.27+) so a rolling update cannot wedge a hard constraint. The sync CronJob already had the
  top-level `topologySpreadConstraints`.
- **`webhook.restrictToSelectedNamespaces`** (default `false`): renders a
  `kubernetes.io/metadata.name In [...]` expression from `config.includeNamespaces` into the
  webhook's namespaceSelector, so a defect in the webhook cannot reach an unselected namespace.
  Needs a non-empty `includeNamespaces` of plain names and `defaultEnabled: false`, else the
  render fails with a clear message. Namespaces opted in only by annotation are not reached by
  the webhook in this mode. `webhook.namespaceSelector` itself was already configurable and its
  default is unchanged.

---

## 0.3.1 — Live dry-run fixes (2026-12-10)

Fixes from the first live dry-run on two staging clusters. No upgrade steps; the new
`config.scrapeInterval` and the new decision-record fields are additive.

### Fixed

- **A down OTLP collector no longer logs `ERROR` on every run.** When the collector is
  unreachable (scaled to zero at night, say) the OpenTelemetry SDK logged
  `ERROR Failed to export span batch due to timeout, max retries or shutdown.` and two
  `WARNING Transient error ...` lines through the root logger, which trips log-based
  alerting. The SDK's `opentelemetry.*` records now go to `DEBUG`, and the run emits **one**
  tool `WARNING`, `[telemetry] traces not exported: collector <scheme://host:port>
  unreachable (N batches dropped)`: at the end of a sync, and at most once per hour in the
  webhook. A collector that answers but refuses the export reports `returned HTTP <code>`
  instead of `unreachable`. The line never carries a header, a credential, or a URL path
  or query. Telemetry still never fails or slows a run.
- **The `[max-change]` log line no longer reads as "current to new".** It said
  `change capped at N% of the current values (req=<wanted> -> req=<capped>)`, and operators
  read the arrow as current to new. It now reads `(wanted req=... lim=... -> capped req=...
  lim=..., current req=... lim=...)`.
- **Decision records: `request_delta_ratio` / `limit_delta_ratio` are no longer `null` on a
  first write.** They were computed against the live ResourceOverride, which does not exist
  yet on a first write, even though the pod template's values are known. They are now
  computed against the new `baseline_*` fields (below).

### Added

- **`config.scrapeInterval`** (env `PROMETHEUS_SCRAPE_INTERVAL`, chart value
  `config.scrapeInterval`, schema-validated): the cAdvisor scrape interval, e.g. `"10s"`.
  Prometheus-compatible backends without `/api/v1/targets` and `/api/v1/status/config`
  (multi-tenant long-term stores) failed detection with a `WARNING` on every run and fell
  back to 15s while the real interval may differ. When set, the tool makes no detection call
  and logs no warning. A duration between 5s and 2m; anything else, including a number
  without a unit, fails at startup and at `helm template`. Empty (default) detects it as
  before. Global only: no per-namespace or per-workload annotation.
- **Decision records: `baseline_request`, `baseline_limit`, `baseline_source`** (additive;
  the schema stays `kru.decision/v1`). The baseline is what the change is measured against:
  the live ResourceOverride (`live_cr`), else the pod template's values (`template`), else
  nothing (`none`). `current_request` / `current_limit` keep their meaning (the live CR only,
  `null` on a first write).

---

## 0.3.0 — Namespace selection, recommendation controls, HPA-aware sizing and observability (2026-12-10)

### Upgrade notes

**`crds.install` now defaults to `true`.**
Until now the `ResourceOverride` CRD rendered only with `webhook.enabled: true`. It now
renders whenever `crds.install` is true (the default), including CronJob-only installs.
If you applied the CRD by hand (or from another release) and the release has the webhook
off, the upgrade fails with "exists and cannot be imported into the current release".
Pick one before upgrading:

- keep owning it yourself: set `crds.install: false`; or
- let the release adopt it (replace `kube-resource-updater` with your release name and
  namespace):

```bash
kubectl annotate crd resourceoverrides.kube-resource-updater.io \
  meta.helm.sh/release-name=kube-resource-updater \
  meta.helm.sh/release-namespace=kube-resource-updater --overwrite
kubectl label crd resourceoverrides.kube-resource-updater.io \
  app.kubernetes.io/managed-by=Helm --overwrite
```

Installs with the webhook on already had the CRD from the chart and need nothing. The CRD
keeps `helm.sh/resource-policy: keep`, so `helm uninstall` still never deletes it.

**A sync against an unreachable or empty Prometheus now fails up front.**
The empty-tenant guard aborts the sync with exit code 1 (nothing is written)
instead of warning per container. Set `config.prometheusSanityQuery: ""` to
disable the check, for example for a backend that lacks the default series.

### Added

**Apply thresholds (`config.minCpuChangeM`, `minCpuChangePercent`,
`minMemoryChangeMi`, `minMemoryChangePercent`).** A deadband against noisy
MRs: a workload's `ResourceOverride` changes only when, for at least one
container, a CPU request/limit moves by at least the unit **and** the percent
threshold, or a memory request/limit does (inclusive; the percent is of the
larger of the live and new values, so a move and its reverse count alike);
otherwise every container keeps its live values. Always written: a workload's
first CR, a container or field added or removed, OOM-driven memory growth.
Measured on the value the sync wants before `maxChangePercent`, so a cap
smaller than the threshold still converges in capped steps. Kept values still
pass the sticky OOM floor, the `max*` ceilings and the `min*` floors. All `0`
by default (disabled); per-namespace / per-workload annotations, where a
negative or non-numeric value is ignored with a warning.

**Goal presets (`config.cpuGoal`, `config.memGoal`).** `savings`,
`balanced` or `reliability` set a resource's request percentile and request
margin (CPU p80/+5%, p90/+10%, p95/+20%; memory p85/+5%, p90/+10%,
p99/+20%; `balanced` matches the defaults while `marginFraction` stays
`0.10`). An explicit percentile / request margin wins over the goal at the
same layer; a more specific layer wins whichever it sets, including a
`marginFraction` over a less specific goal's margin; `cpuGoal: ""` (or
`none`) clears an inherited goal. Unknown goals fail startup (and the chart schema) and are
ignored with a warning in annotations.

**Namespace selection by config.** `config.includeNamespaces` (exact
names or `*` / `?` globs) opts namespaces in without a Namespace annotation, and
`config.excludeNamespaces` takes namespaces out; the exclude list always wins.
`config.defaultEnabled: true` flips to cluster-wide opt-out: every namespace is
managed except excluded ones and those annotated `kube-resource-updater.enabled:
"false"`. A namespace is managed when it is annotated `"true"` OR listed in
`includeNamespaces` (or `defaultEnabled`), AND is not excluded, AND is not
annotated `"false"`. `kube-system` and the release namespace are never managed,
whatever the annotation or the lists say (the sync logs one INFO line when it finds the
annotation on the release namespace). Per-namespace annotation overrides still apply to included
namespaces. The sync and the admission webhook share one policy
(`src/namespaces.py`) — the webhook gates in-process, since a
`MutatingWebhookConfiguration` `namespaceSelector` cannot select on annotations
or lists. Also readable from `INCLUDE_NAMESPACES`, `EXCLUDE_NAMESPACES` and
`DEFAULT_ENABLED` for local runs; the chart injects `releaseNamespace` into the
ConfigMap.

**`crds.install` (default `true`).** The `ResourceOverride` CRD now renders
independently of `webhook.enabled`. The sync lists `resourceoverrides` in every mode
(live-state baseline, OOM state, direct write-back, dry run), so a CronJob-only or
dry-run install used to fail those reads with a 404 per namespace. The CRD keeps
`helm.sh/resource-policy: keep`. Set `crds.install: false` when something else owns it.

**Install from Git.** README section "Install from Git": Argo CD
(multi-source `Application` with a `$values` file ref), Flux (`GitRepository` +
`HelmRelease`) and plain `helm install` from a checkout, all pinned to a release
tag. The vendored `common` subchart is committed, so a fresh clone renders with no
`helm dependency build`; a QA check pins that (tracked, not ignored, matches
`Chart.lock`, renders from tracked files only).

**Prometheus request headers and authentication.** Static headers
(`config.prometheusHeaders`, e.g. a multi-tenant `X-Tenant-Id`) and an
optional bearer token or basic auth (`prometheus.existingSecret` +
`bearerTokenKey` / `basicAuthUsernameKey` / `basicAuthPasswordKey` /
`headersKey`) are sent on every Prometheus call, including the connectivity
check and scrape-interval detection. Credentials are read from an existing
Secret via `secretKeyRef` env vars only; they are never rendered into the
ConfigMap and never logged. Invalid combinations (bearer + basic, an
`Authorization` header next to either, a malformed header) fail at
`helm template` or at config load.

**Empty-tenant guard.** Multi-tenant backends answer HTTP 200 with an
empty result for a missing or wrong tenant. The sync now runs a sanity query
(`config.prometheusSanityQuery`) before any work and
aborts with exit code 1 — writing nothing — when it returns no series, is
rejected with 401/403 or is unreachable; `check-prometheus` reports
`NO DATA`. The default query is `count(container_memory_working_set_bytes)`,
a series the tool reads; transient failures are retried 3 times with
2s/5s/10s backoff first. Header values must be strings (quote numeric ids), are
validated (no stray whitespace/control characters; never logged), redirects are
never followed, and `Authorization` is rejected in `config.prometheusHeaders`.

**Externally managed webhook TLS (`webhook.tls.mode: existingSecret`).**
Default stays `self` (the in-process reconciler, unchanged). In
`existingSecret` mode the chart mounts an operator-provided `kubernetes.io/tls`
Secret (`webhook.tls.secretName`, produced by whatever issues your
certificates) and renders `webhook.tls.caBundle` into the
MutatingWebhookConfiguration and, when enabled, the
ValidatingWebhookConfiguration. The reconciler then makes no API call at all —
it never creates the Secret nor patches a caBundle — and the chart drops the
webhook's Secret `Role` and its write access to the webhook configurations.
Rotation needs no reloader or restart: the webhook reloads the mounted
cert/key into its live TLS context (`webhook.tls.reloadIntervalSeconds`,
default 30) and refuses a pair that does not load. The render fails on a
missing Secret name or caBundle, a caBundle that is not a base64 PEM, an
unknown mode, or existingSecret-only values set in `self` mode.

**Limit policy (`config.limitPolicy`, per resource).**
`compute` (default, unchanged), `raiseLimitsIfNeeded` and `keepLimits`, set
globally, per resource (`cpuLimitPolicy`, `memoryLimitPolicy`) or per
namespace / workload by annotation. `raiseLimitsIfNeeded` starts from the
pod-template limit (not the live CR, so switching from `compute` returns
limits to the template values) and raises it to the request x
`limitRaiseRatio` (1.0-10.0, default 1.0) only while the request exceeds it. `keepLimits` never emits a limit and clamps the request to the
template limit. For runtimes that size themselves from the container limit
(a JVM heap taken from the memory limit) and for admission policies requiring
limits >= requests. A kept limit is pinned in the CR whenever another limit is
emitted, because the webhook replaces the whole `limits` sub-tree; otherwise
the CR carries no `limits` and the pod keeps its own. OOM bumps still raise
the memory limit (and persist as the sticky floor), `emitCpuLimits: false`
wins over a CPU policy, and the request clamp wins over request floors. The
final clamp order is documented in `docs/reference.md`.

**Added — observability.** Metrics, traces and decision logs for troubleshooting
and for tuning the recommendation algorithm. All optional and off by default;
only open standards (OpenTelemetry/OTLP over HTTP and the standard `OTEL_*`
variables, the Prometheus exposition format and Pushgateway protocol, JSON on
stdout). A telemetry failure never fails a sync or an admission: errors are
swallowed, exports time out after 5 s, and a dead collector or gateway delays
the end of a run by a bounded few seconds at most. Reference:
[docs/reference.md → Observability](docs/reference.md#observability).

- **Webhook metrics** on the existing `/metrics`: admission requests by outcome
  (`patched` / `noop` / `no_cr` / `error`) and reason, an admission latency
  histogram, patch operations by kind, validation outcomes, cache size, age and
  readiness, watch reconnects, certificate expiry seconds, and the autoRollout
  queue depth, in-flight restarts, restarts, timeouts and errors. The original
  `resource_updater_webhook_*` counters and the shipped `PrometheusRule` are
  unchanged.
- **Sync metrics, pushed once at the end of a run** to a Pushgateway
  (`observability.pushgateway.url`; the run's metrics replace the group, the
  last-success timestamp lives in its own group written only on success; grouped
  per Helm release and namespace) and/or over OTLP: run success, duration, phase
  durations and last-success timestamp; workloads discovered and by outcome
  (`updated` / `unchanged` / `held` / `skipped` / `error`) and reason per
  namespace; which guard stages changed values; Prometheus query count, latency
  and errors by kind; git, MR and direct-apply timing and results. They are
  gauges describing the last run (a CronJob is a new process each time).
  Opt-in per-container gauges (`observability.metrics.perContainer.enabled`,
  capped) carry the current, raw Prometheus, recommended and delta values per
  namespace/workload/container/resource.
- **Decision records** (`observability.decisionRecords.enabled`): one JSON log
  line per container per resource with every input (raw and after-margin
  Prometheus values, sample coverage, restarts, live CR, OOM state), every guard
  in pipeline order with before/after, and the final value. Schema
  `kru.decision/v1`, documented in the reference. Every log line of a sync now
  carries a `run_id`, and `trace_id`/`span_id` when tracing is on; the run ends
  with a `[run-summary]` line.
- **Traces** over OTLP/HTTP: `kru.sync.run` > phase > namespace > workload >
  Prometheus query (PromQL, duration, series count), plus write-back and one
  span per git subcommand (arguments are never recorded), and one
  `kru.webhook.admission` root span per admission (nothing is propagated).
- **`explain`** (`python main.py explain <namespace>/<workload>`, also
  `sync --explain`): runs the sync's own computation for one workload,
  read-only, and prints the inputs, every guard that fired with before/after
  and the final value; `--json` prints the decision records.
- **Decision records and metrics follow the whole pipeline.** Records list every
  guard in the one clamp order (the limit policy's seed, assert and
  `limit >= request`, the ceilings re-applied to kept values, the apply-threshold
  verdict), carry the resolved goal preset under `inputs.goal`, and a workload
  whose computation raised is an `error` record. `sync_workloads` counts a
  deadband hold as `held` / `apply_threshold` and a failed workload as
  `error` / `workload_error`, apart from `unchanged` and `skipped`.
- **`explain` uses the sync's own code for the rest too**: the namespace
  selection policy (includeNamespaces / excludeNamespaces / defaultEnabled, the
  release namespace), the Prometheus headers and credentials, thresholds and the
  limit policy. It runs the data-access check once, reports a failure as a note
  and still answers (it never aborts and never writes).
- **Chart**: `observability.*` values (standard `OTEL_*` variables including
  OTLP headers from a value or a Secret, Pushgateway, per-container gauges,
  decision records); a PodMonitor toggle; configurable `labels` and
  `annotations` on the ServiceMonitor, PodMonitor and PrometheusRule (operators
  select by label); a dashboard ConfigMap with configurable namespace, labels and
  annotations, and the same dashboard JSON shipped as
  `dashboards/kube-resource-updater.json` (datasource is a variable). A default
  install renders identically to before.

**HPA-aware rightsizing.** A HorizontalPodAutoscaler on a `Utilization`
target scales on a percentage of the pod's request, so lowering a request alone
makes the workload scale out earlier. The sync now reads the autoscalers that
target each workload (autoscaling/v2 HPAs; `Resource` and `ContainerResource`
cpu/memory metrics) and keeps the scale point `request x target` where it was:
`new_target = round(current_request x current_target / new_request)`, computed
on the pod-level sum of container requests (one container for container-scoped
metrics). `AverageValue` and external metrics need no adjustment; the workload
is rightsized as before.

- `config.hpaMode` — `ignore` (default: an upgrade changes no request and renders no autoscaler RBAC; set `adjust` or `preserve`, or `rbac.autoscalerRead: true` plus the annotation for per-workload opt-in), `adjust` (out-of-bounds target is set to the
  nearest bound of `hpaTargetMin` / `hpaTargetMax`, default 50 / 90, and the
  lower scale point is accepted only while it stays `hpaScalePointHeadroom`,
  default 0.2, above observed usage — otherwise the request is raised just
  enough, so an idle HPA keeps its target untouched), `preserve` (clamp the
  request instead), `preserveUnlessUnderProvisioned` (preserve, but allow
  request increases when the HPA is saturated at maxReplicas) and `ignore`.
  `hpaSkipScaledResources` leaves the resources an autoscaler scales on alone;
  `hpaTargetDeadband` (default 2) keeps the target when the change is smaller.
- Targets are derived from an anchor on the CR (`kube-resource-updater.io/hpa-anchor`),
  not from the previous rounded target, so noisy requests cannot drift or
  ratchet the scale point. An operator's edit of the autoscaler's own target
  re-anchors (the webhook records the pre-patch value in
  `kube-resource-updater.io/hpa-source`).
- The anchor survives a sync without its autoscaler for `hpaAnchorRetentionHours`
  (default 168), is re-derived when its autoscaler or the pod's composition
  changes or when it fails a 0.2x-5x sanity check, and a target applied by hand
  from the printed value is not mistaken for an operator edit (`set`). OOM
  safety applies inside every hold. Known limitation: an edit equal to the last
  value written is invisible.
- The pod-level request sum comes from a running pod (injected sidecars
  included); the usage of unmanaged containers is read too. Unknown or
  ambiguous autoscaler state (list failed or 403, two autoscalers, an HPA
  generated by a scaler without its adapter, contradictory bounds, no readable
  pod, unknown usage) holds the scaled resources at the live CR values and
  carries `spec.hpa` forward. `minReplicas == maxReplicas` is treated as no HPA.
  With webhook mutation off one summary warning lists the targets to set by hand.
  All overridable per namespace / workload (`kube-resource-updater.hpa*`),
  with malformed annotations dropped with a warning.
- The HPA step is step 6b of the clamp order: after OOM, growOnly / shrinkOnly,
  `maxChangePercent`, cooldown, the ceilings / floors and the limit policy, and
  before the apply thresholds. The deadband therefore compares the request the
  step leaves (a request lifted for headroom counts), and a workload the
  thresholds hold keeps its live requests, its autoscaler target and its anchor.
  The hard invariants are re-applied after it through the same tail as every
  other value: the limit follows a raised request under `compute`
  (`raiseLimitsIfNeeded` raises it, `keepLimits` clamps the request), and a
  `max*` ceiling lowers the request instead of being exceeded. The target is
  derived from the request that ends up in the CR. A failure in the step is
  isolated to its workload. It shows up as an `hpa` stage in the decision
  records, in `resource_updater_sync_hpa_workloads`, in spans around the
  autoscaler discovery and the pod read, and in `explain`.
- New optional `spec.hpa` on `ResourceOverride` (autoscaler `ref` + target
  `averageUtilization` per metric), written in gitops and direct mode. The sync
  never patches an autoscaler. Logs and the MR description show old / new target
  and the scale-point math, and call out targets that must change while webhook
  mutation is off.
- `webhook.hpa.enabled` (default `false`): a separate webhook entry
  (`failurePolicy: Ignore`, CREATE / UPDATE) rewrites the matching `Utilization`
  targets of an admitted HPA from the CR named by `spec.hpa.ref`. Minimal and
  idempotent; AverageValue metrics, generated HPAs and objects already at the
  target are left alone. The new target reaches the autoscaler the next time it
  is created or updated. GitOps drift on `spec.metrics`: Argo CD
  `ignoreDifferences` + `RespectIgnoreDifferences=true`, Flux and `kubectl`
  notes in the reference.
- Optional scaler adapters (`config.hpaAdapters`, none by default): scalers
  that generate an HPA from their own object plug in through
  `src/hpa_adapters.py`; `keda` (ScaledObject cpu / memory triggers) ships. An
  adapter whose CRD is absent is skipped. The chart grants read access and
  webhook rules only for the adapters you enable.
- Chart: `config.hpa*` values + schema, `spec.hpa` in the CRD, read-only
  `horizontalpodautoscalers` RBAC (not rendered with `hpaMode: ignore`, unless
  `rbac.autoscalerRead: true`; the `pods` read is rendered for it too),
  `webhook.hpa.enabled`, render-time validation.

### Changed

**The chart renders `config.cpuPercentile` / `memPercentile` as
`""`.** Empty means "the goal's value, else `0.90`" — the effective default is
unchanged; values files that set a percentile keep it.

**A missing CRD is one clear error.** When listing `resourceoverrides`
returns 404 the sync stops with a single `[crd]` error naming `crds.install` and exits
non-zero, instead of a `live_state_failed` warning for every namespace.

**Least-privilege RBAC in dry run.** With `config.dryRun: true` and
`writebackMode: direct` the chart no longer grants the sync create/patch/delete on
`resourceoverrides` nor create/patch on `events`; read verbs stay. A dry run never
reaches those verbs in the code (the chart-level flag also overrides a namespace /
workload `dryRun: "false"` annotation), now pinned by a mock-client test. Set
`dryRun: false` and upgrade to go live.

**The release namespace is never managed.** 0.2.0 trusted an
`enabled: "true"` annotation on it in the sync, while the webhook never admitted pods
there (its `namespaceSelector` excludes it), so the sync wrote CRs nothing applied. The
sync and the webhook now agree: the release namespace is skipped even when annotated
(one INFO line). In `direct` mode the CRs of an already-annotated release namespace
are pruned on the next sync.

**Dry run and the webhook.** With `config.dryRun: true` the webhook no longer
performs autoRollout restarts; it logs `[rollout] DRY RUN: would restart ...`. Existing
CRs are still applied at admission (documented).

**Empty selection warns.** When no namespace is selected but tool-owned
`ResourceOverride`s remain, the sync logs one WARNING (still pruning nothing, which is
intentional). Removing a namespace from the selection deleting its CRs on the next sync,
and the empty-selection asymmetry, are now documented in "Namespace selection" and
`values.yaml`.

**`limit >= request` is now enforced on every emitted container**
under every policy, as the last step before write-back (a pod whose request
exceeds its limit is rejected after the webhook has mutated it).

**Changed — one failing workload no longer aborts the sync.** A workload whose
overrides cannot be resolved or whose `ResourceOverride` cannot be computed
(an unexpected error in the recommendation, apply-threshold or limit-policy
code) is logged as `[workload-error]`, skipped for that sync and kept as a
dry-run placeholder, so its committed CR is carried forward and never read as
"workload gone". The rest of the run completes, and the sync then exits
non-zero.

**Changed — Prometheus queries.** Prometheus instant queries go through one instrumented helper
(`_instant_query`, on top of the request-header / auth path) instead of seven copies of the request code. New runtime
dependencies: `prometheus-client` and the OpenTelemetry API, SDK and OTLP/HTTP
exporter (pinned in `requirements.lock`).

### Fixed

- With an empty namespace selection, the "managed CRs remain" check let a
  transport error (API server unreachable) escape and fail the sync. It is a
  best-effort warning and now never fails the run. The QA suite is hermetic:
  it points kubeconfig at a missing file so no test can reach a real cluster.
- `max*` ceilings were not re-applied to values kept from the live CR. growOnly
  keeping an old value, a cooldown, or a sample-quality hold could write a
  request/limit above a `maxCpu*` / `maxMemory*` ceiling lowered since (e.g.
  live `limits.cpu: 400m` stayed at `400m` under `maxCpuLimitM: 300`). The
  final bounds pass now clamps to the ceilings, lowers a request above a
  clamped limit so `limits >= requests` holds, then applies the `min*` floors,
  which still win.
- Apply thresholds: a sticky OOM floor above a lowered `maxMemoryLimitMi` (or a
  floor-scaled request above `maxMemoryRequestMi`) no longer alternates
  between the held and the written value on consecutive syncs, and a floor
  that cannot land (shrinkOnly, freeze, ceiling) no longer exempts the whole
  workload from the deadband every sync. The held path now applies
  growOnly/shrinkOnly like the written one.
- `nan` / `inf` were accepted for float settings (an apply threshold of `nan`
  held a workload forever, an `inf` change cap disabled it): they now fail
  startup and are ignored with a warning in annotations. Percent thresholds
  above 100 are rejected the same way. A startup warning names the resource
  left ungated when only CPU or only memory thresholds are set.
- The per-workload `[override]` log line now shows the apply thresholds and
  the effective request margins (including goal-derived ones).
- **String booleans in the chart.** The chart branched on config booleans with a
  bare `if`, so `--set-string config.dryRun=false` (a string) counted as true: the dry-run
  RBAC cut dropped the write verbs while the sync ran live. Every chart branch on
  `dryRun`, `oomDetectionEnabled` and the `createMr` note now goes through one helper that
  parses `1` / `true` / `yes` like the Python side. Also fixed: `config.oomFloorEnabled:
  false` was rendered as `OOM_FLOOR_ENABLED=true` (a `default true` swallowed the false).
- **The webhook now rolls on a config change.** It reads the ConfigMap once, at
  start, and nothing restarted it when the ConfigMap changed. The webhook pod template
  now carries a `checksum/config` annotation (sha256 of the rendered ConfigMap).
- **An empty `enabled` annotation is "not set".** `kube-resource-updater.enabled: ""`
  was read as an explicit opt-out, so it switched a namespace off under `defaultEnabled` or
  `includeNamespaces`. Only an explicit false (`false` / `no` / `0`) opts out now.
- **The webhook validates the namespace lists.** `includeNamespaces` /
  `excludeNamespaces` were only checked by the sync, so a webhook-only install accepted a
  bad entry. The webhook now exits at start on an invalid entry (only these lists are
  checked, since a webhook-only install has no git or Prometheus settings), and `[` / `]`
  are rejected explicitly: character classes are not supported.
- **AutoRollout respects the namespace policy.** A `ResourceOverride` change in a
  namespace the policy does not select (an excluded namespace, or one removed from the
  lists, whose CR was still around) could still restart workloads. The rollout trigger now
  checks the same policy as admission.
- **The `createMr` credential check reads the boolean like the sync.** The chart
  only treated the literal string `"true"` as on, so `--set-string
  config.createMr=yes` (or `1`) skipped the "no git credentials" render error
  that the sync would later hit as a 401. It now goes through the same helper as
  every other config boolean.
- **Prometheus credentials are scrubbed from every log line, span attribute and
  `explain` line.** The bearer token, the basic-auth credentials, header values
  that are credentials by name or long enough to be one, and URL userinfo are
  removed wherever they were formatted, not only in the exceptions the query
  code logs itself. The instrumented query path goes through the same
  header / credential / no-redirect request function as every other call.
- **Cross-feature review.** A seeded fuzz of the per-workload pipeline across three syncs (now a QA
  section) found and fixed:
  - the HPA anchor's `seen` stamp was rewritten every run, so every autoscaled workload's CR changed on
    every sync (a commit / MR per run in gitops, an apply and an Event in direct mode); it is now
    refreshed only when the anchor changes or is a quarter of the retention window old;
  - with `raiseLimitsIfNeeded` the HPA step treated the limit the CR already carried as an OOM limit,
    inflating it and, with the apply thresholds, flip-flopping the CR on alternate syncs;
  - the `/mutate-hpa` webhook entry got no `caBundle` with `webhook.tls.mode: existingSecret`, so it
    never applied a target;
  - a workload the apply thresholds held could still get a request change from the HPA re-run, and the
    HPA probe could overwrite the value the change cap wants, holding a workload forever;
  - a request the HPA step raised ignored `growOnly`, `shrinkOnly` and `maxChangePercent`;
  - `webhook.tls.mode: existingSecret` never set the certificate-expiry metric, exactly where nothing
    renews the certificate here;
  - in gitops mode a workload that produced nothing (no Prometheus data, a bounds conflict, every
    container skipped) dropped its CR from the namespace file and GitOps pruned it; the committed CR is
    now kept, as in direct mode;
  - with `emitCpuLimits: false` the CPU limit, dropped anyway, could lower a request that `growOnly`
    kept above it.
  - the HPA step's own feedback crawled a request by a few millicores per sync, rewriting the CR (and
    restarting the workload with autoRollout) for days: a container capped by a kept limit lost its
    share of the pod-level request every sync, and sub-percent moves were followed; the shortfall now goes
    to the uncapped containers and `config.hpaRequestDeadbandPercent` (default 2%, at least 5m CPU /
    8Mi memory) keeps the live request for moves that small. Enable the apply thresholds with `hpaMode`;
  - the clipped-share handoff treated a request one rounding step below its share as capped (a
    473Mi / 512Mi alternation) and ignored shares that `shrinkOnly` or `maxChangePercent` kept a
    container from taking, so the pod-level request shrank for several syncs; a share a container cannot take
    now goes to the containers that can;
  - the clipped-share handoff between containers gave the share back to containers that had already
    hit their cap, round after round, so the pod-level request crept down for several syncs before settling;
  - the scale-point anchor's sanity window was taken around the autoscaler's own target only, so after
    the tool moved the target on purpose (for example 90% over the autoscaler's 70%) and the request
    shrank, a sync with unchanged requests could reject its own anchor and reset the target; the window
    now spans both targets;
  - a sticky OOM floor's memory request could be lowered again by the HPA step's limit-policy seed
    (it did not see the OOM limit), so the CR alternated between syncs.

---

## 0.2.0 — Direct write-back and change guardrails (2026-10-15)

**Added — `config.writebackMode: direct`.** The sync can server-side apply the
rendered `ResourceOverride`s straight to the cluster API (field manager
`kube-resource-updater`) instead of committing them to git. No repository, token
or author identity is needed. Tool-owned CRs the sync no longer renders are
deleted — only CRs labelled `app.kubernetes.io/managed-by:
kube-resource-updater` (re-checked on each listed object) whose workload is
genuinely gone: not discovered in a namespace whose discovery, Prometheus queries
and live-CR read all succeeded, opted out with `skip: "true"`, or in a namespace
that stopped opting in. Every discovered workload is kept even when it produced
no CR this sync (held, no data, name too long); nothing is deleted when the sync
produced no CRs, the listing fails, or the workload is in `dryRun`. A namespace
whose live CRs cannot be read is neither applied nor pruned that sync. A CR whose
`spec` another field manager owns (still in an Argo CD Application,
hand-applied) is skipped with an error unless `config.direct.adoptForeignCRs:
true` is set for a deliberate migration.
The audit trail moves onto the CR: `kube-resource-updater.io/last-changed` and
`kube-resource-updater.io/previous-resources` annotations plus a
`ResourcesUpdated` Event per change. Argo CD tracking metadata is stripped from
live CRs (the `argocd.argoproj.io/tracking-id` annotation;
`app.kubernetes.io/instance` only when an `argocd*` field manager owns it;
operator-set options like `sync-options` stay). The chart grants the extra RBAC
(create/patch/delete on `resourceoverrides`, create/patch on `events`) only in
this mode — cluster-wide, since namespaces opt in at any time; see the README for
the blast radius. Default stays `gitops`.

**Added — guardrails (all off by default, all overridable per namespace /
workload):**

- `config.maxChangePercent` — each request/limit moves at most N% of its current
  value per sync (live CR, else pod-template value, else no clamp). OOM-driven
  memory growth is exempt upward but still respects `maxMemoryLimitMi`.
- `config.cooldownHours` — a workload changed less than N hours ago keeps its
  values; a fresh OOM still bumps memory. Reads the new `last-changed`
  annotation, which gitops-mode CRs now carry too.
- `config.emitCpuLimits: false` — requests-only CPU: `limits.cpu` is never
  written and is dropped from existing CRs; a CR left with no limits carries an
  explicit `limits: {}` so the webhook removes the pod's template limits too.
- `cronjob.suspend` — chart kill switch for the sync CronJob.
- `webhook.autoRollout.maxConcurrent` (default `1`), `minIntervalSeconds`
  (default `0`) and `rolloutTimeoutSeconds` (default `600`) — due restarts
  queue instead of firing together; a restart counts until its rollout
  completes, the timeout passes, or 3 status reads in a row fail. The rollout
  thread survives transport errors and workloads without a status yet.
- `config.mr.workBranch` — configurable MR/PR source branch under
  `resource-updater/` (it is force-pushed), so several clusters can share one
  gitops repo.

**Changed — autoRollout ignores replays.** A restart fires only when a CR's
resources differ from the last state the webhook knew; watch replays and the
re-list after a reconnect seed that state instead of restarting workloads.

**Changed — the crash-loop gate fails closed.** Without
`kube_pod_container_status_restarts_total` (no kube-state-metrics, or a failed
query) containers are held with reason `no-restart-signal` instead of being
sized from samples the gate cannot vouch for. A query error is retried once
first, and the hold names the case (query failed vs no data). **Upgrade note:**
clusters without kube-state-metrics must set `config.maxRestartsInWindow: 0` (or
`healthGateEnabled: false`) to keep recommendations moving; on clusters with it,
a Prometheus outage that outlasts the retry now freezes recommendations for that
sync instead of computing them.

**Fixed:**

- growOnly / shrinkOnly silently did nothing when both `oomDetectionEnabled` and
  `healthGateEnabled` were off — the live CR baseline was never fetched, and the
  read RBAC was tied to OOM detection. Both are now unconditional.
- A push rejected because the branch moved on is rebased and retried once; any
  other push failure (protected branch, permissions) exits 1 with one redacted
  error instead of a traceback that crash-looped the Job.
- A per-workload `dryRun` workload's committed CR doc was dropped from the
  rebuilt namespace file, so the GitOps engine pruned its CR.
- gitops mode rendered a namespace whose live CRs could not be read without its
  baseline (cooldown, growOnly / shrinkOnly, change cap). That namespace's
  committed file is now left untouched for the sync — not rewritten, not
  pruned — with a warning.
- Docs: one install per cluster (the "central multi-cluster CronJob" wording was
  stale); orphan-cleanup scope; GitHub provider status (token auth + PR flow
  validated, GitHub App auth still alpha).

**Upgrade notes:** chart and app version 0.2.0. Defaults keep 0.1.5 behaviour
except the fail-closed crash-loop gate above (including its effect during a
Prometheus outage) and `autoRollout.maxConcurrent: 1` (set `0` for the previous
unlimited restarts). A `config.mr.workBranch` outside `resource-updater/` is
rejected. CRs gain the two audit
annotations on their next change.

## 0.1.5 — Sample-quality gates: don't size from an untrustworthy window (2026-08-01)

**Fixed — recommendations computed from unhealthy pods.**

A workload entered a crash loop; the sync ran while it was looping and computed
its CPU/memory percentiles from the resulting failed-startup bursts instead of
steady-state usage. Nothing checked whether the source pods were healthy during
the sample window, or how many samples backed a percentile, so the math ran on
the noise and produced a `ResourceOverride` far too small for the real workload.
Because the admission webhook re-applies the stored CR values on every restart
and never recomputes, the undersizing sustained itself — throttling and
OOM-adjacent restarts every few minutes, indefinitely.

Two gates now run per container **before** the value queries:

- **Crash-loop** — `increase(kube_pod_container_status_restarts_total[window])`
  over the widest request window, held above `config.maxRestartsInWindow`
  (default 3). Window-scoped on purpose: the live pod API's `restartCount` is
  cumulative over the container's lifetime and vanishes with the pod.
- **Data sufficiency** — `count_over_time` mirroring the request queries' own
  series and subquery step, held below `config.minSampleCoverage` (default
  0.25) of the window's evaluation points.

When either trips, the workload keeps flowing through the write-back layer and
re-emits the values already committed to its `ResourceOverride`. It is **not**
skipped — skipping would drop the CR doc from the rebuilt file, ArgoCD would
prune the CR, and the workload's pods would fall back to deployment-spec
resources. A container with no committed CR yet is omitted instead. OOM bumps
still apply to a held container (they read the trap limit from the pod spec,
not from Prometheus). Every hold logs `[health-hold]` at WARNING and appears in
a **Held back** table in the MR description.

Both gates fail open when their metric is absent — the crash-loop one warns
once per sync that it is inert without kube-state-metrics. Registered as an
open gap in [ROADMAP.md](ROADMAP.md).

New config, all per-namespace and per-workload overridable through the usual
`helm < namespace < workload` hierarchy: `config.healthGateEnabled`,
`config.maxRestartsInWindow`, `config.minSampleCoverage`.

**Not yet live-validated.** The cluster this ran on removed the tool as the
response to the incident above, so this release was verified offline only: the
full QA suite (62 new asserts in `section_health_gate`, including a replay of
the incident through `_build_containers_payload`), `ruff`, `helm lint`, and the
ConfigMap render. The shapes that only a real backend can confirm — the label
set on `kube_pod_container_status_restarts_total`, `count_over_time` against
real retention and scrape gaps, the *Held back* table in a real MR — have not
been exercised. The two thresholds are reasoned defaults, not measured ones:
`maxRestartsInWindow: 3` treats a single eviction or node drain in a multi-day
window as noise, and `minSampleCoverage: 0.25` is ~2 days of history at the
default 8d memory window. Expect to tune both against your own cluster.

## 0.1.4 — GitHub App authentication (alpha) (2026-06-21)

- **GitHub App authentication** for the `github` provider — an alternative to a
  long-lived PAT, for GitHub-native / SOC2 orgs that can't hand out a personal
  token. Set `git.appId` + `git.installationId` + `git.appPrivateKeySecret`; the
  tool signs a short-lived App JWT (RS256, via the existing `cryptography` dep —
  no new dependency) and exchanges it for an installation access token at sync
  start. GHES via `git.apiUrl`. `config.validate` and the chart's `validate.yaml`
  both reject partial config, token + App dual-mode, and App + `gitProvider=
  gitlab`; the `createMr` gate accepts App auth as valid credentials.
  **Alpha** — the token exchange and the "App not installed" 401/403 path are
  mock-tested only, not yet validated against a live GitHub App.

## 0.1.3 — Artifact Hub: values schema, cosign signing, Bitnami-style README (2026-06-21)

Packaging and documentation release; no behavior change to the tool.

- **Values schema** — the chart now ships `values.schema.json`, so `helm install`
  validates values locally and Artifact Hub shows the *values-schema* badge. It is
  permissive by design (matches the stringly-typed `config.*` knobs) — it rejects
  wrong types and bad enums while accepting every shipped default.
- **Signed charts** — `release.yml` signs the pushed OCI chart with cosign
  (keyless, via GitHub Actions OIDC), so Artifact Hub shows the *Signed* badge.
  Verify with `cosign verify ghcr.io/mateus-gsilva/charts/kube-resource-updater:<version>
  --certificate-identity-regexp 'https://github.com/mateus-gsilva/kube-resource-updater/.*'
  --certificate-oidc-issuer https://token.actions.githubusercontent.com`.
- **Bitnami-style README** — restructured into the standard chart layout (TL;DR,
  Introduction, Prerequisites, Installing/Uninstalling, Architecture, Parameters,
  signature verification, License) with a full Parameters table. `image.*`,
  `global.*`, and the pod/container security contexts gained `@param` annotations
  so the table is exhaustive.

## 0.1.2 — Token-leak fix, clearer 403 hint, webhook Deployment annotations (2026-06-12)

- **Security: the git token no longer leaks in tracebacks.** When a `git`
  subprocess failed, the raised `CalledProcessError.cmd` still carried the auth
  URL (with the token); an unhandled exception printed it in pod logs even
  though the error log was already redacted. `_run` now scrubs the exception's
  `cmd` before re-raising.
- **Clearer 401/403 auth hint for fine-grained PATs.** The GitHub hint named only
  classic-PAT scopes (`repo`/`public_repo`); it now also names the fine-grained
  `Pull requests` + `Contents` permissions — a token with only `Contents` pushes
  the branch but 403s on the Pulls API.
- **New `webhook.deploymentAnnotations`** — set annotations on the webhook
  Deployment's own metadata (e.g. `configmap.reloader.stakater.com/reload` so
  Stakater Reloader rolls the webhook when its config ConfigMap changes).
  `podAnnotations` only reaches the pod template, which Deployment-level
  controllers ignore.

## 0.1.1 — Public-repo cleanup (2026-06-12)

Documentation and packaging cleanup; no behavior change.

- **Chart README ships in the package** — `.helmignore` no longer excludes
  `README.md`, so Artifact Hub and `helm show readme` display it.
- **Internal archaeology stripped** from comments, docstrings, and the QA suite
  (references to internal chart versions, audit findings, and dev phases that
  carried no meaning outside the original development monorepo).
- **Internal-only docs removed** — pre-release config-interaction audits, the
  internal integration test plan, and the planned-features sketches.

## 0.1.0 — Initial public release (2026-06-11)

First public cut, extracted from the original development monorepo with a fresh
history. Version numbering restarts at 0.1.0; the 0.x series signals that the
public packaging (image registry, chart registry, GitHub PR live-validation) is
still settling — the code itself has been running in production since early
2026.

What's included:

- **Sync CronJob** — discovers opted-in namespaces (`kube-resource-updater.enabled: "true"`
  annotation), queries Prometheus for CPU/memory usage (percentile over window,
  plus spike-catching max for limits), applies margins/multipliers/bounds/rounding,
  and writes one `ResourceOverride` CR per workload to a git repo — as a merge
  request (default) or a direct push.
- **Mutating admission webhook** — patches `pod.spec.containers[*].resources` at
  admission time from matching `ResourceOverride` CRs (label-selector matching,
  per-container). Fails open (`failurePolicy: Ignore`); never blocks a pod.
- **Validating admission webhook** — rejects CRs with empty selectors,
  `matchExpressions`, or selector overlaps that would make admission patching
  non-deterministic.
- **`ResourceOverride` CRD** (`kube-resource-updater.io/v1`) with CEL validation
  (cross-field request≤limit checks, quantity-suffix sanity) enforced at the
  apiserver.
- **OOM-aware bumping** — detects `OOMKilled` events at sync time, bumps the
  memory limit by `oomBumpFactor`, records sticky floors as CR annotations, and
  flags repeat offenders for human investigation after 5 consecutive bumps.
- **In-process cert reconciler** — self-signed CA + serving cert generation,
  rotation, and webhook `caBundle` patching. No cert-manager dependency.
- **Auto-rollout (opt-in)** — debounced `kubectl rollout restart`-equivalent on
  workloads whose CR resources changed.
- **Status writer** — stamps `status.lastAppliedAt` / `patchedContainers` /
  `Applied` condition on CRs that actually patched pods.
- **Git providers** — GitLab (merge requests; production-tested) and GitHub
  (pull requests; implemented and mock-tested, not yet live-validated — alpha).
  Provider auto-detected from the repo URL.
- **Helm chart** under [`charts/kube-resource-updater`](charts/kube-resource-updater/)
  with render-time validation gates, optional ServiceMonitor / PrometheusRule /
  NetworkPolicy / PDB.
- **Offline QA suite** (`tools/qa_params.py`) — ~1,250 assertions covering the
  recommendation math, parsing, rendering, webhook patch/validate logic, chart
  renders, and git write-back flows. Runnable via `pytest` (thin wrapper) or
  directly.
- **CI/CD** — GitHub Actions runs `ruff` + the QA suite + `helm lint` on every
  push and pull request; a separate workflow builds the image and publishes it
  to GHCR (`ghcr.io/mateus-gsilva/kube-resource-updater`, tagged with the
  version and `sha-<short>`). The package is private while this repo is private.

Known gaps at this release: see [ROADMAP.md](ROADMAP.md).
