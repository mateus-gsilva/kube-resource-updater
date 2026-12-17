<p align="center">
  <img src="assets/logo-lockup.svg" alt="KRU — kube-resource-updater" width="460"/>
</p>

<p align="center">
  <a href="https://github.com/mateus-gsilva/kube-resource-updater/actions/workflows/ci.yml"><img src="https://github.com/mateus-gsilva/kube-resource-updater/actions/workflows/ci.yml/badge.svg" alt="CI"/></a>
</p>

GitOps-driven, Prometheus-backed continuous right-sizing for Kubernetes workloads — without VPA touching pod specs.

## What it does

A sync **CronJob** queries Prometheus for actual CPU + memory usage of every opted-in `Deployment` / `StatefulSet` / `DaemonSet` / `CronJob`, computes recommended `requests` / `limits` from the configured percentile + margin + bounds, and writes one `ResourceOverride` Custom Resource per workload to a Git repo. The cluster-side **admission webhook** patches new pods at admission time using the matching CR. Operators see every change as a Merge Request before it lands; pods take the new values on the next rollout (or immediately, if `autoRollout` is enabled).

The sync also detects `OOMKilled` events on opted-in workloads and bumps memory limits ahead of the next OOM cycle — see the [OOM-aware](#oom-aware) section.

Write-back targets **GitLab** (merge requests — battle-tested in production) or **GitHub** (pull requests — token auth validated against a live repo: branch push, PR open, and idempotent re-open/adoption; GitHub App auth is still alpha). The provider is auto-detected from the repo URL, or forced via `config.gitProvider`. Clusters without a GitOps engine can skip git entirely with [`writebackMode: direct`](#write-back-modes).

## Why this exists

VPA's auto-applying recommendations are reviewable only after the fact (pod was already restarted with new resources). Helm chart authors don't always expose `resources:` knobs, and patching downstream charts breaks `helm upgrade`. This tool keeps Git as the source of truth, every change as a reviewable diff, and decouples the recommendation engine from the chart's value tree.

## Architecture (current)

| Component | What it does |
|---|---|
| **Sync CronJob** | Lists opted-in namespaces, computes recommendations from Prometheus, writes `ResourceOverride` CRs to a Git repo (direct push OR Merge Request). Detects `OOMKilled` events and bumps memory directly. |
| **Mutation admission webhook** | On every pod admission in opted-in namespaces, looks up matching `ResourceOverride` CRs by label selector + container name, and patches `pod.spec.containers[*].resources`. |
| **Validating admission webhook** | Rejects new CRs whose selector overlaps an existing CR + shares a container name (would result in non-deterministic admission patches). |
| **In-process cert reconciler** | Generates and rotates a self-signed CA + serving cert; patches the `MutatingWebhookConfiguration` / `ValidatingWebhookConfiguration` `caBundle`. No cert-manager dependency. With `webhook.tls.mode: existingSecret` it instead only watches an operator-provided `kubernetes.io/tls` Secret (any issuer or secret-sync tool) and hot-reloads it — no Secret or caBundle writes, no Secret RBAC. |
| **Auto-rollout watcher** | When a CR's resources change, stamps `kubectl.kubernetes.io/restartedAt` on the workload's PodTemplate, triggering a rolling restart. Two switches: `webhook.autoRollout.enabled` turns on the machinery only; each workload must also be opted in by the `kube-resource-updater.autoRollout: "true"` annotation on it or its Namespace (or release-wide with `webhook.autoRollout.defaultEnabled: true`). A workload not opted in is not restarted, and the webhook logs that once per CR change. See [Auto-rollout](docs/reference.md#step-5--review-merge-admit). |
| **In-place resize** | When a CR's resources change, resizes the running pods of an opted-in workload through the `pods/resize` subresource (Kubernetes 1.35+ GA) instead of restarting them, so singletons, StatefulSets and JVMs get new requests without a restart. Requests and limit increases by default (limit decreases wait for a restart); never changes the QoS class; falls back to the auto-rollout only for a change that cannot be applied in place. Opt-in like auto-rollout: `webhook.inPlaceResize.enabled` + the `kube-resource-updater.inPlaceResize` annotation (or `defaultEnabled`). See [In-place resize](docs/reference.md#in-place-resize). |
| **`ResourceOverride` CRD** | `kube-resource-updater.io/v1`. Holds `selector.matchLabels` + per-container `requests` / `limits` + audit annotations (`oom-floor.<c>`, `oom-last-event.<c>`, `oom-boost-history.<c>`, `managed-by`). |

## Write-back modes

`config.writebackMode` selects where the rendered `ResourceOverride`s go.

| | `gitops` (default) | `direct` |
|---|---|---|
| Write path | Commit to `crWriteback.repoUrl` (direct push or MR/PR); a GitOps engine applies the CRs | Server-side apply to the cluster API, field manager `kube-resource-updater` |
| Review before it lands | Yes (`createMr: true`) | No — changes take effect on the next sync |
| Audit trail | Git history + MR description | `kube-resource-updater.io/last-changed` + `previous-resources` annotations on the CR, and a `ResourcesUpdated` Kubernetes Event per change |
| Cleanup of CRs no longer wanted | File pruned in git, the GitOps engine deletes the CR | Tool deletes CRs labelled `app.kubernetes.io/managed-by: kube-resource-updater` that the sync no longer renders — never anything else |
| Needs | Repo + git credentials | Nothing extra; the chart grants the sync create/patch/delete on `resourceoverrides` and create/patch on `events` only in this mode |

> **Blast radius of `direct`:** the sync ServiceAccount can create, patch and delete `ResourceOverride`s in **every** namespace (namespaces opt in by annotation or by config at any time, so the grant cannot be scoped to a fixed list). The code limits what it does with that: it only deletes objects whose own listed metadata carries `app.kubernetes.io/managed-by: kube-resource-updater` (re-checked on the object being deleted, not on a cached name), never in a namespace where discovery, a Prometheus query or the live-CR read failed that sync, and never a CR whose `spec` another field manager owns. Treat the ServiceAccount as able to change pod resources cluster-wide.

Start with `config.dryRun: true` to see the would-be changes: in `direct` mode the chart then grants the sync read verbs only (no create/patch/delete on `resourceoverrides`, no `events`), and the grant widens only when you set `dryRun: false`.

Trade-off: `direct` removes the git round-trip (no repo, no token, no merge latency) at the cost of pre-merge review; the CR annotations and Events keep "what changed, when, from what" queryable with `kubectl describe ro`. `dryRun` is honoured in both modes (`direct` logs the would-be applies and deletes).

> **ArgoCD and `direct`:** the CR path must **not** be managed by an Argo CD Application (or exclude the `ResourceOverride` kind with `resource.exclusions`), otherwise Argo CD and the tool fight over the same objects and auto-prune deletes the CRs. A CR whose `spec` is owned by any other field manager is **skipped** (no apply, no delete) with an error, so the tool never silently takes a CR away from Argo CD or a person. When switching an existing install from `gitops` to `direct`, remove the CRs from the Application first, then run one sync with `config.direct.adoptForeignCRs: true` to take ownership; the tool also strips the leftover tracking metadata — the `argocd.argoproj.io/tracking-id` annotation, and `app.kubernetes.io/instance` only when an `argocd*` field manager owns it — so Argo CD no longer claims them. Operator-set Argo CD options (`sync-options`, `compare-options`) are left alone.

**HPA-aware.** A workload scaled by a HorizontalPodAutoscaler on a `Utilization` target scales on a percentage of its request, so a smaller request alone makes it scale out earlier. The sync reads the autoscalers (autoscaling/v2; other scalers through optional adapters), keeps the scale point (`request x target`) in place by recomputing the target from an anchor, and records it as `spec.hpa` on the CR; the webhook can apply it to the autoscaler at admission (`webhook.hpa.enabled`, opt-in). Off by default (`config.hpaMode: ignore`). See [HPA-aware rightsizing](docs/reference.md#hpa-aware-rightsizing).

Guardrails that apply in both modes: `maxChangePercent` (per-sync change cap, OOM growth exempt), apply thresholds (`minCpuChangeM` / `minCpuChangePercent` / `minMemoryChangeMi` / `minMemoryChangePercent`: skip moves too small to be worth an MR), `cooldownHours` (minimum time between non-OOM changes of one workload), `emitCpuLimits: false` (requests-only CPU), `limitPolicy` (`raiseLimitsIfNeeded` / `keepLimits`: leave the pod's own limits alone, for runtimes that size themselves from the limit), and `cronjob.suspend` as a kill switch. See [docs/reference.md](docs/reference.md#guardrails). `cpuGoal` / `memGoal` (`savings`, `balanced`, `reliability`) pick percentile + margin presets per resource; see [Goal presets](docs/reference.md#goal-presets).

## Quick start

1. **Install the chart** straight from GHCR in its own namespace (it manages its own RBAC + CRD + webhook certs). The default `image.repository` already points at the published image — no image override needed.

```bash
helm install kube-resource-updater \
  oci://ghcr.io/mateus-gsilva/charts/kube-resource-updater --version 0.5.7 \
  --namespace kube-resource-updater --create-namespace \
  --set config.prometheusUrl=http://prometheus-operated.monitoring.svc.cluster.local:9090 \
  --set git.token=$GIT_TOKEN \
  --set config.crWriteback.repoUrl=https://gitlab.example.com/infra/cluster-gitops.git \
  --set config.crWriteback.path=manifests/kube-resource-updater
```

   Image: `ghcr.io/mateus-gsilva/kube-resource-updater` · Chart: `oci://ghcr.io/mateus-gsilva/charts/kube-resource-updater`. Both are public on GHCR.

2. **Opt a namespace in** by annotation:

```bash
kubectl annotate namespace my-app kube-resource-updater.enabled=true
```

3. The next CronJob run discovers every `Deployment` / `StatefulSet` / `DaemonSet` / `CronJob` in `my-app`, queries Prometheus, and writes a CR — the CR's selector is derived from each workload's pod-template labels. A Merge Request is opened on the gitops repo with the diff.

4. After merge + ArgoCD/Flux sync, new pods in `my-app` admit with the patched resources.

Prefer config over annotations? List namespaces (exact names or `*` / `?` globs) in `config.includeNamespaces`, or set `config.defaultEnabled: true` to manage the whole cluster and carve out exceptions with `config.excludeNamespaces` or a `kube-resource-updater.enabled: "false"` annotation. See [Namespace selection](docs/reference.md#namespace-selection).

> See [`examples/`](examples/) for a generic ArgoCD `Application` manifest
> and a fully-annotated opt-in `Namespace` example covering the per-namespace
> + per-workload override knobs.

## Install from Git

The chart installs straight from this repository, no registry needed: pin a release
tag (`v<version>`, e.g. `v0.5.7`) and point your tool at `charts/kube-resource-updater`.
The `common` subchart is vendored and committed under
`charts/kube-resource-updater/charts/` (locked in `Chart.lock`), so a fresh clone renders
with no `helm dependency build` and no registry access for it. Keep that archive in git.
The chart assumes no GitOps engine; the three paths below differ only in who runs it.

> The examples use `config.includeNamespaces`, which needs chart **>= 0.3.0** (0.2.0 does
> not have it). Pin the newest release tag you use.

### Argo CD

Multi-source `Application`: the chart from this repository at a release tag, plus your own
gitops repository supplying the values file (`ref: values`).

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: kube-resource-updater
  namespace: argocd
spec:
  project: default
  sources:
    - repoURL: https://github.com/mateus-gsilva/kube-resource-updater.git
      targetRevision: v0.5.7            # a release tag: v<version>
      path: charts/kube-resource-updater
      helm:
        releaseName: kube-resource-updater
        valueFiles:
          - $values/clusters/prod/kube-resource-updater/values.yaml
    - repoURL: https://git.example.com/acme/gitops.git
      targetRevision: main
      ref: values                       # exposes this repo as $values
  destination:
    server: https://kubernetes.default.svc
    namespace: kube-resource-updater
  # The webhook's in-process cert reconciler writes the caBundle at runtime.
  ignoreDifferences:
    - group: admissionregistration.k8s.io
      kind: MutatingWebhookConfiguration
      jqPathExpressions: [".webhooks[]?.clientConfig.caBundle"]
    - group: admissionregistration.k8s.io
      kind: ValidatingWebhookConfiguration
      jqPathExpressions: [".webhooks[]?.clientConfig.caBundle"]
  syncPolicy:
    automated: { prune: true, selfHeal: true }
    syncOptions:
      - CreateNamespace=true
      - ServerSideApply=true
```

`clusters/prod/kube-resource-updater/values.yaml` in `acme/gitops` holds the chart values, for example:

```yaml
config:
  prometheusUrl: http://prometheus.monitoring.svc:9090
  includeNamespaces: [my-app]
  crWriteback:
    repoUrl: https://git.example.com/acme/gitops.git
    path: manifests/kube-resource-updater
git:
  existingSecret: kube-resource-updater-git      # key: token
```

With `config.writebackMode: direct` do not let this Application manage the `ResourceOverride`
CRs themselves (see the Argo CD note under [Write-back modes](#write-back-modes)).

### Flux

A `GitRepository` for this repository and a `HelmRelease` that builds the chart from it:

```yaml
apiVersion: source.toolkit.fluxcd.io/v1
kind: GitRepository
metadata:
  name: kube-resource-updater
  namespace: flux-system
spec:
  interval: 30m
  url: https://github.com/mateus-gsilva/kube-resource-updater.git
  ref:
    tag: v0.5.7                         # a release tag: v<version>
---
apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata:
  name: kube-resource-updater
  namespace: flux-system
spec:
  interval: 30m
  releaseName: kube-resource-updater
  targetNamespace: kube-resource-updater
  install:
    createNamespace: true
  chart:
    spec:
      chart: ./charts/kube-resource-updater
      sourceRef:
        kind: GitRepository
        name: kube-resource-updater
  values:
    config:
      prometheusUrl: http://prometheus.monitoring.svc:9090
      includeNamespaces: [my-app]
      crWriteback:
        repoUrl: https://git.example.com/acme/gitops.git
        path: manifests/kube-resource-updater
    git:
      existingSecret: kube-resource-updater-git
```

Keep the values in a `ConfigMap` and reference it with `valuesFrom` if you prefer them out of the manifest.

### Plain Helm

No controller at all: clone a tag and install the directory.

```bash
git clone --depth 1 --branch v0.5.7 https://github.com/mateus-gsilva/kube-resource-updater.git
helm install kube-resource-updater ./kube-resource-updater/charts/kube-resource-updater \
  --namespace kube-resource-updater --create-namespace \
  --values my-values.yaml
```

If a controller rebuilds chart dependencies itself and cannot reach the registry the
subchart is declared against, install the published OCI chart from [Quick start](#quick-start)
instead; it carries the subchart.

## Observability

Optional and off by default, open standards only (OpenTelemetry/OTLP, the
Prometheus exposition format and Pushgateway, JSON on stdout): webhook metrics on
`/metrics`, per-run sync metrics pushed to a Pushgateway or over OTLP, traces,
a structured decision record per container, and a ready-made dashboard. To see
why one workload gets its resources, run `python main.py explain <namespace>/<workload>`
(read-only). Details in [docs/reference.md](docs/reference.md#observability).

## OOM-aware

Workloads that `OOMKilled` at limit `X` would otherwise loop forever — the Prometheus history caps at `X` so the percentile recommendation stays at `X`. The sync detects the OOM via `pod.status.containerStatuses[*].lastState.terminated.reason` and bumps the limit:

```
new_limit = trap × oomBumpFactor   (default 1.5)
```

Per-container annotations on the CR record the floor (sticky), last-event timestamp (dedupe), and human-readable history (audit). Convergence example: `100Mi → 150 → 225 → 338 → 507 → 760 Mi` in 5 syncs.

Latency is bounded by `cronjob.schedule` (default 6h). Operators on OOM-heavy clusters crank to `*/10 * * * *` and either enable GitLab auto-merge or set `config.createMr: false`. See [docs/reference.md#oom-aware-bumps](docs/reference.md#oom-aware-bumps).

## Memory safety and throttle-aware CPU

Opt-in (every default leaves behaviour as it was), for the case the OOM floor cannot cover: a workload stabilises, the 7-day window forgets a peak, the limit shrinks back, and the next peak is an OOM.

| Key | What it does |
|---|---|
| `memPeakWindow: 30d` (+ `memPeakMargin`) | The memory **limit** is never below the peak of that window plus the margin. A window longer than the Prometheus retention uses what exists. |
| `memNearMissPercent: 95` | A working set that came within 95% of the limit counts as a soft OOM: the OOM bump and sticky floor, without a crash (history entry tagged `near-miss`, deduplicated by time). |
| `oomFloorDecayDays: 14` | The sticky `oom-floor` steps down (10% per sync) after 14 quiet days, never below the peak bound or the computed value; each new OOM or near-miss doubles the delay, up to 8x. |
| `cpuThrottleThresholdPercent: 10` | p95 of the throttled share of CFS periods above 10% raises the CPU limit by `cpuThrottleBumpFactor` (1.25) as a sticky `throttle-floor`; only where a CPU limit is emitted. `cpuThrottleFloorDecayDays` decays it. |

All of them are safety increases: never held by the apply thresholds, never cut by `maxChangePercent`; `shrinkOnly` and the `max*` ceilings still win. Each has a decision-record stage (`explain` shows it) and a counter in `resource_updater_sync_safety_signals`. See [Memory safety](docs/reference.md#memory-safety) and [Throttle-aware CPU](docs/reference.md#throttle-aware-cpu).

## Per-workload overrides

Anything from the chart's `config:` block is overridable per-namespace and per-workload via `kube-resource-updater.<key>` annotations (camelCase preserved). Resolution: **workload > namespace > helm default**.

```yaml
# Namespace
metadata:
  annotations:
    kube-resource-updater.enabled: "true"
    kube-resource-updater.cpuPercentile: "0.95"           # default override
    kube-resource-updater.autoRollout: "true"              # restart on CR change (needs webhook.autoRollout.enabled)
    kube-resource-updater.inPlaceResize: "true"            # resize running pods in place first (needs webhook.inPlaceResize.enabled)

# Workload
metadata:
  annotations:
    kube-resource-updater.skipContainers: "istio-proxy"   # don't touch sidecar
    kube-resource-updater.maxMemoryLimitMi: "4096"        # workload-specific ceiling
    kube-resource-updater.oomFloorEnabled: "false"        # bumps are one-shot for this one
```

Unknown keys log a typo warning at sync time. See the [annotations reference](docs/reference.md#annotations-reference) for the full catalogue.

## Local development

```bash
# Install deps
pip install -r requirements.txt

# Point CONFIG_FILE at a local config (same shape as the chart's `config:` block)
cat > config.yaml <<'EOF'
config:
  prometheusUrl: http://localhost:9090
  createMr: false                 # direct push; no token needed for local testing
  crWriteback:
    repoUrl: https://gitlab.example.com/infra/cluster-gitops.git
    path: manifests/kube-resource-updater
EOF

# Dry-run sync against the live cluster (no git writes); uses your kubeconfig
CONFIG_FILE=./config.yaml DRY_RUN=true python3 main.py sync

# QA: ~3,100 unit assertions across all features (needs `pip install -r requirements.txt`)
python3 tools/qa_params.py
```

The full local-dev runbook (Prometheus port-forward, connectivity check, dry-run output checks) is in [docs/reference.md](docs/reference.md#running-locally).

## Documentation

- [`docs/reference.md`](docs/reference.md) — full reference: annotations, config keys, Prometheus queries, RBAC, helm values.
- [`docs/webhook-migration.md`](docs/webhook-migration.md) — design doc for the webhook + CRD architecture.
- [`charts/kube-resource-updater/README.md`](charts/kube-resource-updater/README.md) — chart install + key values.
- [`ROADMAP.md`](ROADMAP.md) — planned features and known gaps.
- [`CHANGELOG.md`](CHANGELOG.md) — release history.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for the local-dev setup, the QA
contract (every change ships with an assert), the chart-bump release
process, and the code-style expectations (PEP 604 type hints, comment
*why* not *what*, tag-first log lines).

## License

[Apache License 2.0](LICENSE). Actively developed. The image and the Helm chart
are published to GHCR on every release (see [Quick start](#quick-start)); an
Artifact Hub listing is planned. [ROADMAP.md](ROADMAP.md) tracks the remaining
items.
