# kube-resource-updater

Prometheus-driven, GitOps-friendly continuous resource right-sizing for Kubernetes workloads. The chart deploys a scheduled **sync CronJob** that turns Prometheus usage history into `ResourceOverride` CRs committed back to Git, and an in-cluster **mutating admission webhook** that applies those CRs to pods at admission time — so it works with any GitOps engine (Argo CD, Flux, plain kubectl).

## TL;DR

```console
helm install kube-resource-updater \
  oci://ghcr.io/mateus-gsilva/charts/kube-resource-updater \
  --namespace kube-resource-updater --create-namespace \
  --set config.prometheusUrl=http://prometheus-operated.monitoring.svc.cluster.local:9090 \
  --set config.crWriteback.repoUrl=https://gitlab.example.com/infra/cluster-gitops.git \
  --set config.crWriteback.path=manifests/kube-resource-updater \
  --set git.token=<git-token>
```

To install from this repository instead of the registry (Argo CD, Flux, or a plain checkout), see [Install from Git](../../README.md#install-from-git). The `common` subchart is committed under `charts/`, so no `helm dependency build` is needed.

## Introduction

This chart bootstraps a [kube-resource-updater](https://github.com/mateus-gsilva/kube-resource-updater) deployment on a Kubernetes cluster using the [Helm](https://helm.sh) package manager. It installs:

- A **CronJob** that runs the sync loop on a schedule (default every 6h): lists opted-in namespaces, queries Prometheus, computes CPU/memory recommendations, detects `OOMKilled` events, and writes `ResourceOverride` CRs to Git (direct push or Merge Request).
- A **mutating + validating admission webhook** Deployment that patches pod resources from matching CRs at admission time and rejects conflicting CRs. It manages its own serving certificate in-process — no cert-manager dependency.
- The **`ResourceOverride` CRD** (`kube-resource-updater.io/v1`), with or without the webhook (`crds.install`, default `true`).
- All cluster-scoped RBAC, bindings, and a ServiceAccount.
- Optional `PodDisruptionBudget`, `ServiceMonitor`, `PrometheusRule`, `NetworkPolicy`, and `extraDeploy` resources.

## Prerequisites

- Kubernetes 1.27+
- Helm 3.8.0+ (OCI registry support)
- A reachable Prometheus endpoint with workload CPU/memory history
- A Git repository and token where `ResourceOverride` CRs are committed

## Installing the Chart

The chart is published to GHCR as an OCI artifact; the default `image.repository` already points at the published image, so no image override is needed.

```console
helm install kube-resource-updater \
  oci://ghcr.io/mateus-gsilva/charts/kube-resource-updater --version 0.5.5 \
  --namespace kube-resource-updater --create-namespace \
  --values my-values.yaml
```

Minimum `my-values.yaml`:

```yaml
config:
  prometheusUrl: "http://prometheus-operated.monitoring.svc.cluster.local:9090"
  crWriteback:
    repoUrl: "https://gitlab.example.com/infra/cluster-gitops.git"
    branch: "main"
    path: "manifests/kube-resource-updater"

git:
  existingSecret: kube-resource-updater-git   # contains key 'token'
  # or inline: token: "<gitlab-or-github-token>"
```

`config.prometheusUrl` and both `config.crWriteback.{repoUrl,path}` are required when the CronJob is enabled — the chart fails the render with a clear message if any is missing.

## Uninstalling the Chart

```console
helm uninstall kube-resource-updater --namespace kube-resource-updater
```

This removes all chart-managed resources. The `ResourceOverride` CRD and any CRs are intentionally left in place; delete them manually if you no longer need them:

```console
kubectl delete crd resourceoverrides.kube-resource-updater.io
```

## Architecture

Two long-lived workloads share the same image and `ConfigMap`:

| Workload | Purpose |
| --- | --- |
| `CronJob` `kube-resource-updater` | Periodic sync: list opted-in namespaces, query Prometheus, compute recommendations, scan pod statuses for OOMKilled events, write CRs to Git (direct push or Merge Request). |
| `Deployment` `kube-resource-updater-webhook` | Long-running: serves `MutatingAdmissionReview` (patches pod resources from matching `ResourceOverride` CRs) + `ValidatingAdmissionReview` (rejects selector-overlap conflicts). Also runs the in-process cert reconciler, the status writer, and the auto-rollout watcher. |

Opt-in is by Namespace annotation `kube-resource-updater.enabled: "true"`, or by `config.includeNamespaces` / `config.defaultEnabled` (minus `config.excludeNamespaces`) — see [Namespace selection](../../docs/reference.md#namespace-selection). Everything else (per-workload skip, autoRollout, OOM detection toggles, percentile / window / margin overrides) is annotation-driven and follows the **workload > namespace > Helm default** hierarchy.

## Parameters

### Global parameters

| Name | Description | Value |
| ---- | ----------- | ----- |
| `global.imageRegistry` | Global container image registry applied to all images | `""` |
| `global.imagePullSecrets` | Global container registry secret names as an array | `[]` |
| `kubeVersion` | Override Kubernetes version | `""` |
| `nameOverride` | Override the chart name | `""` |
| `fullnameOverride` | Override the full release name | `""` |
| `commonLabels` | Labels added to all resources | `{}` |
| `commonAnnotations` | Annotations added to all resources | `{}` |
| `clusterDomain` | Kubernetes cluster domain | `cluster.local` |
| `extraDeploy` | Extra manifests to deploy | `[]` |

### Diagnostic mode

| Name | Description | Value |
| ---- | ----------- | ----- |
| `diagnosticMode.enabled` | Run the container in sleep mode for debugging | `false` |
| `diagnosticMode.command` | Command override in diagnostic mode | `["sleep"]` |
| `diagnosticMode.args` | Args override in diagnostic mode | `["infinity"]` |

### Image

| Name | Description | Value |
| ---- | ----------- | ----- |
| `image.registry` | Container image registry | `ghcr.io` |
| `image.repository` | Container image repository | `mateus-gsilva/kube-resource-updater` |
| `image.tag` | Image tag (immutable tags recommended). Empty pins the image to the chart appVersion. | `""` |
| `image.digest` | Image digest (e.g. sha256:abc...) for an immutable pin; overrides image.tag when set | `""` |
| `image.pullPolicy` | Image pull policy | `IfNotPresent` |
| `image.pullSecrets` | Image pull secret names as an array | `[]` |

### CronJob parameters

| Name | Description | Value |
| ---- | ----------- | ----- |
| `cronjob.enabled` | Deploy the sync CronJob and its RBAC. Each cluster runs its own sync (it reads that cluster's workloads, Prometheus and live CRs). Set to false only for a webhook-only install. | `true` |
| `cronjob.suspend` | Kill switch — suspend the sync CronJob (no new runs; the webhook keeps applying existing CRs) | `false` |
| `cronjob.schedule` | Cron schedule expression | `0 */6 * * *` |
| `cronjob.timeZone` | Timezone (requires k8s >= 1.27) | `UTC` |
| `cronjob.concurrencyPolicy` | Forbid prevents overlapping runs | `Forbid` |
| `cronjob.successfulJobsHistoryLimit` | Number of successful jobs to retain | `3` |
| `cronjob.failedJobsHistoryLimit` | Number of failed jobs to retain | `1` |
| `cronjob.startingDeadlineSeconds` | Deadline in seconds for starting the job if it misses scheduled time | `""` |
| `cronjob.activeDeadlineSeconds` | Maximum duration in seconds the job may be active | `1800` |
| `cronjob.ttlSecondsAfterFinished` | Clean up finished Jobs after this many seconds | `3600` |
| `cronjob.backoffLimit` | Number of retries before marking the job failed | `2` |
| `cronjob.restartPolicy` | Pod restart policy | `OnFailure` |
| `command` | Override default container command | `[]` |
| `args` | Override default container args | `["sync"]` |

### Application config

| Name | Description | Value |
| ---- | ----------- | ----- |
| `config.writebackMode` | Write-back mode: "gitops" (commit to git) \| "direct" (apply to the cluster API) | `gitops` |
| `config.direct.adoptForeignCRs` | Take over CRs whose spec another field manager owns (e.g. still applied by Argo CD). Default false — such CRs are skipped (no apply, no delete) with an error; enable for one deliberate migration sync. | `false` |
| `config.gitProvider` | Git provider override: "" (auto-detect from repoUrl) \| "auto" \| "gitlab" \| "github" When empty, the tool infers the provider from the repoUrl host (github.com / github.* → GitHub; everything else → GitLab). Override here to force a specific provider or to wire GitHub Enterprise Server alongside a custom gitApiUrl. | `""` |
| `config.dryRun` | Skip git/MR operations and cluster writes (log only). The webhook logs, rather than performs, its autoRollout restarts (existing CRs are still applied at admission). In `direct` mode the sync ServiceAccount then gets read verbs only — no create/patch/delete on `resourceoverrides`, no `events`. A namespace/workload `dryRun: "false"` annotation cannot lift it; flip this value (and upgrade) to go live. | `false` |
| `config.createMr` | Open a GitLab MR (default) — false = direct push to crWriteback.branch | `true` |
| `config.gitAuthorName` | Git commit author name | `kube-resource-updater` |
| `config.gitAuthorEmail` | Git commit author email | `kube-resource-updater@cluster.local` |
| `config.cpuLimitMultiplier` | CPU limit = target × N (fallback when Prometheus unavailable) | `4` |
| `config.memoryLimitMultiplier` | Memory limit = target × N (fallback when Prometheus unavailable) | `3` |
| `config.minCpuLimitM` | Minimum CPU limit in millicores | `0` |
| `config.minMemoryLimitMi` | Minimum memory limit in MiB (0 = disabled) | `0` |
| `config.logLevel` | Log level: DEBUG, INFO, WARNING, ERROR | `INFO` |
| `config.logFormat` | Log format: text or json | `text` |
| `config.logColor` | ANSI-color output for text logs: auto (color when text format), always, never. Default "auto" emits muted 256-color escapes tuned for white-bg log viewers (Argo CD, GitLab Job logs, xterm-light). Set "never" to drop the escape sequences entirely (e.g. when piping through a non-ANSI-aware aggregator). JSON format already strips ANSI regardless. | `auto` |
| `config.cpuGoal` | CPU recommendation goal preset (savings \| balanced \| reliability; empty = none) | `""` |
| `config.memGoal` | Memory recommendation goal preset (savings \| balanced \| reliability; empty = none) | `""` |
| `config.cpuPercentile` | Percentile for CPU request estimation (empty = cpuGoal preset, else 0.90) | `""` |
| `config.memPercentile` | Percentile for memory request estimation (empty = memGoal preset, else 0.90) | `""` |
| `config.cpuRequestWindow` | Lookback window for CPU request percentile | `3d` |
| `config.memRequestWindow` | Lookback window for memory request percentile | `8d` |
| `config.cpuLimitWindow` | Lookback window for CPU limit (max_over_time) | `7d` |
| `config.memLimitWindow` | Lookback window for memory limit (max_over_time) | `7d` |
| `config.marginFraction` | Global fallback margin when per-type margins are not set (0 = no automatic margin) | `0.10` |
| `config.minCpuRequestM` | Minimum CPU request in millicores (0 = disabled) | `0` |
| `config.coldStartCpuFloorM` | Cold-start CPU floor in millicores applied when Prometheus has no history for the container | `10` |
| `config.minMemoryRequestMi` | Minimum memory request in MiB (0 = disabled) | `0` |
| `config.maxCpuRequestM` | Maximum CPU request in millicores (0 = disabled) | `0` |
| `config.maxMemoryRequestMi` | Maximum memory request in MiB (0 = disabled) | `0` |
| `config.maxCpuLimitM` | Maximum CPU limit in millicores (0 = disabled) | `0` |
| `config.maxMemoryLimitMi` | Maximum memory limit in MiB (0 = disabled) | `0` |
| `config.roundValues` | Round all computed resource values up to nearest order-of-magnitude step (101→200, 11→20) | `false` |
| `config.growOnly` | Global grow-only mode: only increase resource values, never decrease. Per-app annotation overrides. | `false` |
| `config.shrinkOnly` | Global shrink-only mode: only decrease resource values, never increase. Per-app annotation overrides. | `false` |
| `config.emitCpuLimits` | Write limits.cpu into the CR (false = requests-only CPU) | `true` |
| `config.maxChangePercent` | Max % a value may move per sync vs its current value (0 = disabled) | `0` |
| `config.cooldownHours` | Minimum hours between non-OOM changes of one workload (0 = disabled) | `0` |
| `config.minCpuChangeM` | Minimum CPU change in millicores worth writing (0 = no unit threshold) | `0` |
| `config.minCpuChangePercent` | Minimum CPU change in percent of max(current, new) worth writing (0 = no percent threshold, at most 100) | `0` |
| `config.minMemoryChangeMi` | Minimum memory change in MiB worth writing (0 = no unit threshold) | `0` |
| `config.minMemoryChangePercent` | Minimum memory change in percent of max(current, new) worth writing (0 = no percent threshold, at most 100) | `0` |
| `config.limitPolicy` | Limit policy for cpu and memory: "compute" \| "raiseLimitsIfNeeded" \| "keepLimits" | `compute` |
| `config.cpuLimitPolicy` | Per-resource override of limitPolicy for cpu ("" inherits) | `""` |
| `config.memoryLimitPolicy` | Per-resource override of limitPolicy for memory ("" inherits) | `""` |
| `config.limitRaiseRatio` | raiseLimitsIfNeeded: the raised limit is request x N (1.0 = the request itself; range 1.0-10.0) | `1.0` |
| `config.hpaMode` | How to treat an autoscaler on a Utilization target: ignore, adjust, preserve or preserveUnlessUnderProvisioned. `ignore` changes nothing on upgrade and renders no autoscaler RBAC | `ignore` |
| `config.hpaTargetMin` | Lowest target (percent) the tool will write to an autoscaler | `50` |
| `config.hpaTargetMax` | Highest target (percent) the tool will write to an autoscaler | `90` |
| `config.hpaSkipScaledResources` | Never rightsize the resources an autoscaler scales on | `false` |
| `config.hpaScalePointHeadroom` | Fraction above observed usage the scale point must keep when the needed target is out of bounds | `0.2` |
| `config.hpaHeadroomLoadSignal` | For cpu, check that headroom against the workload load at minReplicas (usage summed across pods / minReplicas, never less than the per-pod usage); false = the per-pod usage alone | `true` |
| `config.hpaScaleOutFloorWindow` | Window over which an HPA that scaled out above minReplicas keeps the cpu request at its anchored value, and over which the headroom rule reads the cpu burst peak (a Prometheus duration; "0" or "off" = both off) | `7d` |
| `config.hpaRequestDeadbandPercent` | A request move the HPA step makes within this percent of the live request (and 5m CPU / 8Mi memory, whichever is larger) is not made, so the request does not crawl every sync (0 = always follow) | `2` |
| `config.hpaTargetDeadband` | A recomputed target within this many points of the one in effect is not written (0 = always follow) | `2` |
| `rbac.autoscalerRead` | Grant the sync read access to autoscalers under a global hpaMode ignore (per-workload opt-in by annotation) | `false` |
| `config.hpaAnchorRetentionHours` | Hours the scale-point anchor is kept without its autoscaler (0 = no grace) | `168` |
| `config.hpaAdapters` | Scaler adapter ids to look for besides plain HPAs (e.g. `[keda]`); each enabled id adds a read grant and, with `webhook.hpa.enabled`, a webhook rule | `[]` |
| `config.oomDetectionEnabled` | Detect OOMKilled and bump memory at sync time | `true` |
| `config.oomBumpFactor` | Multiplier on the limit at OOM time (1.5 = +50% headroom). Bumped value also stamped as the CR's `oom-floor` annotation. | `1.5` |
| `config.oomFloorEnabled` | Make OOM bumps sticky via `oom-floor.<container>` annotation | `true` |
| `config.memPeakWindow` | Long window whose memory working-set peak (+ `memPeakMargin`) is a floor for the memory limit ("" = off, e.g. `30d`) | `""` |
| `config.memPeakMargin` | Headroom over the long-window peak (0.10 = +10%) | `0.10` |
| `config.memNearMissPercent` | Percent of the memory limit the measured memory must reach to count as a near-miss, a soft OOM that takes the OOM bump (0 = off, e.g. 95; set `maxMemoryLimitMi` too) | `0` |
| `config.memNearMissSignal` | Memory the near-miss ratio is measured on: `rss` (page cache cannot OOM) or `working_set` | `rss` |
| `config.oomFloorDecayDays` | Days without an OOM / near-miss before the sticky OOM floor may decay (0 = never); each new event doubles the delay, capped at 8x | `0` |
| `config.oomFloorDecayStepPercent` | Largest step a floor takes down per step, in percent (also used by `cpuThrottleFloorDecayDays`) | `10` |
| `config.oomFloorDecayStepIntervalHours` | Hours between two decay steps of a floor, however often the CronJob runs (0 = every sync; also used by `cpuThrottleFloorDecayDays`) | `24` |
| `config.cpuThrottleThresholdPercent` | Throttled share of CFS periods (p95) above which the CPU limit is raised (0 = off, e.g. 10) | `0` |
| `config.cpuThrottleBumpFactor` | Multiplier on the running CPU limit when throttling is detected (1.25 = +25%) | `1.25` |
| `config.cpuThrottleMaxBumps` | Bumps in a row, without the throttling clearing, before bumping stops and the container is flagged `throttle-investigation-required` (1-20) | `3` |
| `config.cpuThrottleFloorDecayDays` | Days without a throttle bump before the throttle floor may decay (0 = never) | `0` |
| `config.safetyQueryBudgetSeconds` | Seconds the safety queries (long peak, near-miss, throttle) of one sync may take in total; then the rest get no signal (0 = no limit) | `600` |
| `config.healthGateEnabled` | Hold the recommendation when the sample window is untrustworthy | `true` |
| `config.maxRestartsInWindow` | Restarts tolerated inside the widest request window before holding (0 = gate off) | `3` |
| `config.minSampleCoverage` | Fraction of the window's evaluation points that must carry data before a percentile is trusted (0 = gate off) | `0.25` |
| `config.skipContainers` | Comma-separated container names to skip cluster-wide | `""` |
| `config.includeNamespaces` | Namespaces managed without a Namespace annotation: list of exact names or `*` / `?` globs | `[]` |
| `config.excludeNamespaces` | Namespaces never managed, even when annotated or included (always wins): exact names or globs | `[]` |
| `config.defaultEnabled` | Manage every namespace except excluded ones and those annotated `enabled: "false"` (cluster-wide opt-out). `kube-system` and the release namespace stay excluded. | `false` |
| `config.owner` | Owner label (`kube-resource-updater.io/owner`) value to use instead of `<release name>.<release namespace>`, so a renamed, reinstalled or moved release keeps the identity its ResourceOverrides already carry (at most 63 characters of `[A-Za-z0-9_.-]`, starting and ending alphanumeric) | `""` |
| `config.adoptOwners` | Former owner values whose ResourceOverrides this release adopts (relabels to its own owner, prunes when orphaned) inside its selected namespaces only. Manual alternative: `kubectl label resourceoverride <name> -n <ns> kube-resource-updater.io/owner=<new> --overwrite` | `[]` |
| `config.crWriteback.repoUrl` | Git repo URL where ResourceOverride CRs are committed (REQUIRED in gitops mode) | `""` |
| `config.crWriteback.branch` | Branch within crWriteback.repoUrl (defaults to "main") | `main` |
| `config.crWriteback.path` | In-repo directory where files land (REQUIRED in gitops mode) | `""` |
| `config.prometheusUrl` | Prometheus URL (REQUIRED when cronjob.enabled) | `""` |
| `config.prometheusHeaders` | Plain (non-secret) HTTP headers sent with every Prometheus request, e.g. X-Tenant-Id. String values only (quote numeric ids); no Authorization | `{}` |
| `config.prometheusSanityQuery` | PromQL that must return at least one series before a sync runs ("" disables the check) | `count(container_memory_working_set_bytes)` |
| `config.scrapeInterval` | Fixed cAdvisor scrape interval, e.g. "10s" (5s-2m); "" detects it (global only, no per-namespace or per-workload override) | `""` |
| `config.gitlabUsername` | DEPRECATED — use git.username instead. Kept as a config-file alias so existing ConfigMaps that carry `gitlabUsername:` continue to work without operator action. The Python side reads git.username first, falls back to gitlabUsername. | `""` |
| `config.mr.assignees` | Comma-separated GitLab usernames to assign on MR open | `""` |
| `config.mr.reviewers` | Comma-separated GitLab usernames to add as reviewers | `""` |
| `config.mr.labels` | Comma-separated MR labels | `""` |
| `config.mr.squash` | Set MR's `Squash commits when merging` flag | `false` |
| `config.mr.removeSourceBranch` | Delete source branch after merge (kept true for the historical default) | `true` |
| `config.mr.workBranch` | Source branch the tool force-pushes and opens the MR/PR from. Must start with `resource-updater/` (it is force-pushed); use one per cluster when several clusters share one gitops repo, e.g. `resource-updater/<cluster>`. | `resource-updater/sync` |

### Git credentials

| Name | Description | Value |
| ---- | ----------- | ----- |
| `git.token` | Canonical git token (provider-agnostic). Ignored when git.existingSecret is set. | `""` |
| `git.existingSecret` | Name of an existing Secret containing the git token. | `""` |
| `git.existingSecretKey` | Key within git.existingSecret that holds the token. | `token` |
| `git.apiUrl` | Optional API base URL override for GitHub Enterprise Server or self-hosted GitLab. When empty, the provider factory derives the URL from the repoUrl host. Examples: "https://ghe.mycompany.com/api/v3" (GitHub Enterprise), "https://gitlab.mycompany.com" (self-hosted GitLab). | `""` |
| `git.username` | Git HTTP username for token-based auth. Only needed when the token is a user-generated PAT that requires a username prefix (GitLab user PATs). Pipeline/project tokens and GitHub tokens do NOT need a username — they authenticate on the token alone. | `oauth2` |

### Prometheus credentials

| Name | Description | Value |
| ---- | ----------- | ----- |
| `prometheus.existingSecret` | Existing Secret holding the Prometheus credentials (required when any *Key below is set) | `""` |
| `prometheus.bearerTokenKey` | Key in the Secret holding a bearer token (sent as `Authorization: Bearer <token>`) | `""` |
| `prometheus.basicAuthUsernameKey` | Key in the Secret holding a basic-auth username | `""` |
| `prometheus.basicAuthPasswordKey` | Key in the Secret holding the basic-auth password (required with basicAuthUsernameKey) | `""` |
| `prometheus.headersKey` | Key in the Secret holding a JSON object of extra headers with secret values, e.g. {"X-Api-Key": "..."}; merged over config.prometheusHeaders | `""` |

### GitLab credentials (DEPRECATED — use git: above for new installations)

| Name | Description | Value |
| ---- | ----------- | ----- |
| `gitlab.token` | DEPRECATED — use git.token. GitLab personal/project token (ignored if existingSecret is set). | `""` |
| `gitlab.username` | DEPRECATED — use git.username. GitLab username for user-generated tokens. | `""` |
| `gitlab.existingSecret` | DEPRECATED — use git.existingSecret. Name of an existing Secret containing the token. | `""` |
| `gitlab.existingSecretKey` | DEPRECATED — use git.existingSecretKey. Key within the existing Secret. | `token` |

### ServiceAccount

| Name | Description | Value |
| ---- | ----------- | ----- |
| `serviceAccount.create` | Create the CronJob ServiceAccount | `true` |
| `serviceAccount.name` | Override the generated ServiceAccount name | `""` |
| `serviceAccount.annotations` | Extra annotations for the ServiceAccount | `{}` |
| `serviceAccount.automountServiceAccountToken` | Mount the SA token into the pod (required: the sync calls the Kubernetes API) | `true` |

### RBAC

| Name | Description | Value |
| ---- | ----------- | ----- |
| `rbac.create` | Create the ClusterRole/Role + bindings the tool needs | `true` |

### Pod Disruption Budget

| Name | Description | Value |
| ---- | ----------- | ----- |
| `pdb.create` | Create a PodDisruptionBudget | `false` |
| `pdb.minAvailable` | Minimum number of pods that must be available (mutually exclusive with maxUnavailable) | `""` |
| `pdb.maxUnavailable` | Maximum number of pods that can be unavailable (mutually exclusive with minAvailable; empty falls back to 1 unless minAvailable is set) | `""` |

### Network Policy

| Name | Description | Value |
| ---- | ----------- | ----- |
| `networkPolicy.enabled` | Enable NetworkPolicy | `false` |
| `networkPolicy.allowExternal` | Allow connections from pods without the matching label | `true` |
| `networkPolicy.allowExternalEgress` | Allow all egress traffic (required: git, k8s API, Prometheus) | `true` |
| `networkPolicy.extraIngress` | Extra ingress rules to add | `[]` |
| `networkPolicy.extraEgress` | Extra egress rules to add | `[]` |

### Pod scheduling

| Name | Description | Value |
| ---- | ----------- | ----- |
| `podAffinityPreset` | Pod affinity preset: "" (disabled), soft, hard | `""` |
| `podAntiAffinityPreset` | Pod anti-affinity preset: "" (disabled), soft, hard | `""` |
| `nodeAffinityPreset` | Node affinity preset | `{"type":"","key":"","values":[]}` |
| `nodeAffinityPreset.type` | Node affinity type: "" (disabled), soft, hard | `""` |
| `nodeAffinityPreset.key` | Node label key to match | `""` |
| `nodeAffinityPreset.values` | Node label values to match | `[]` |
| `affinity` | Raw affinity rules (overrides presets when set) | `{}` |
| `nodeSelector` | Node label selector for pod assignment | `{}` |
| `tolerations` | Tolerations for pod assignment | `[]` |
| `topologySpreadConstraints` | Topology spread constraints | `[]` |
| `hostAliases` | Custom /etc/hosts entries for pods | `[]` |
| `priorityClassName` | Priority class name | `""` |
| `schedulerName` | Custom scheduler name | `""` |
| `terminationGracePeriodSeconds` | Grace period in seconds before SIGKILL | `30` |

### Pod metadata

| Name | Description | Value |
| ---- | ----------- | ----- |
| `podAnnotations` | Extra annotations for pods | `{}` |
| `podLabels` | Extra labels for pods | `{}` |

### Security contexts

| Name | Description | Value |
| ---- | ----------- | ----- |
| `podSecurityContext.enabled` | Enable the pod-level security context | `true` |
| `podSecurityContext.fsGroup` | Group ID for the volumes mounted into the pod | `1001` |
| `podSecurityContext.runAsUser` | User ID for all containers in the pod | `1001` |
| `podSecurityContext.runAsGroup` | Primary group ID for all containers in the pod | `1001` |
| `podSecurityContext.runAsNonRoot` | Require the pod's containers to run as a non-root user | `true` |
| `podSecurityContext.seccompProfile.type` | Seccomp profile for all containers (RuntimeDefault required by PSA `restricted`) | `RuntimeDefault` |
| `containerSecurityContext.enabled` | Enable the container-level security context | `true` |
| `containerSecurityContext.runAsNonRoot` | Require the container to run as a non-root user | `true` |
| `containerSecurityContext.runAsUser` | User ID for the container | `1001` |
| `containerSecurityContext.allowPrivilegeEscalation` | Allow privilege escalation in the container | `false` |
| `containerSecurityContext.readOnlyRootFilesystem` | Mount the container root filesystem as read-only | `true` |
| `containerSecurityContext.capabilities.drop` | List of Linux capabilities to drop | `["ALL"]` |
| `resources` | Container resource requests and limits | `{"requests":{"cpu":"100m","memory":"128Mi"},"limits":{"cpu":"500m","memory":"256Mi"}}` |

### CustomResourceDefinition

| Name | Description | Value |
| ---- | ----------- | ----- |
| `crds.install` | Render the `ResourceOverride` CRD. Independent of `webhook.enabled`: the sync CronJob reads `resourceoverrides` in every mode (including dry run), so a CronJob-only install needs the CRD too. Kept on `helm uninstall` (`helm.sh/resource-policy: keep`). Set `false` when another release or `kubectl apply` owns it. | `true` |

> **Two releases in one cluster** (say a dry-run release for some namespaces and a live one for others): install the **second release** with `crds.install: false` (the CRD is cluster-scoped and has one owner), a distinct release name, and disjoint `config.includeNamespaces`, with `webhook.restrictToSelectedNamespaces: true` on both. Every `ResourceOverride` the tool writes carries `kube-resource-updater.io/owner: <releaseName>.<releaseNamespace>`, and each release prunes only its own. Details: docs/reference.md, "Two releases in one cluster".

> **Upgrading a CronJob-only install that applied the CRD by hand:** either set `crds.install: false`, or let the release adopt it first:
> `kubectl annotate crd resourceoverrides.kube-resource-updater.io meta.helm.sh/release-name=<release> meta.helm.sh/release-namespace=<namespace> --overwrite` and
> `kubectl label crd resourceoverrides.kube-resource-updater.io app.kubernetes.io/managed-by=Helm --overwrite`.
> Without one of the two the upgrade fails with "exists and cannot be imported into the current release".

### Mutation Webhook

| Name | Description | Value |
| ---- | ----------- | ----- |
| `webhook.enabled` | Enable the mutation webhook Deployment, Service, MutatingWebhookConfiguration, and (when validating.enabled) the ValidatingWebhookConfiguration. The webhook owns its own serving cert through an in-process reconciler — no cert-manager dependency. | `false` |
| `webhook.replicaCount` | Number of webhook replicas (1 = single-runner; ≥ 2 for HA, see trade-offs above) | `1` |
| `webhook.revisionHistoryLimit` | Number of old ReplicaSets to retain for rollback. 0 keeps only the current one. Default 10 (Kubernetes default). Lower values shrink the ArgoCD UI tree for clusters that get frequent webhook image bumps; 0 means no rollback history (`kubectl rollout undo` won't work, but live deploy is unaffected). | `10` |
| `webhook.deploymentAnnotations` | Annotations on the webhook Deployment's own metadata (NOT the pod template — use podAnnotations for that). For controllers that read Deployment-level annotations, e.g. Stakater Reloader: `configmap.reloader.stakater.com/reload: <configmap-name>`. | `{}` |
| `webhook.port` | TLS port the webhook listens on for AdmissionReview | `9443` |
| `webhook.metricsPort` | Plain-HTTP port for /healthz, /readyz, /metrics | `8080` |
| `webhook.failurePolicy` | Behaviour when webhook is unreachable. `Ignore` lets pods admit with chart defaults; `Fail` blocks the pod. | `Ignore` |
| `webhook.timeoutSeconds` | Per-request admission timeout | `5` |
| `webhook.sideEffects` | Standard k8s admission field; `None` documents that the webhook does not affect external state | `None` |
| `webhook.resources.requests` | CPU/memory requests for the webhook pod | `{"cpu":"50m","memory":"96Mi"}` |
| `webhook.resources.limits` | CPU/memory limits for the webhook pod | `{"cpu":"200m","memory":"256Mi"}` |
| `webhook.tls.mode` | Serving-cert source: "self" (in-process reconciler) \| "existingSecret" (operator-provided kubernetes.io/tls Secret) | `self` |
| `webhook.tls.secretName` | existingSecret mode: name of the kubernetes.io/tls Secret (tls.crt + tls.key) to mount | `""` |
| `webhook.tls.caBundle` | existingSecret mode: base64-encoded PEM of the CA that signed the serving cert (rendered into the webhook configurations) | `""` |
| `webhook.tls.reloadIntervalSeconds` | existingSecret mode: how often the webhook checks the mounted cert for rotation | `30` |
| `webhook.caBundle` | Legacy; only honoured in tls.mode "self" (default empty → the in-process reconciler owns the field, which also overwrites any value set here). For an externally managed cert use webhook.tls.mode=existingSecret + webhook.tls.caBundle. | `""` |
| `webhook.restrictToSelectedNamespaces` | Render `kubernetes.io/metadata.name In [config.includeNamespaces]` into the webhook's namespaceSelector, so a defect in the webhook cannot reach any namespace outside the list. Needs a non-empty `config.includeNamespaces` of plain names (no globs) and `config.defaultEnabled: false`, else the render fails. Namespaces opted in only by annotation are NOT reached by the webhook in this mode (the sync still writes their CRs, nothing applies them). The `NotIn` guards (release namespace, kube-system) stay. | `false` |
| `webhook.validating.enabled` | Reject CR creates/updates whose selector + container set overlaps an existing CR in the same namespace. | `true` |
| `webhook.hpa.enabled` | Mutate autoscaler targets at admission from ResourceOverride `spec.hpa` (separate webhook entry, `failurePolicy: Ignore`). GitOps engines see drift on `spec.metrics`: see docs/reference.md | `false` |
| `webhook.hpa.readmitOnChange` | With `webhook.hpa.enabled`: when a ResourceOverride's `spec.hpa` changes (and once per CR at webhook startup) touch the autoscaler it names (an annotation, never `spec`) so the apiserver re-admits it and the new targets apply right away. Adds `get` + `patch` on autoscalers to the webhook ClusterRole; `false` drops the grant and a changed target waits for the autoscaler's next create or update | `true` |
| `webhook.autoRollout.enabled` | Turn on the auto-rollout machinery (watcher + apps/* patch RBAC + get/list on pods). Restarts nothing by itself: each workload must be opted in by the `kube-resource-updater.autoRollout` annotation (workload > Namespace) or by `defaultEnabled`. | `false` |
| `webhook.autoRollout.defaultEnabled` | Release-wide default of the opt-in when neither the workload nor its Namespace sets the `kube-resource-updater.autoRollout` annotation. Needs `enabled: true`. An annotation `"false"` still opts a Namespace / workload out. | `false` |
| `webhook.autoRollout.debounceSeconds` | How long to wait after the last CR change before patching the workload's PodTemplate. | `30` |
| `webhook.autoRollout.maxConcurrent` | Max workload rollouts in progress at once (0 = unlimited) | `1` |
| `webhook.autoRollout.minIntervalSeconds` | Minimum seconds between two restarts (0 = no spacing) | `0` |
| `webhook.autoRollout.rolloutTimeoutSeconds` | Seconds a restarted workload counts against maxConcurrent before its slot is released (also released after 3 consecutive status read errors) | `600` |
| `webhook.inPlaceResize.enabled` | Turn on the in-place resize machinery (CR watcher + pods get/list + pods/resize patch RBAC). Resizes nothing by itself: each workload must be opted in by the `kube-resource-updater.inPlaceResize` annotation (workload > Namespace) or by `defaultEnabled`. Needs Kubernetes 1.33+ (GA in 1.35). | `false` |
| `webhook.inPlaceResize.defaultEnabled` | Release-wide default of the opt-in when neither the workload nor its Namespace sets the `kube-resource-updater.inPlaceResize` annotation. Needs `enabled: true`. | `false` |
| `webhook.inPlaceResize.limits` | Also LOWER (or add) cpu/memory limits in place; limit increases are always applied. Off by default: JVM/.NET/Node runtimes derive heap and threads from the limit at start, so a lower limit could OOM a heap sized for the old one. | `false` |
| `webhook.inPlaceResize.allowRestartContainer` | Resize containers whose `resizePolicy` for a changed resource is `RestartContainer` (the kubelet restarts that container). Off: such containers are skipped and fall back to the rollout. | `false` |
| `webhook.inPlaceResize.debounceSeconds` | How long to wait after the last CR change before resizing a workload's pods. | `30` |
| `webhook.inPlaceResize.maxConcurrent` | Pods of one workload being resized at once (a pod counts until the kubelet reports the result or observeTimeoutSeconds pass) | `1` |
| `webhook.inPlaceResize.podIntervalSeconds` | Minimum seconds between two pod resizes of the same workload | `2` |
| `webhook.inPlaceResize.observeTimeoutSeconds` | Seconds to watch a resized pod's conditions (PodResizePending / PodResizeInProgress) before moving on | `120` |
| `webhook.inPlaceResize.skipKubeVersionCheck` | Skip the render-time check that the target Kubernetes is 1.33+ (pods/resize). Only for `helm template` against a version Helm cannot see; the webhook still checks discovery at start. | `false` |
| `webhook.status.enabled` | Write CR.status.appliedToPodCount + lastAppliedAt; controls the RBAC verb on resourceoverrides/status too. | `false` |
| `webhook.status.flushIntervalSeconds` | Coalesce window for the status writer (seconds). | `30` |
| `webhook.metrics.serviceMonitor.enabled` | Create a ServiceMonitor for /metrics | `false` |
| `webhook.metrics.serviceMonitor.namespace` | Namespace for the ServiceMonitor (defaults to release namespace) | `""` |
| `webhook.metrics.serviceMonitor.interval` | Scrape interval | `"30s"` |
| `webhook.metrics.serviceMonitor.scrapeTimeout` | Scrape timeout (empty = the operator's default; must be < interval) | `""` |
| `webhook.metrics.serviceMonitor.labels` | Extra labels. Must match your Prometheus operator's serviceMonitorSelector — e.g. `release: kube-prometheus-stack` (the Helm release name of your kube-prometheus-stack install). Empty by default: with a strict selector the ServiceMonitor is silently NOT scraped until this is set. | `{}` |
| `webhook.metrics.serviceMonitor.annotations` | Extra annotations on the ServiceMonitor | `{}` |
| `webhook.metrics.podMonitor.enabled` | Create a PodMonitor for /metrics (alternative to the ServiceMonitor: selects the webhook pods directly, no Service involved) | `false` |
| `webhook.metrics.podMonitor.namespace` | Namespace for the PodMonitor (defaults to release namespace) | `""` |
| `webhook.metrics.podMonitor.interval` | Scrape interval | `"30s"` |
| `webhook.metrics.podMonitor.scrapeTimeout` | Scrape timeout (empty = the operator's default; must be < interval) | `""` |
| `webhook.metrics.podMonitor.labels` | Extra labels. Must match your Prometheus operator's podMonitorSelector. Empty by default: with a strict selector the PodMonitor is silently NOT scraped until this is set. | `{}` |
| `webhook.metrics.podMonitor.annotations` | Extra annotations on the PodMonitor | `{}` |
| `webhook.metrics.prometheusRule.enabled` | Create a PrometheusRule with webhook alerting rules (requires prometheus-operator). Pairs with serviceMonitor.enabled — alerts on the webhook failing open (failurePolicy: Ignore) so a down webhook pages instead of silently admitting pods with chart-default resources. | `false` |
| `webhook.metrics.prometheusRule.namespace` | Namespace for the PrometheusRule (defaults to release namespace) | `""` |
| `webhook.metrics.prometheusRule.labels` | Extra labels for the PrometheusRule. Must match your Prometheus operator's ruleSelector — e.g. `release: kube-prometheus-stack`. Empty by default: with a strict selector the rules are silently NOT loaded until this is set. | `{}` |
| `webhook.metrics.prometheusRule.annotations` | Extra annotations on the PrometheusRule | `{}` |
| `webhook.podDisruptionBudget.enabled` | Create a PDB for the webhook Deployment. Default false because the chart's `webhook.replicaCount: 1` default plus a PDB with `minAvailable: 1` would block every node drain involving the webhook pod (single replica can't satisfy the budget). Operators who bump replicaCount to >= 2 should flip this to true. Chart's validate.yaml fails install when PDB is on with replicaCount=1. | `false` |
| `webhook.podDisruptionBudget.minAvailable` | Minimum number of available webhook replicas | `1` |
| `webhook.nodeSelector` | Node selector for webhook pods | `{}` |
| `webhook.tolerations` | Tolerations for webhook pods | `[]` |
| `webhook.affinity` | Affinity rules for webhook pods (empty = the chart applies soft anti-affinity by hostname) | `{}` |
| `webhook.topologySpreadConstraints` | Topology spread constraints for webhook pods. A constraint without its own `labelSelector` gets the webhook's pod selector, so it spreads the webhook replicas. (The sync CronJob has its own top-level `topologySpreadConstraints`.) Example: `[{maxSkew: 1, topologyKey: kubernetes.io/hostname, whenUnsatisfiable: DoNotSchedule, matchLabelKeys: [pod-template-hash]}, {maxSkew: 1, topologyKey: topology.kubernetes.io/zone, whenUnsatisfiable: ScheduleAnyway, matchLabelKeys: [pod-template-hash]}]`. `matchLabelKeys` (Kubernetes 1.27+) keeps a rolling update from skewing the count, so a hard constraint cannot wedge it; without it use `ScheduleAnyway`. | `[]` |

### Observability

Metrics, traces and decision logs; all optional and off by default. See [docs/reference.md#observability](../../docs/reference.md#observability).

| Name | Description | Value |
| ---- | ----------- | ----- |
| `observability.otel.endpoint` | OTLP/HTTP collector base URL (e.g. `http://otel-collector:4318`), exported as OTEL_EXPORTER_OTLP_ENDPOINT. Empty (default) = OpenTelemetry fully off: the SDK is never started and no exporter is built. Only http/protobuf is supported. | `""` |
| `observability.otel.serviceName` | OTEL_SERVICE_NAME for BOTH the sync and the webhook. Empty = `kube-resource-updater-sync` / `kube-resource-updater-webhook`. | `""` |
| `observability.otel.resourceAttributes` | Extra resource attributes (map) merged into OTEL_RESOURCE_ATTRIBUTES, next to the chart-set `service.version` and `k8s.namespace.name`. Values must not contain commas. | `{}` |
| `observability.otel.traces.enabled` | Export traces when an endpoint is set. false sets OTEL_TRACES_EXPORTER=none. | `true` |
| `observability.otel.metrics.enabled` | Also push metrics over OTLP when an endpoint is set. Off by default: Prometheus scrape (webhook) and the Pushgateway (sync) are the primary paths, and many collectors do not ingest OTLP metrics. Leaving it off sets OTEL_METRICS_EXPORTER=none. | `false` |
| `observability.otel.tracesSampler` | OTEL_TRACES_SAMPLER (e.g. `parentbased_traceidratio`). Empty = the SDK default (parentbased_always_on). A busy cluster's webhook should sample. | `""` |
| `observability.otel.tracesSamplerArg` | OTEL_TRACES_SAMPLER_ARG (e.g. `0.1`) | `""` |
| `observability.otel.timeoutMs` | OTEL_EXPORTER_OTLP_TIMEOUT in milliseconds (empty = 5000). Bounds every export; a dead collector can never stall a sync or an admission. | `""` |
| `observability.otel.headers` | Extra OTLP request headers (map), rendered as OTEL_EXPORTER_OTLP_HEADERS — e.g. a tenant header `X-Scope-OrgID`. Plain value: use headersSecret for anything sensitive. Mutually exclusive with headersSecret. | `{}` |
| `observability.otel.headersSecret.name` | Secret holding the full OTEL_EXPORTER_OTLP_HEADERS string (`k1=v1,k2=v2`). Mutually exclusive with headers. | `""` |
| `observability.otel.headersSecret.key` | Key inside that Secret | `"headers"` |
| `observability.metrics.perContainer.enabled` | Sync: publish the per-container decision gauges (current / raw Prometheus / recommended request and limit, delta, OOM bump) labelled namespace, workload, container, resource. Off by default: it is one series per container per resource per gauge. | `false` |
| `observability.metrics.perContainer.maxSeries` | Hard cap on containers published per run (the rest are dropped with a warning) | `2000` |
| `observability.pushgateway.url` | Sync: Pushgateway to push the run's metrics to at the end (e.g. `http://pushgateway:9091`). Empty = no push. The run's metrics replace the group (PUT) so nothing stale lingers; the last-success timestamp lives in its own `kind=last_success` group and is only written on success. | `""` |
| `observability.pushgateway.job` | Pushgateway `job` label | `"kube-resource-updater"` |
| `observability.pushgateway.cluster` | Value of an extra `cluster` grouping label. Set it when several clusters push to one gateway. | `""` |
| `observability.pushgateway.grouping` | Extra grouping labels (map). The chart always groups by `release` (release name) and `release_namespace`, so two installs never replace each other's run; values must not contain commas or `=`. | `{}` |
| `observability.pushgateway.timeoutSeconds` | Push timeout; a down gateway never fails the sync | `5` |
| `observability.pushgateway.existingSecret` | Secret with basic-auth credentials for the gateway (keys usernameKey / passwordKey). Empty = no auth. | `""` |
| `observability.pushgateway.usernameKey` | Key of the username in existingSecret | `"username"` |
| `observability.pushgateway.passwordKey` | Key of the password in existingSecret | `"password"` |
| `observability.decisionRecords.enabled` | Sync: log one structured decision record per container per resource (inputs, every guard in order with before/after, final value). Pair with `config.logFormat: json`. Schema: docs/reference.md#decision-records. | `false` |
| `observability.dashboard.enabled` | Render a ConfigMap holding the dashboard JSON (also shipped as dashboards/kube-resource-updater.json for provisioning elsewhere). Needs the `webhook.metrics.*` scrape and, for the run panels, the Pushgateway. | `false` |
| `observability.dashboard.namespace` | Namespace of the ConfigMap (empty = release namespace). Set it to the namespace your dashboard sidecar watches. | `""` |
| `observability.dashboard.labels` | Labels on the ConfigMap. The default is the label the common dashboard sidecars select on; set the value to "" to drop it. | `{"grafana_dashboard":"1"}` |
| `observability.dashboard.annotations` | Annotations on the ConfigMap, e.g. a sidecar folder annotation `grafana_folder: Platform` | `{}` |

### Extra configuration

| Name | Description | Value |
| ---- | ----------- | ----- |
| `extraEnvVars` | Extra environment variables | `[]` |
| `extraEnvVarsCM` | Name of ConfigMap with extra environment variables | `""` |
| `extraEnvVarsSecret` | Name of Secret with extra environment variables | `""` |
| `extraVolumes` | Extra volumes | `[]` |
| `extraVolumeMounts` | Extra volume mounts | `[]` |
| `initContainers` | Extra init containers | `[]` |
| `sidecars` | Extra sidecar containers | `[]` |

## Validating an install

```console
# 1. Check the CronJob has the right env from the ConfigMap
kubectl -n kube-resource-updater describe cronjob kube-resource-updater | grep -A30 Environment

# 2. Trigger a one-off sync without waiting for the schedule
kubectl -n kube-resource-updater create job --from=cronjob/kube-resource-updater kube-resource-updater-manual
kubectl -n kube-resource-updater logs -l job-name=kube-resource-updater-manual -f

# 3. Confirm the webhook is admitting (look at one new pod in an opted-in namespace)
kubectl get pod <pod> -o jsonpath='{.spec.containers[0].resources}'
```

## Verifying the chart signature

Chart releases are signed with [cosign](https://docs.sigstore.dev/) (keyless, via GitHub Actions OIDC). Verify a pulled chart with:

```console
cosign verify ghcr.io/mateus-gsilva/charts/kube-resource-updater:<version> \
  --certificate-identity-regexp 'https://github.com/mateus-gsilva/kube-resource-updater/.*' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

## Configuration and installation details

See [`values.yaml`](values.yaml) for the full annotated list of knobs, and:

- Tool reference, annotations, OOM-aware bump algorithm, RBAC: [`docs/reference.md`](https://github.com/mateus-gsilva/kube-resource-updater/blob/main/docs/reference.md)
- Architecture rationale + design: [`docs/webhook-migration.md`](https://github.com/mateus-gsilva/kube-resource-updater/blob/main/docs/webhook-migration.md)
- Roadmap + release history: [`ROADMAP.md`](https://github.com/mateus-gsilva/kube-resource-updater/blob/main/ROADMAP.md), [`CHANGELOG.md`](https://github.com/mateus-gsilva/kube-resource-updater/blob/main/CHANGELOG.md)

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](https://github.com/mateus-gsilva/kube-resource-updater/blob/main/LICENSE).
