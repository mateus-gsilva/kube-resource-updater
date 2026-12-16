# kube-resource-updater — Roadmap

Pending work and known gaps. Release history in [CHANGELOG.md](CHANGELOG.md).
Architecture: [docs/webhook-migration.md](docs/webhook-migration.md). Operator
reference: [docs/reference.md](docs/reference.md).

> **Complexity:** 🟢 low · 🟡 medium · 🔴 high

---

## Confirmed bugs

None open.

## Known gaps (0.x series)

| | Item |
|---|---|
| 🟢 | **GitHub assignees.** The `GitHubProvider` accepts `mr.assignees` but does not yet apply them (needs a PATCH to the Issues API); reviewer requests work. GitLab applies assignees, reviewers, and labels. TODO in `src/git_provider.py`. |
| 🟡 | **In-place resize: fallback for a `Deferred` resize** — the kubelet keeps retrying a resize it defers (not enough room on the node now) and the resizer waits indefinitely. An OOM or near-miss memory bump deferred on a full node therefore never reaches the container, which keeps getting killed at the old limit. A deferral older than a timeout (e.g. 5 minutes; immediate for an OOM / near-miss increase) should fall back to the autoRollout restart, so the pod is rescheduled where it fits. A decrease frees room another pod can take, which makes the next increase on that node more likely to be deferred. |
| 🟢 | **In-place resize: fallback on a kubelet `Error`** — `PodResizeInProgress` with reason `Error` (e.g. a memory limit lowered below current usage) is logged as a WARNING and nothing else; it should fall back to the restart like `Infeasible`. |
| 🟢 | **In-place resize: fallback for a stalled resize** — after `observeTimeoutSeconds` the resizer stops watching a resize still in progress and never acts. A resize in progress for longer than a second, longer timeout (e.g. 1 hour) should fall back to the restart. |
| 🟡 | **In-place resize: increases only** — an option (e.g. `webhook.inPlaceResize.decreases: false`) to resize in place only when a request or limit increases, and leave decreases to the next restart: a decrease frees node room another pod can take, turning the next increase into a deferral. |
| 🔴 | **Integration test suite.** The offline QA suite (~3,550 asserts) is comprehensive at the unit/render layer, but cluster-based integration tests (real apiserver + webhook + kubelet sequencing, failure injection, scale, upgrade path) are not yet automated. |

## Planned features

### Recommendation quality

| | Item |
|---|---|
| 🟡 | **Floor decay and throttle bumps under a kept-limit policy** — `oomFloorDecayDays` does not run, and `cpuThrottleThresholdPercent` reports not applicable, while a limit is the pod's own (`keepLimits` / `raiseLimitsIfNeeded`, `emitCpuLimits: false`): there the floor *is* the limit and its request follows it. A throttled container with a kept limit could be surfaced in the decision record or an alert instead of ignored. |
| 🟡 | **Per-replica view of the throttle and near-miss signals** — both take the largest value across the workload's pods, so one unhealthy replica can raise the limit for all of them. An option to use a quantile across replicas would trade that for a slower reaction. |
| 🟡 | **Limit policy for other resources** — `limitPolicy` manages `cpu` and `memory` limits only; other keys in a template's `limits` (e.g. `ephemeral-storage`) are dropped whenever a CR emits any limit, because the webhook replaces the whole `limits` sub-tree. A per-key merge in the webhook would let a kept limit stay un-pinned. |

### Write-back modes

| | Item |
|---|---|
| 🟡 | **push-only write-back mode** — `config.writebackMode: push-only` commits + pushes the work branch and stops (the user opens the PR). `gitops` and `direct` are shipped. |
| 🟡 | **Validate GitHub App auth against a live GitHub App** — App auth shipped in 0.1.4 but is **alpha**: the JWT → installation-token exchange and the "App not installed" 401/403 path are mock-tested only. Exercise against a real GitHub App install (token mint, MR open) before recommending it for production. |

### Webhook TLS

| | Item |
|---|---|
| 🟡 | **caBundle from the mounted Secret** — in `webhook.tls.mode: existingSecret` the CA is a chart value, so an issuer CA rotation is a chart upgrade. Reading `ca.crt` from the mounted Secret and patching the webhook configurations would remove that step, at the cost of giving the webhook patch rights it deliberately lacks today. |

### Autoscaling

| | Item |
|---|---|
| 🟡 | **Re-admit an autoscaler when its CR changes** — the webhook applies `spec.hpa` when the HPA is created or updated, so a CR change alone does not reach it until the next write (a GitOps sync, `kubectl apply`, or a manual `annotate`). A touch from the webhook on CR change would close the gap, mirroring `autoRollout` for pods. |
| 🟡 | **More scaler adapters** — the adapter interface (`src/hpa_adapters.py`) is in place with one implementation; others that generate an HPA from their own object can be added the same way. |
| 🟡 | **Apply a target only after the rollout of the new requests completes** — between an autoscaler change and the pod restart the scale point is off by the old/new request ratio; documented, not closed. |

### Workload coverage

| | Item |
|---|---|
| 🟡 | **Node pool awareness** — cap recommendations at the largest node available in the workload's node pool. |
| 🟡 | **Native sidecar containers (k8s 1.28+)** — the webhook only patches `/spec/containers/*`; long-running sidecars declared in `spec.initContainers` (`restartPolicy: Always`) are skipped. |

### Cost & analysis

| | Item |
|---|---|
| 🟡 | **Cost delta in MR description** — estimated monthly cost change per workload from node pricing (OpenCost or configurable price-per-core/GiB). |

### Other

- **Startup profiling via Metrics Server** — initial sizing for workloads with no Prometheus history; poll metrics-server during the startup window, capture peaks, write initial requests/limits.
- **GitOps drift: SSA reconciler for workload templates** — overrides only appear at admission, so `kubectl get deploy -o yaml` differs from running pods. Design in [docs/webhook-migration.md](docs/webhook-migration.md).
