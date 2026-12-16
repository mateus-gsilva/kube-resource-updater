# kube-resource-updater — Reference

Reads real CPU and memory usage from Prometheus and writes resource
`requests` and `limits` back to Git for every ArgoCD-managed workload,
enabling GitOps-driven rightsizing without Kubernetes VPA.

---

## Table of contents

1. [Motivation](#motivation)
2. [End-to-end walkthrough](#end-to-end-walkthrough)
3. [Running locally](#running-locally)
4. [Deploying with Helm](#deploying-with-helm)
5. [How it works](#how-it-works)
6. [Sync flow](#sync-flow)
7. [Prometheus URL](#prometheus-url)
8. [Prometheus queries](#prometheus-queries)
9. [Resource computation](#resource-computation)
10. [Write-back target](#write-back-target)
11. [Git operations and MR creation](#git-operations-and-mr-creation)
12. [Annotations reference](#annotations-reference)
13. [Configuration reference](#configuration-reference)
14. [OOM-aware bumps](#oom-aware-bumps)
15. [Memory safety](#memory-safety)
16. [Throttle-aware CPU](#throttle-aware-cpu)
17. [Sample-quality gates](#sample-quality-gates)
18. [HPA-aware rightsizing](#hpa-aware-rightsizing)
19. [Credential resolution](#credential-resolution)
20. [Effective config logging](#effective-config-logging)
21. [Commands](#commands)
22. [Kubernetes RBAC](#kubernetes-rbac)
23. [Compatibility](#compatibility)
24. [Helm chart reference](#helm-chart-reference)
25. [Observability](#observability)
26. [JSON log fields reference](#json-log-fields-reference)

---

## Motivation

### Inspired by ArgoCD Image Updater

[ArgoCD Image Updater](https://argocd-image-updater.readthedocs.io/) watches container
registries, detects new image tags, and writes them back to the git repository that
ArgoCD watches — opening a Merge Request so a human approves the bump before it goes live.

kube-resource-updater applies the same pattern to resource sizing: instead of watching
a registry, it watches Prometheus; instead of proposing an image tag update, it proposes
CPU and memory `requests` and `limits`. The result is a MR that shows exactly what changed
and by how much, waiting for approval before ArgoCD syncs it to the cluster.

### Why not Kubernetes VPA?

Vertical Pod Autoscaler is the Kubernetes-native solution for rightsizing, but it has
fundamental incompatibilities with GitOps:

| | VPA | kube-resource-updater |
|---|---|---|
| **Where recommendations land** | Directly in the running pod (mutating webhook or in-place update) | In git, as a Merge Request |
| **ArgoCD compatibility** | Works, but requires `ignoreDifferences` on every Application for resource fields — git drifts from cluster state | Native: git is always the source of truth |
| **Approval workflow** | None — changes applied immediately (Auto/Recreate mode) | MR opens for human review; owner approves, rejects, or adjusts |
| **Git as source of truth** | No — VPA writes directly to pods; git never reflects actual values | Yes — recommendations land in git before reaching the cluster |
| **Pod disruption** | Evicts pods immediately and randomly when the recommender decides (Recreate mode) | Rolling update triggered by ArgoCD after MR is approved and merged — same controlled process as any other deploy |
| **Audit trail** | VPA recommendation objects in etcd; no git history | Git commits with before/after values; full history, reviewable, revertable |
| **Works with HPA** | Conflicts on CPU (VPA and HPA both adjust CPU independently) | Passive; writes to git, does not scale pods — coexists with HPA |
| **Extra components** | VPA CRDs + recommender + admission webhook (cluster-wide) | Single CronJob + ServiceAccount; no CRDs, no webhooks |

VPA objects can be managed by ArgoCD like any other resource. However, VPA
recommendations are stored in `VerticalPodAutoscaler` status fields inside the cluster
— ArgoCD has no mechanism to read them and write values back to git. `updateMode: Off`
is the only safe GitOps mode; tools like
[Goldilocks](https://github.com/FairwindsOps/goldilocks) surface those recommendations
in a dashboard but still require a human to manually copy values to git.
kube-resource-updater skips the VPA CRD entirely and queries Prometheus directly,
closing the automation gap.

### Key benefits

- **MR-first by default** — every sync cycle opens one MR per repository with a full
  diff table: container, before/after CPU+memory, and percentage delta. Nothing reaches
  the cluster without passing through git review.
- **GitOps-native** — recommendations land in the same files ArgoCD already watches;
  no drift between git and cluster state.
- **Uses your existing observability stack** — nothing extra to run; optional Prometheus/OpenTelemetry signals when you want them ([Observability](#observability)).
  Queries the same Prometheus that backs your dashboards.
- **Configurable per workload** — percentile, window, margin, grow-only, shrink-only
  overridable per Application via annotations without touching the global config.
- **Controlled rollout** — no surprise evictions; the rolling update happens when ArgoCD
  syncs after the MR is merged, going through the same controlled deployment process as
  any other change.
- **Pipeline-compatible** — since changes land as a Merge Request, CI pipelines run
  against the proposed values before they reach the cluster (lint, policy checks,
  cost estimation, Slack notifications, etc.).
- **One install per cluster** — each cluster runs its own sync CronJob and webhook
  against its own Prometheus; several clusters can share one gitops repo (give each its
  own `crWriteback.path` and `config.mr.workBranch`).

---

## End-to-end walkthrough

This section shows the complete flow from opting a namespace in to the pods being admitted with the new resources.

### Step 1 — Opt the Namespace in

```bash
kubectl annotate namespace my-app kube-resource-updater.enabled=true
```

That's the only required annotation. Everything else (skip a specific workload, change percentile per namespace, enable autoRollout, turn off OOM detection) is also annotation-driven — see [Annotations reference](#annotations-reference).

The webhook short-circuits admission for namespaces that are not selected (see [Namespace selection](#namespace-selection)); the sync ignores them entirely. Workloads in opted-in namespaces are filtered further by their PodTemplate labels — they must have at least one of `app.kubernetes.io/instance` / `app.kubernetes.io/name` / `app.kubernetes.io/component` so the tool can derive a stable CR selector.

### Namespace selection

The annotation is one of three ways to bring a namespace in. A namespace is **managed** when all of these hold:

1. it is not force-excluded — `kube-system` and the release namespace are never managed, whatever the annotation or the lists say (the webhook's own `namespaceSelector` excludes the release namespace, so managing it would write CRs nothing applies; the sync logs one INFO line if it finds the annotation there);
2. its name does not match `config.excludeNamespaces` — **always wins**, over the annotation too;
3. it is not annotated `kube-resource-updater.enabled: "false"`;
4. and at least one of: it is annotated `enabled: "true"`, its name matches `config.includeNamespaces`, or `config.defaultEnabled` is `true`.

| Setting | Type | Meaning |
|---|---|---|
| `config.includeNamespaces` | list | Namespaces managed without an annotation. Exact names or globs: `*` = any run of characters, `?` = one character (`team-*`, `app-?`). No character classes; entries must be valid namespace names. |
| `config.excludeNamespaces` | list | Namespaces never managed. Same entry syntax. |
| `config.defaultEnabled` | bool | Cluster-wide opt-out: every namespace is managed unless excluded, annotated `"false"`, or force-excluded. Keep control-plane / platform namespaces in `excludeNamespaces`. |

Per-namespace annotation overrides (percentile, margins, `autoRollout`, ...) still apply to namespaces selected through the config; a namespace with no annotations simply uses the cluster defaults. An unparseable `enabled` value counts as "not set".

**Removing a namespace from the selection.** Dropping a namespace from `includeNamespaces`, adding it to `excludeNamespaces`, or annotating it `enabled: "false"` stops managing it, and the next sync removes its `ResourceOverride`s: in `direct` mode it deletes the tool-owned CRs, in `gitops` mode the namespace's file leaves the MR / push and your GitOps engine deletes the CRs. Pods keep the resources they were admitted with until they restart; after that new pods revert to the resources in the workload manifest. One asymmetry is intentional: an **empty selection** (no namespace selected at all) prunes nothing, so a mistyped list, a missing annotation or an API blip cannot wipe every CR in one run. The sync logs a WARNING when the selection is empty while managed CRs remain, and leaves them for you to delete.

**Webhook consistency.** The sync and the webhook evaluate the same policy (`src/namespaces.py`), both fed from the chart ConfigMap. The `MutatingWebhookConfiguration` `namespaceSelector` cannot select on annotations or on lists, so it does not narrow by them: the apiserver sends pod admissions from every namespace outside `webhook.namespaceSelector` (by default `kube-system` and the release namespace are excluded) and the webhook allows the unselected ones in-process, from a cached Namespace informer. The webhook reads the ConfigMap once, at start. The chart puts a `checksum/config` annotation (sha256 of the rendered ConfigMap) on the webhook pod template, so a change to these lists rolls the Deployment (`helm upgrade` or your GitOps sync) and the new policy applies once the new pod is ready; the sync picks it up on its next run. Narrowing `webhook.namespaceSelector` only removes namespaces from the webhook's reach (it never patches them even when selected); it cannot add any.

**Dry run and the webhook.** With `config.dryRun: true` the webhook performs no auto-rollout restarts: it logs `[rollout] DRY RUN: would restart ...` for each one instead. Admission is not affected: existing `ResourceOverride` CRs are still applied at admission, so a dry-run install next to CRs that already exist keeps patching new pods with them. Dry run stops the sync's writes and the webhook's restarts, not the CRs already in the cluster.

Direct mode and `defaultEnabled`: the sync ServiceAccount's cluster-wide grant then applies to the whole cluster in practice — see [Kubernetes RBAC](#kubernetes-rbac).

### Step 2 — The CronJob fires

On the configured schedule (`0 */6 * * *` by default), one Job spawns inside the release namespace and runs `python main.py sync`. Logs produced:

```
INFO  [git] using GITLAB_TOKEN
INFO  [config] cpu: p=90%  req-win=3d  lim-win=7d  margin=20%  floor=200m  ceil=off  mult=4.0x
INFO  [config] mem: p=90%  req-win=8d  lim-win=7d  margin=30%  floor=100Mi  ceil=off  mult=3.0x
INFO  [prometheus] using http://prometheus-operated.monitoring.svc.cluster.local:9090 (k8s-service-dns)
INFO
INFO  === my-app ===  (workloads=2)
INFO    my-app-api  containers=1
INFO    my-app-worker  containers=2
INFO  [oom] detected 1 fresh OOM event(s) across 1 workload(s); memory will be bumped where dedupe says new.
INFO    [oom-bump] my-app/my-app-worker/worker: 256Mi → 384Mi (×1.5)
INFO  [OK] my-app: manifests/kube-resource-updater/my-app.resource-override.yaml
INFO    my-app-api/api  req=cpu:280m (+18%) mem:412Mi (+12%)  lim=cpu:1120m (+20%) mem:1236Mi
INFO    my-app-worker/worker  req=cpu:120m (+5%) mem:128Mi  lim=cpu:480m mem:384Mi (+50%)
INFO    my-app-worker/exporter  req=cpu:50m mem:64Mi  lim=cpu:200m mem:192Mi
INFO  [OK] webhook: MR opened https://gitlab.example.com/infra/cluster-gitops/-/merge_requests/42 (branch resource-updater/sync → main)
INFO
INFO  MR: https://gitlab.example.com/infra/cluster-gitops/-/merge_requests/42
INFO  -> namespaces: my-app
```

Key lines:
- `[config] cpu / mem` — effective defaults after annotations resolve
- `[oom-bump]` — fresh OOMKilled was detected; this sync bumps the limit, from the limit the container ran with (`576Mi (pre-bump 384Mi) → 864Mi` when the pipeline held a different value before the bump)
- `[OK] my-app: ...resource-override.yaml` — one CR file per namespace; one document per workload inside
- `MR: ...` — the GitLab MR URL (or `Pushed:` URL when `createMr: false`)

### Step 3 — The CR file

The sync writes (or updates) one file per opted-in namespace under `<crWriteback.path>/`:

```yaml
# manifests/kube-resource-updater/my-app.resource-override.yaml
apiVersion: kube-resource-updater.io/v1
kind: ResourceOverride
metadata:
  name: my-app-api
  namespace: my-app
  labels:
    app.kubernetes.io/managed-by: kube-resource-updater
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: my-app-api
  containers:
    - name: api
      requests: { cpu: 280m, memory: 412Mi }
      limits:   { cpu: 1120m, memory: 1236Mi }
---
apiVersion: kube-resource-updater.io/v1
kind: ResourceOverride
metadata:
  name: my-app-worker
  namespace: my-app
  labels:
    app.kubernetes.io/managed-by: kube-resource-updater
  annotations:
    kube-resource-updater.io/oom-floor.worker: 384Mi
    kube-resource-updater.io/oom-last-event.worker: "2026-05-09T17:42:11Z"
    kube-resource-updater.io/oom-boost-history.worker: |-
      2026-05-09T17:42:11Z 256Mi→384Mi (×1.5)
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: my-app-worker
  containers:
    - name: worker
      requests: { cpu: 120m, memory: 128Mi }
      limits:   { cpu: 480m, memory: 384Mi }
    - name: exporter
      requests: { cpu: 50m, memory: 64Mi }
      limits:   { cpu: 200m, memory: 192Mi }
```

One CR per workload, identified by `metadata.name == workload-name`. Container resources land flat under `spec.containers[i].{requests,limits}` (no `resources:` wrapper — the CRD schema rejects it). OOM-aware annotations are per-container.

### Step 4 — The Merge Request

If `config.createMr: true` (the default), one MR is opened per repo with a summary of every container's diff:

---

**chore(resources): update 2 ResourceOverride(s) across 1 namespace(s)**

## Resource Recommendations

| Namespace | Workload | Container | CPU req | Mem req | CPU limit | Mem limit |
|---|---|---|---|---|---|---|
| `my-app` | `my-app-api` | `api` | `280m` +18% | `412Mi` +12% | `1120m` +20% | `1236Mi` |
| `my-app` | `my-app-worker` | `worker` | `120m` +5% | `128Mi` | `480m` | `384Mi` +50% |
| `my-app` | `my-app-worker` | `exporter` | `50m` | `64Mi` | `200m` | `192Mi` |

> Requests: Prometheus percentile × (1 + margin). Limits: Prometheus max × (1 + margin). Fallback multipliers: CPU ×4, memory ×3.

---

The percentage (`+X%` / `-X%`) is the delta vs the previous CR content in git. When `createMr: false`, the same diff goes through `git push origin <branch>` directly — no MR, no review.

### Step 5 — Review, merge, admit

After merge, ArgoCD/Flux applies the CR to the cluster. Two things happen next:

1. **New pods admit through the webhook** — `/mutate-pod` looks up CRs in the pod's namespace whose `selector.matchLabels` matches the pod's labels, then patches `pod.spec.containers[*].resources` for any matching container name. Pods admitted before the CR change keep the old resources until they restart.

2. **Auto-rollout (if enabled and opted in)** — when the CR changes and the workload is opted in, the webhook stamps `kubectl.kubernetes.io/restartedAt: <now>` on the workload's PodTemplate. The kubelet sees the template hash change and rolls the pods with the new resources within seconds.

Auto-rollout has two separate switches, and both must say yes:

| Switch | What it does | Default |
|---|---|---|
| `webhook.autoRollout.enabled` (chart) | Turns on the **machinery**: the watcher in the webhook and its RBAC (`apps/*` patch, `get`/`list` on `pods`). Restarts nothing by itself. | `false` |
| `kube-resource-updater.autoRollout: "true"` on the workload, else on its Namespace | The per-workload **opt-in**. The first layer that sets it wins (workload > Namespace). | — |
| `webhook.autoRollout.defaultEnabled` (chart) | The opt-in when neither the workload nor its Namespace sets the annotation. An annotation `"false"` still opts out. Needs `enabled: true` (the chart fails otherwise). | `false` |

So `webhook.autoRollout.enabled: true` with the other defaults restarts **nothing** until a Namespace or workload is annotated. To opt in:

```bash
kubectl annotate namespace acme kube-resource-updater.autoRollout=true          # every workload in acme
kubectl -n acme annotate deployment api kube-resource-updater.autoRollout=true  # one workload
```

or set `webhook.autoRollout.defaultEnabled: true` to opt in every workload of the release, and annotate `"false"` the Namespaces or workloads that must not restart.

For workloads that are not opted in, the new resources take effect on the next natural rollout (chart upgrade, image change, manual `kubectl rollout restart`). While the machinery is on, each CR change that restarts nothing for that reason is logged once per CR generation at INFO and counted in `resource_updater_webhook_rollout_skipped_not_opted_in_total{kind}`:

```
[auto-rollout] acme/Deployment/api: override changed but auto-rollout is not enabled for this workload (annotate Namespace or workload with kube-resource-updater.autoRollout: "true"); pods pick up new values on next restart
```

`explain` prints the same decision for one workload (`Auto-rollout: ...`, with the layer that decided it).

**No restart when the values are already in effect.** A CR the webhook has never seen (every CR the first sync writes on a fresh install) has no previous version to compare with, and some of them carry exactly what the pods already run: a restart then changes nothing and only costs a rolling restart. Before scheduling a restart for an opted-in workload, the webhook lists the workload's pods (`spec.selector.matchLabels`, in the CR's namespace) and skips the restart when the CR is already in effect on all of them:

- only running pods count: terminating pods (`deletionTimestamp` set) and pods in phase `Succeeded` / `Failed` are ignored;
- every container the CR names must exist in the pod, and every `requests` / `limits` key the CR sets must equal the pod spec's value by quantity (`100m` == `0.1`, `256Mi` == `268435456`). Keys the CR does not set are ignored. A CR that spells `limits: {}` (remove the limits) needs a container without limits;
- the pod spec is compared, never its status (`allocatedResources`, resize conditions);
- zero running pods, a workload whose selector has no `matchLabels`, or a pod listing that fails (WARNING) count as **not** in effect: the restart is scheduled as before, so the check can only remove a restart, never lose one.

The skip is logged at INFO and counted in `resource_updater_webhook_rollout_skipped_already_in_effect_total{kind}`; with `config.dryRun` the line reads `DRY RUN: would skip ...`. A restart still pending (debounce) for an earlier change of the same CR is withdrawn, since the latest values are already running; a restart other CRs contributed to stays.

```
[rollout] Deployment acme/api: ResourceOverride api already in effect on all 3 running pods, no restart
```

The check runs only on a CR change. The in-place resize fallback always restarts. It needs `get`/`list` on `pods`, which the chart grants whenever `webhook.autoRollout.enabled` is on (read-only; no write verb on pods).

### In-place resize

With in-place resize the running pods of a workload get the new **requests** without a restart: the webhook patches them through the `pods/resize` subresource (in-place pod vertical scaling, stable since Kubernetes 1.35). Singletons, StatefulSets and JVMs keep their process, cache and connections.

| Switch | What it does | Default |
|---|---|---|
| `webhook.inPlaceResize.enabled` (chart) | Turns on the **machinery**: the watcher in the webhook and the RBAC (`get`/`list` on `pods`, `patch` on `pods/resize`, read-only `get`/`list` on the workload kinds). Resizes nothing by itself. | `false` |
| `kube-resource-updater.inPlaceResize: "true"` on the workload, else on its Namespace | The per-workload **opt-in**, same hierarchy as `autoRollout` (workload > Namespace). | — |
| `webhook.inPlaceResize.defaultEnabled` (chart) | The opt-in when neither layer sets the annotation. Needs `enabled: true` (the chart fails otherwise). | `false` |
| `webhook.inPlaceResize.limits` | Also resize cpu/memory **limits** in place. | `false` |
| `webhook.inPlaceResize.allowRestartContainer` | Resize a container even when its `resizePolicy` for a changed resource is `RestartContainer`. | `false` |
| `webhook.inPlaceResize.debounceSeconds` / `maxConcurrent` / `podIntervalSeconds` / `observeTimeoutSeconds` | Pacing, per workload: wait this long after the last CR change, then resize at most `maxConcurrent` pods at once, at least `podIntervalSeconds` apart; a pod counts until the kubelet reports the result or `observeTimeoutSeconds` pass. | `30` / `1` / `2` / `120` |
| `webhook.inPlaceResize.skipKubeVersionCheck` | Skip the render-time check that the target cluster is 1.33+. | `false` |

**Requirements.** The `pods/resize` subresource exists from Kubernetes 1.33 (GA in 1.35). The chart refuses to render `inPlaceResize.enabled` against an older `.Capabilities.KubeVersion` (`helm template` without a cluster: pass `--kube-version`, or `skipKubeVersionCheck: true`). At start the webhook checks API discovery for `pods/resize`; when it is absent the resizer is not started (WARNING) and autoRollout works as without it. A `404` on a resize of a pod that still exists is reported once at WARNING and falls back (`unsupported_cluster`). On 1.33 and 1.34 a memory **limit** decrease with a `NotRequired` policy is rejected by the apiserver: with `limits: true` the webhook reads the server version at start and falls back (`memory_limit_decrease`) instead of sending it. Known limitation: the version is read once, at webhook start; after a control-plane upgrade to 1.35 restart the webhook to allow those decreases in place.

**Scope.** Only pods admission would patch are resized: the namespace policy and the `kube-resource-updater.skip` annotation as at admission, plus the pod webhook's `namespaceSelector` (release namespace and `kube-system` excludes, `webhook.restrictToSelectedNamespaces`, `webhook.namespaceSelector`) and `webhook.objectSelector`, which the apiserver applies at admission and the webhook never sees. The chart renders both, exactly as in the MutatingWebhookConfiguration, into `WEBHOOK_IN_PLACE_RESIZE_SCOPE`, and the webhook evaluates them (full LabelSelector semantics) against the Namespace's labels and the pod's labels.

**Precedence over auto-rollout.** A workload with in-place resize enabled is resized in place first and is **not** restarted on a CR change. The restart is only the fallback, and only when `autoRollout` is enabled for that workload too (its own opt-in still applies). Fallback reasons (`resource_updater_webhook_inplace_fallback_total{reason}`):

| Reason | When |
|---|---|
| `infeasible` | The kubelet sets `PodResizePending` with reason `Infeasible` (static CPU or memory manager, swap, a request the node can never fit, ...). Logged at WARNING. |
| `rejected` | The apiserver refuses the resize (`422`): a non-Linux node, node allocatable exceeded, or any other validation. |
| `qos_change` | The new resources would change the pod's QoS class (Guaranteed / Burstable / BestEffort), which a resize cannot do. With limits off, any request change of a Guaranteed pod lands here. |
| `restart_policy` | A changed resource has `resizePolicy: RestartContainer` and `allowRestartContainer` is off. |
| `request_exceeds_limit` | The new request is above the limit that stays (limits off). |
| `limit_removal` | The CR removes a limit: a limit cannot be removed in place. The other changes are still resized in place first. |
| `memory_limit_decrease` | `limits: true`, a memory limit goes down with a `NotRequired` policy, and the server is older than 1.35. |
| `unsupported_change` | A request is removed, or a resource other than cpu/memory changes. |
| `unsupported_cluster` | The apiserver answers `404` for `pods/resize` on a pod that exists. |
| `pod_not_running` | A pod admitted before the change is `Pending`: nothing can be resized until it runs. |
| `api_error` | Listing the workload's pods, or reading its ResourceOverrides, failed 5 times (retried with backoff 5s, 10s, 20s, 40s). |

A replica whose CR cache stays behind the apiserver (30 checks) never falls back: it drops the resize and its cache's catch-up event reschedules it. A restart from that replica would not be deduplicated against a replica that already resized in place, and pods it admits from its stale cache would get the old values.

A limit **increase** is applied in place even with `limits` off: an OOM or throttle bump reaches the container at once (a container restart would reuse the pod spec), and a runtime that sized itself from the old limit is no worse off. A limit **decrease**, or a limit added where there was none, with `limits` off is held: the pod keeps its higher limit until its next restart (INFO log), with no restart. A pod one rule leaves partly unresized falls back as a whole (one restart of the workload), but its other changes are still applied in place first.

A `Deferred` resize (the node has no room now) is not a fallback: the kubelet retries it. With `autoRollout` off, or not enabled for the workload, a fallback is a WARNING and the metric only; those pods keep their old values until their next restart. When the fallback restarts the workload, all its pods are replaced, including the ones already resized.

**Safety rules.** The target of each pod is computed by `build_patches`, the very code the admission path uses, from the CRs the cache holds at that moment, so a resized pod gets exactly what a pod admitted now would get. Then, per container (a container a rule skips keeps its values; the pod's other containers are still resized):

- only cpu and memory **requests** change by default. JVM, .NET and Node runtimes size heap and thread pools from the **limit** at start and never re-read it, so a new limit would be invisible to them (and a lower memory limit could OOM a heap sized for the old one). A limit increase is applied in place; a decrease, or a limit added where there was none, waits for the next natural restart. `webhook.inPlaceResize.limits: true` applies those too;
- the QoS class never changes (checked on the whole pod after the changes, ignoring zero quantities and following pod-level `spec.resources` when set) and no request ends up above its limit;
- a container whose `resizePolicy` would restart it is left alone unless `allowRestartContainer`;
- init containers, terminating pods and pods annotated `kube-resource-updater.skip: "true"` are left alone; a `Pending` pod with old values falls back (`pod_not_running`); pods that already carry the target (admitted after the change) need no patch.

The patch is a strategic-merge `PATCH` on `pods/<name>/resize` carrying only the changed values. Each resize is logged:

```
[resize] acme/api-7c9f-x2x8 app: cpu 90m->63m, memory 608Mi->443Mi
```

After the patch the webhook reads the pod's conditions until the result is known: `PodResizeInProgress` is fine, `PodResizePending` with `Infeasible` is a WARNING and a fallback, `Deferred` is left to the kubelet, and the pod counts as `applied` once `status.containerStatuses[].resources` matches the spec (within 2m cpu and 4Ki memory, for cgroup rounding). A pod whose resize is already pending or in progress (spec ahead of status, or a resize condition set, e.g. resized by another replica) counts against `maxConcurrent` too, and a pod found `Infeasible` from an earlier resize still falls back. Replicas walk the pods in the same order and collide on the same pod, so the budget holds across replicas except for the moment two replicas each start one pod (at most `maxConcurrent` per replica). Results are counted in `resource_updater_webhook_inplace_resized_total{result}` (`applied`, `in_progress`, `deferred`, `infeasible`, `deduplicated`, `skipped`, `error`).

**Replicas and seed.** Every webhook replica sees the same CR change. Each resize `PATCH` carries the `resourceVersion` the replica just read, so two replicas racing on one pod produce one resize: the other gets `409 Conflict`, re-reads, finds the pod already at the target and counts `deduplicated`. A replica whose CR cache lags the apiserver could resize pods back to an older value, so before resizing a workload each contributing CR is read from the apiserver and the resize waits while the cache holds an older generation. A `rolled-for`-style marker is not used for pods: `pods/resize` only changes container resources and ignores metadata, and writing an annotation would need `patch` on `pods`, which also allows changing a pod's image. As with auto-rollout, the CR list at webhook start (and after every reconnect) only seeds the last-known state: it never resizes anything.

`explain` prints the in-place decision above the auto-rollout one when the release runs the machinery (`In-place resize: ...`). Kubernetes 1.33+ is required (the `pods/resize` subresource); it is GA from 1.35.

Restarts fire only when a CR's resources differ from the last state the webhook knew — watch replays and webhook reconnects (whose initial list seeds that state) never restart anything by themselves. They are also rate-limited: `webhook.autoRollout.maxConcurrent` (default `1`; `0` = unlimited) bounds workload rollouts in progress at once — a restart counts until its controller reports the rollout complete, `webhook.autoRollout.rolloutTimeoutSeconds` (default `600`) pass, or three status reads in a row fail — and `webhook.autoRollout.minIntervalSeconds` (default `0`) spaces consecutive restarts. Due restarts beyond that queue in order, so a sync that changes 50 CRs rolls the workloads one after another. Debounce (`debounceSeconds`) and cancellation on CR deletion are unchanged.

**One CR change, one rollout, whatever the replica count.** With `webhook.replicaCount: 2+` every replica handles the same CR watch event, so each would restart the workload. They coordinate through the workload itself, with no extra infrastructure: before stamping `restartedAt`, a replica reads the workload and PATCHes the annotation `kube-resource-updater.io/rolled-for: <CR uid>/<CR generation>[,...]` (one entry per CR) together with the restart, guarded by the `resourceVersion` it read (optimistic concurrency). The replica whose PATCH lands restarts the workload; the other gets `409 Conflict`, re-reads, finds the marker already covers every CR change it holds (same uid, generation at least its own) and skips (`resource_updater_webhook_rollout_deduplicated_total`), still counting the rollout against `maxConcurrent` so the limit holds across replicas. The marker sits on the workload's own metadata (not the pod template), so it never rolls pods by itself. The next CR change has a new generation and restarts again, even when the resources flip back to an earlier value. A replica that lags behind never restarts for, or overwrites, an older generation, and a replica that saw only some of the workload's CRs is covered by a marker written for all of them. Residual behaviour: if one replica fires for CR 1 alone before another fires for CRs 1 and 2, the workload restarts once more (the debounce window makes that rare; the cost is an extra rollout, never a missed one). The marker keeps the newest 16 CR entries. A Lease per workload would need more RBAC and more code for the same guarantee, so it was not used. RBAC is unchanged (`get` and `patch` on the workload kinds). If a controller keeps rewriting the workload so the guarded PATCH conflicts five times in a row, the restart is retried with the usual backoff.

---

## Running locally

For local development and testing. In production the tool runs as a CronJob
inside the cluster — see [Deploying with Helm](#deploying-with-helm).

### Prerequisites

- Python 3.11+
- `kubectl` configured with a context pointing at the target cluster — the sync
  reads workloads from it
- A reachable Prometheus
- A git token only for write-back: GitLab (`write_repository` / `api`) or a
  GitHub PAT (`repo`). For local testing, set `createMr: false` (direct push) or
  `DRY_RUN=true` (skip all git writes) and no token is needed.

### 1 — Install dependencies

```bash
cd kube-resource-updater
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

### 2 — Write a local config file

The tool reads its config from the file at `CONFIG_FILE` (default: the mounted
ConfigMap path). Point it at a local file shaped like the chart's `config:`
block — this avoids the deprecated env-var path:

```bash
cat > config.yaml <<'EOF'
config:
  prometheusUrl: http://localhost:9090
  createMr: false            # direct push; no token needed for local testing
  crWriteback:
    repoUrl: https://gitlab.example.com/infra/cluster-gitops.git
    branch: main
    path: manifests/kube-resource-updater
EOF
export CONFIG_FILE=./config.yaml
```

The token (when `createMr: true`) is read from the `GIT_TOKEN` env var, never
from the config file.

### 3 — Reach Prometheus

If Prometheus runs in-cluster, port-forward it:

```bash
kubectl port-forward -n monitoring svc/kube-prometheus-stack-prometheus 9090:9090 &
curl -s http://localhost:9090/api/v1/status/buildinfo | python3 -m json.tool | grep version
```

### 4 — Check connectivity

```bash
.venv/bin/python3 main.py check-prometheus
```

Expected: `[check] http://localhost:9090: OK (version: 2.45.0)`. If you see
`UNREACHABLE`, fix `prometheusUrl` before running sync.

### 5 — Dry-run sync

```bash
DRY_RUN=true .venv/bin/python3 main.py sync
```

`DRY_RUN=true` computes and logs every recommendation but writes nothing to git.
Check for:

- No tracebacks
- Opted-in namespaces discovered and their workloads listed (not all skipped)
- Resource values printed (not all `n/a`)
- No git operations performed (`DRY_RUN=true` in the logs)

Drop `DRY_RUN` (and set `createMr` / `GIT_TOKEN` as needed) to actually open a
merge/pull request.

### 6 — Run the QA suite

```bash
.venv/bin/python3 tools/qa_params.py
```

The QA output must show differentiated values across workloads and reasonable
`lim/req` ratios (≥ 2× for CPU, ≥ 1.2× for memory).

---

## Deploying with Helm

### Prerequisites

- Helm 3.10+
- `kubectl` access to the ArgoCD cluster
- A GitLab token stored as a Kubernetes Secret (see step 1)
- The Helm chart is bundled in the repository under `chart/`

### 1 — Create the GitLab token secret

```bash
kubectl create secret generic kube-resource-updater-gitlab-token \
  -n argocd \
  --from-literal=token=glpat-xxxxxxxxxxxxxxxxxxxx
```

### 2 — Create your values file

```yaml
# my-values.yaml
cronjob:
  schedule: "0 */6 * * *"
  timeZone: "UTC"

config:
  dryRun: false
  createMr: true
  cpuPercentile: "0.90"
  memPercentile: "0.90"
  marginFraction: "0.20"

# Per-cluster Prometheus URLs (if auto-discovery is not sufficient)
clusters:
  staging-cluster:
    prometheusUrl: "https://prometheus-stg.example.com"
  prod-cluster:
    prometheusUrl: "https://prometheus-prd.example.com"

gitlab:
  existingSecret: kube-resource-updater-gitlab-token
  existingSecretKey: token

nodeSelector:
  kubernetes.io/os: linux
```

The `config:` section and `clusters:` map are rendered into a ConfigMap mounted at
`/etc/kube-resource-updater/config.yaml`. Only `GITLAB_TOKEN` stays as an env var
(from the `gitlab.existingSecret`).

### 3 — Install

```bash
helm upgrade --install kube-resource-updater ./chart \
  -n argocd \
  --create-namespace \
  -f my-values.yaml
```

Verify the CronJob was created:
```bash
kubectl get cronjob -n argocd kube-resource-updater
```

### 4 — Trigger a manual run

```bash
kubectl create job -n argocd \
  --from=cronjob/kube-resource-updater \
  kube-resource-updater-manual

kubectl logs -n argocd \
  -l job-name=kube-resource-updater-manual -f
```

### 5 — Verify discovery is working

In the logs, confirm that Prometheus was discovered for each cluster:
```
INFO [prometheus] in-cluster: http://prometheus-operated.monitoring.svc.cluster.local:9090 (k8s-service-dns, auto-detected, healthy)
```

If you see `no URL configured or discovered`, add the URL via `prometheusUrls` in
your values file (see [Prometheus URL](#prometheus-url)).

---

## How it works

The chart deploys two long-lived workloads inside the cluster, both reading the same mounted `ConfigMap`:

1. **Sync `CronJob`** (`python main.py sync`) — fires on the configured schedule. Lists every `Namespace` that carries `kube-resource-updater.enabled: "true"`, lists every `Deployment` / `StatefulSet` inside those namespaces, queries Prometheus for actual usage, scans `pod.status.containerStatuses[*]` for OOMKilled events, computes recommendations, and writes one `ResourceOverride` Custom Resource per workload to a Git repo (direct push or Merge Request).

2. **Admission webhook `Deployment`** (`python main.py webhook`) — serves three endpoints:
   - `POST /mutate-pod` — looks up matching `ResourceOverride` CRs by `selector.matchLabels` ∩ `pod.metadata.labels`; patches `pod.spec.containers[*].resources` for any matching container name. Powered by an in-memory CR cache fed by a `watch.list_cluster_custom_object` informer; admission stays under the 5s kube-apiserver timeout regardless of CR count.
   - `POST /validate-resourceoverride` — rejects new CRs whose selector overlaps an existing CR in the same namespace AND shares a container name (would result in non-deterministic admission patches).
   - `GET /readyz` / `GET /healthz` / `GET /metrics` — for kubelet + Prometheus.

The webhook process also runs three daemon threads: the in-process cert reconciler (generates + rotates a self-signed CA + serving cert, patches the `caBundle` on the MWC/VWC; see [Webhook TLS](#webhook-tls) for the externally managed alternative), the status writer (stamps `lastAppliedAt` on CRs that admit pods), and the auto-rollout watcher (stamps `restartedAt` on workloads whose CR resources changed, when the workload's `autoRollout` resolves true). With `webhook.inPlaceResize.enabled` a fourth one resizes the running pods of opted-in workloads in place (see [In-place resize](#in-place-resize)).

The CRD (`kube-resource-updater.io/v1` `ResourceOverride`) is the single, uniform write target — independent of whether the underlying app ships as Helm, Kustomize, plain manifests, or a private chart. The only external runtime dependency is **Prometheus** (kube-state-metrics + cAdvisor metrics, standard with kube-prometheus-stack).

---

## Sync flow

```
CronJob fires
│
├─ load_config()                      ← /etc/kube-resource-updater/config.yaml
│
├─ resolve_prometheus_url()           ← see Prometheus discovery
│
├─ list_enabled_namespaces()
│    Lists every Namespace with kube-resource-updater.enabled: "true"
│
├─ list_workloads(opt-in namespaces)
│    Deployments + StatefulSets in those namespaces only
│
├─ resolve_for_workload(rec) per workload
│    Applies the helm < ns < workload hierarchy to produce an effective Config
│    Filters: skip / grow+shrink conflict / no containers / etc.
│
├─ Sample-quality gates (when healthGateEnabled)
│    assess_container() per container, BEFORE the value queries
│      query_restart_count over the widest request window
│      query_cpu_sample_count / query_mem_sample_count over the
│      request windows, at the same subquery step the percentiles use
│    Held → preserve the values already committed to the CR
│
├─ OOM-aware
│    fetch_oom_state(opt-in namespaces)
│      Lists CRs via apiserver, reads oom-floor / oom-last-event /
│      oom-boost-history annotations (source of truth, not the git clone).
│    detect_oom_events(opt-in namespaces, workload_keys)
│      Lists pods, scans containerStatuses[*].lastState.terminated.reason
│      Returns the most-recent OOMKilled event per (ns, workload, container)
│      with finished_at + trap_limit_bytes.
│
├─ prefetch_prometheus_parallel()     ← 4 queries per container, parallel
│
├─ write_back_webhook_all(workloads, oom_state, oom_events, ...)
│    Build phase (no I/O):
│      _build_entries → _build_containers_payload per workload
│      Computes res from Prom values, applies _enforce_floors,
│      _apply_grow_shrink, _apply_oom_floor (bump + sticky).
│      Returns one WebhookEntry per workload (selector + containers
│      + per-container OOM annotations to stamp).
│    Commit phase:
│      Clone gitops repo at crWriteback.branch
│      _read_old_docs (deltas for MR description + carry-forward)
│      _write_namespace_files (one file per namespace, multi-doc YAML)
│      _prune_orphan_files (drop files for namespaces no longer opted in)
│      git commit → either push direct OR push branch + open/update MR.
│
└─ summary log: MR URL(s) or Pushed URL, namespaces touched.
```

One git clone + one commit per `crWriteback.repoUrl`, regardless of how many namespaces produced changes.

**One failing workload does not stop the run.** Resolving a workload's overrides and building its
`ResourceOverride` are isolated per workload: an unexpected error is logged as `[workload-error]`, the
workload is skipped for that sync and kept as a dry-run placeholder (its committed CR is carried forward,
never pruned as gone), and the sync exits non-zero after finishing the rest.

---

## Prometheus URL

Set `config.prometheusUrl` explicitly in the chart values — auto-discovery
was removed The chart's `templates/validate.yaml` aborts
`helm install/upgrade` when the field is empty AND `cronjob.enabled: true`
(webhook-only installs don't need a URL since admission requests carry
the Pod inline). At runtime, `Config.validate` mirrors the same check
and exits with code 2 before any sync work runs.

The kube-prometheus-stack convention is:

```yaml
config:
  prometheusUrl: "http://prometheus-operated.monitoring.svc.cluster.local:9090"
```

Adjust the Service name / namespace if Prometheus lives elsewhere (e.g. a
non-`monitoring` namespace, or behind an ingress for cross-cluster reads).

### Authentication and multi-tenant headers

Every Prometheus call (the per-container queries, scrape-interval detection,
`check-prometheus` and the data-access check below) carries the same
configured headers and credentials:

```yaml
config:
  prometheusUrl: https://metrics.example.com/prometheus
  prometheusHeaders:            # plain values only, e.g. a tenant id
    X-Tenant-Id: acme

prometheus:                     # credentials: an EXISTING Secret, never inline
  existingSecret: prom-creds
  bearerTokenKey: token         # -> PROMETHEUS_BEARER_TOKEN ("Authorization: Bearer ...")
  # basicAuthUsernameKey: user  # -> PROMETHEUS_BASIC_AUTH_USERNAME   (instead of bearer)
  # basicAuthPasswordKey: pass  # -> PROMETHEUS_BASIC_AUTH_PASSWORD
  # headersKey: headers         # -> PROMETHEUS_HEADERS: JSON object for headers whose VALUE is secret
```

Header values are strings: **quote numeric-looking ids** (`X-Tenant-Id: "0042"` — an unquoted `0042` is read by YAML as octal 34), which the chart schema enforces; use `--set-string` on the command line. Values (also Secret-sourced ones) must have no leading/trailing whitespace, control characters or non-Latin-1 characters; `Authorization` is never accepted in `config.prometheusHeaders` (credentials only from the Secret). Basic-auth username/password are stripped of surrounding whitespace like the bearer token (a Secret made with `--from-file` carries a trailing newline). Redirects are never followed: a 3xx would replay the custom headers to whatever host it names, so it is reported as an error naming only the target host — point `prometheusUrl` at the final URL.

The chart only renders `secretKeyRef` env vars for credentials, so no secret
value reaches a ConfigMap or release values; the logs show header names and
the auth scheme, never values. Bearer and basic auth are mutually exclusive,
and an `Authorization` header in `prometheusHeaders` next to either is
rejected as ambiguous (`Config.validate` exits 2; the chart fails the render
for the Secret-reference mistakes). Headers from `PROMETHEUS_HEADERS` win
over `prometheusHeaders` entries of the same (case-insensitive) name.

#### Empty-tenant guard

Multi-tenant backends answer **HTTP 200 with an empty result** for a missing or
wrong tenant (the header name is backend-specific, for example `X-Scope-OrgID`
on Mimir/Cortex-style stacks), which would look exactly like "no
history yet". Before a sync does any work it runs a sanity query
(`config.prometheusSanityQuery`, default `count(container_memory_working_set_bytes)`,
a series the tool itself reads) and **aborts with exit code 1, writing nothing**,
when it returns no series, is rejected with 401/403, or cannot be reached.
Transient failures (connection errors, 5xx, an empty result) are retried 3 times
with 2s/5s/10s backoff first, so a blip at CronJob start does not fail the run;
401/403 and redirects are definitive. `check-prometheus` runs the same query and
reports `NO DATA: ...`. Set `prometheusSanityQuery: ""` only for a backend
that lacks that series.

### Scrape interval

The CPU-limit query samples at the cAdvisor scrape interval (the subquery step, see
[CPU limit](#cpu-limit)). By default the tool detects it once per run: the smallest
`scrapeInterval` of the active `/cadvisor` targets (`/api/v1/targets`), else
`global.scrape_interval` (`/api/v1/status/config`), else **15s** with a `WARNING`.

Prometheus-compatible backends that serve neither endpoint (multi-tenant long-term
stores, for example) fall to that warning on every run while the real interval may
differ. Set it instead:

```yaml
config:
  scrapeInterval: "10s"         # PROMETHEUS_SCRAPE_INTERVAL; empty = detect
```

A set `scrapeInterval` skips detection entirely: no `/api/v1/targets` or
`/api/v1/status/config` call is made and nothing is warned about. The value is a
duration between `5s` and `2m` (`"10s"`, `"1m30s"`); anything else, including a bare
number without a unit, is rejected at startup (`Config.validate` exits 2; the chart
schema rejects it at render time). It is global only: there is no per-namespace or
per-workload annotation, because one Prometheus has one scrape cadence for cAdvisor.

### Fallback when no data

When the URL is reachable but a query returns no data or errors, a
`WARNING` is emitted per container per value:

```
WARNING [prometheus] no CPU request data for <ns>/<container> (url: <url>)
WARNING [prometheus] no memory request data for <ns>/<container> (url: <url>)
WARNING [prometheus] no CPU limit data for <ns>/<container> (url: <url>)
WARNING [prometheus] no memory limit data for <ns>/<container> (url: <url>)
```

| Condition | Result |
|---|---|
| `prometheusUrl` empty | `helm install` fails (or `Config.validate` exits 2 at runtime) |
| URL set, host unreachable | Per-container `WARNING` + that value is `None` (sync continues, no recommendation for that container) |
| Query returns no data | `WARNING` per container; that value is `None` |
| Query exception (timeout, HTTP error) | `WARNING` per container; that value is `None` |

---

## Prometheus queries

All queries are issued against `/api/v1/query` (instant query at current time).
Results are cached in-process per `(url, namespace, container, workload, window/percentile)`
tuple for the duration of the sync — repeated calls within the same run are free.

### CPU request

Estimates the steady-state CPU need at a configurable percentile over a sliding window.

```promql
quantile_over_time(
  <CPU_PERCENTILE>,
  max without(pod)(
    rate(container_cpu_usage_seconds_total{
      namespace="<ns>",
      container="<container>",
      pod=~"<workload>-.*"   ← only when workload name is known
    }[1m])
  )[<CPU_REQUEST_WINDOW>:1m]
)
```

**Why `max without(pod)` before the quantile:** collapses all pods of a workload into a
single time series (the max CPU across replicas at each minute) before taking the
percentile. This makes the recommendation independent of replica count and immune to
outlier pods from short-lived rollouts.

**Default:** p90 over 3 days (`CPU_PERCENTILE=0.90`, `CPU_REQUEST_WINDOW=3d`)

### Memory request

```promql
quantile_over_time(
  <MEM_PERCENTILE>,
  max without(pod)(
    container_memory_working_set_bytes{
      namespace="<ns>",
      container="<container>",
      pod=~"<workload>-.*"
    }
  )[<MEM_REQUEST_WINDOW>:5m]
)
```

Uses `container_memory_working_set_bytes` — the same metric the kubelet uses for OOM
eviction decisions — not `container_memory_usage_bytes` (which includes cache).

**Default:** p90 over 8 days (`MEM_PERCENTILE=0.90`, `MEM_REQUEST_WINDOW=8d`)
A longer window than CPU because memory profiles are stickier and weekly patterns matter.

### CPU limit

Captures the worst-case instantaneous spike, not a smooth average:

```promql
max_over_time(
  irate(container_cpu_usage_seconds_total{
    namespace="<ns>",
    container="<container>",
    pod=~"<workload>-.*"
  }[5m])
  [<CPU_LIMIT_WINDOW>:15s]
)
```

`irate[5m]` with a 15-second subquery step (the detected or configured
[scrape interval](#scrape-interval); 15s is the fallback) catches short startup bursts that `rate[1m]`
would smooth away. `max_over_time` ensures the limit accommodates the historical maximum.

**Default:** `CPU_LIMIT_WINDOW=7d`

### Memory limit

```promql
max_over_time(
  container_memory_working_set_bytes{
    namespace="<ns>",
    container="<container>",
    pod=~"<workload>-.*"
  }[<MEM_LIMIT_WINDOW>]
)
```

**Default:** `MEM_LIMIT_WINDOW=7d`

### Optional safety queries

Off by default, each only when its knob is set; series names are the cAdvisor and
kube-state-metrics ones, no vendor-specific metric. See [Memory safety](#memory-safety) and
[Throttle-aware CPU](#throttle-aware-cpu) for what they decide.

| Query kind | Knob | PromQL (per container, `pod=~"<workload>-.*"`) |
|---|---|---|
| `mem_peak`, `mem_peak_samples` | `memPeakWindow` | `max_over_time(max by(namespace, container)(container_memory_working_set_bytes{...})[<window>:<step>])`, and the same with `count_over_time` for the coverage. `<step>` is the [scrape interval](#scrape-interval) x 20 (5m at a 15s scrape), kept between 1m and 15m |
| `mem_near_miss`, `mem_near_miss_time`, `mem_near_miss_limit` | `memNearMissPercent` | peak of `container_memory_rss / limit` per pod (`memNearMissSignal: working_set` uses `container_memory_working_set_bytes`) over `memRequestWindow` at a step of the scrape interval x 4 (60s at a 15s scrape), the limit read at the same step from `kube_pod_container_resource_limits{resource="memory"}` (else cAdvisor's `container_spec_memory_limit_bytes`); when the peak reaches the threshold, `max_over_time(timestamp(... >= threshold))` for the time of the last such step and the largest limit in force at those steps |
| `cpu_limit_running`, `cpu_throttle`, `cpu_throttle_samples`, `cpu_throttle_usage` | `cpuThrottleThresholdPercent` | the CPU limit the pods run with (`kube_pod_container_resource_limits{resource="cpu"}`, else cAdvisor's `container_spec_cpu_quota / container_spec_cpu_period`); `quantile_over_time(0.95, max by(namespace, container)(sum by(namespace, pod, container)(rate(container_cpu_cfs_throttled_periods_total[5m])) / on(namespace, pod, container) (sum by(namespace, pod, container)(rate(container_cpu_cfs_periods_total[5m])) > 0.1))[<cpuLimitWindow>:5m])` (both sides summed per pod first: right after a restart cAdvisor exports the old and the new container side by side, and an unaggregated one-to-one division fails with "duplicate series") and its `count_over_time`; when the p95 is above the threshold, `quantile_over_time(0.95, ... rate(container_cpu_usage_seconds_total[5m]) ...)` over the same steps |

**Cost, and what bounds it.** Per container with every feature on, in subquery evaluations (each a
selector and an aggregation over the container's series), at a 15s scrape:

| Feature | Queries | Evaluations each | Total |
|---|---|---|---|
| `memPeakWindow: 30d` | 2 (peak, coverage) | 30d / 300s = 8,640 | about 17,000 |
| `memNearMissPercent` | 1, plus 2 only when the threshold is reached | 8d / 60s = 11,520 (a join of two series) | about 11,500, or 35,000 on a near-miss |
| `cpuThrottleThresholdPercent` | 3, plus 1 when above the threshold | 7d / 5m = 2,016 (rates over 5m) | about 6,000 to 8,000 |

That is roughly 35,000 evaluations per container. The time per query depends on the backend
(estimate, not measured here: a second or two on a healthy Prometheus), so with the queries run
four at a time, 1,000 containers with every feature on take on the order of ten minutes. Three things
keep that from becoming a slow sync. The queries run in the worker pool **before** the per-workload
pass and the pass reads them from the cache. The whole phase has a time budget,
`safetyQueryBudgetSeconds` (default 600, `0` = none): when it runs out the remaining containers get
no signal, with one warning, and the sync carries on. And a safety query that fails or times out is
never recorded as a Prometheus error of its namespace, so it cannot hold back pruning or any other
decision. Use `memPeakWindow` and the near-miss on the workloads that need them (annotations), not
cluster-wide, if the budget is tight.

Every one of them is cached per process and fails soft: no series, or a failed query, means no
signal for that container (logged, counted in `prometheus_queries`), never a failed sync.

---

## Resource computation

### Step 1 — Raw Prometheus values

Four values are fetched per container: `cpu_req_raw`, `mem_req_raw`, `cpu_lim_raw`, `mem_lim_raw`.

### Step 2 — Apply margin

Each type has an independent margin. If a per-type margin is not set, falls back to
`MARGIN_FRACTION` (default `0.00` — no automatic margin).

```
cpu_req  = cpu_req_raw  × (1 + effective_cpu_request_margin)
mem_req  = mem_req_raw  × (1 + effective_mem_request_margin)
cpu_lim  = cpu_lim_raw  × (1 + effective_cpu_limit_margin)
mem_lim  = mem_lim_raw  × (1 + effective_mem_limit_margin)
```

### Goal presets

`cpuGoal` / `memGoal` pick a request percentile and a per-type request margin
for one resource in a single word. Empty (the default) means no preset.

| Goal | CPU request | Memory request |
|---|---|---|
| `savings` | p80 + 5% | p85 + 5% |
| `balanced` | p90 + 10% | p90 + 10% |
| `reliability` | p95 + 20% | p99 + 20% |

Rationale:

- `balanced` matches the built-in defaults (p90, +10%) as long as
  `marginFraction` stays at its default `0.10`. With another `marginFraction`
  it is not a no-op: it pins the request margin at +10% (the goal wins over
  `marginFraction` at the same layer). To return to plain defaults under an
  inherited goal, clear it with `cpuGoal: ""` instead.
- CPU is compressible: usage above the request is throttled (or borrowed from
  idle capacity), not killed, so `savings` can sit at p80. Memory is not, so
  its `savings` stays at p85 and `reliability` goes to p99.
- The margin grows with the goal because the percentile alone does not cover
  growth between syncs; +20% at `reliability` absorbs a step change in traffic
  until the next sync reacts.
- Limits are not touched: they come from `max_over_time`, the limit margins,
  the limit multipliers and the OOM path, which already cover the peak.

Precedence, per knob (percentile, request margin):

1. At one layer (helm values, a Namespace, a workload), an explicit
   `cpuPercentile` / `cpuRequestMargin` (or the `mem*` pair) wins over that
   layer's goal.
2. A more specific layer (workload > namespace > helm) wins over a less
   specific one, whether it sets a goal or an explicit value. A workload's
   `cpuGoal: savings` overrides a namespace's `cpuPercentile: "0.70"`, and a
   workload's `cpuPercentile` overrides only the percentile of a namespace's
   goal (the goal's margin still applies).
3. A goal sets the per-type request margin. At the same layer it wins over
   `marginFraction`; a `marginFraction` set at a MORE specific layer wins over
   a less specific layer's goal margin (an explicit `cpuRequestMargin` still
   wins over any `marginFraction`, as before). `marginFraction` stays the
   fallback for whatever nothing else sets (the limit margins).
4. `cpuGoal: ""` (or `"none"`) at a layer clears the goals of less specific
   layers; their explicit percentile / margin values still apply, otherwise
   the built-in default does.

Since presets need an unset percentile to apply at the helm layer, the chart
renders `cpuPercentile` / `memPercentile` as `""` (unset → the goal's value,
else `0.90`). An unknown goal is rejected at startup in helm values (and by
`values.schema.json`), and ignored with a warning in an annotation; `""` and
`none` mean "no goal" everywhere.

### Step 3 — Fallback to multiplier

When Prometheus has no data for a value (returns `None`), limits fall back to:

```
cpu_lim  = cpu_req × CPU_LIMIT_MULTIPLIER   (default: 4×)
mem_lim  = mem_req × MEMORY_LIMIT_MULTIPLIER (default: 3×)
```

If requests are also `None`, the existing values in the YAML are preserved unchanged.

### Step 4 — Apply floors and ceilings

| Variable | Type | Default | Effect |
|---|---|---|---|
| `MIN_CPU_REQUEST_M` | floor | 0 (disabled) | `cpu_req = max(cpu_req, N)` |
| `MIN_MEMORY_REQUEST_MI` | floor | 0 (disabled) | `mem_req = max(mem_req, N MiB)` |
| `MAX_CPU_REQUEST_M` | ceiling | 0 (disabled) | `cpu_req = min(cpu_req, N)` |
| `MAX_MEMORY_REQUEST_MI` | ceiling | 0 (disabled) | `mem_req = min(mem_req, N MiB)` |
| `MAX_CPU_LIMIT_M` | ceiling | 0 (disabled) | `cpu_lim = min(cpu_lim, N)` |
| `MAX_MEMORY_LIMIT_MI` | ceiling | 0 (disabled) | `mem_lim = min(mem_lim, N MiB)` |
| `MIN_CPU_LIMIT_M` | floor (global) | 0 (disabled) | Applied after all per-type computation |
| `MIN_MEMORY_LIMIT_MI` | floor (global) | 0 (disabled) | Applied after all per-type computation |

### Step 5 — Rounding (optional)

When `ROUND_VALUES=true`, each value is rounded up to the nearest
order-of-magnitude step: `1–9 → 10`, `10–99 → 100 step 10`, `100–999 → 100 step 100`, etc.
Example: `101m → 200m`, `11Mi → 20Mi`.

Default: disabled.

### Step 6 — Grow-only / Shrink-only modes

These modes clamp the computed value against the **apiserver-source CR's containers** (what new pods admit with right now). Compared to absolute floors/ceilings (`minCpu*` / `maxCpu*`), these are velocity bounds: "only allow growth" or "only allow shrinkage" relative to the workload's current state.

Configurable globally (chart values), per-namespace, or per-workload (annotation). Hierarchy: **workload > namespace > helm default**.

**Global defaults** — apply to every workload that doesn't override:

| Env var | Helm key | Default | Effect |
|---|---|---|---|
| `GROW_ONLY` | `config.growOnly` | `false` | Only increase values globally |
| `SHRINK_ONLY` | `config.shrinkOnly` | `false` | Only decrease values globally |

**Per-namespace / per-workload annotation** — overrides the global for that scope:

```yaml
metadata:
  annotations:
    kube-resource-updater.growOnly: "true"     # only grow this workload
    # or
    kube-resource-updater.shrinkOnly: "true"   # only shrink this workload
```

**Behaviour summary** (with workload-level set):

| Workload annotation | Helm default | Effective mode |
|---|---|---|
| `growOnly` | shrinkOnly | growOnly (workload wins) |
| `shrinkOnly` | growOnly | shrinkOnly (workload wins) |
| none | shrinkOnly | shrinkOnly (inherited) |
| none | growOnly | growOnly (inherited) |
| none | none | normal — always overwrites |

Modes apply independently to each container, request and limit dimension.

**Operation order** — the one clamp order for a container, relative to
OOM-aware, guardrails, bounds and the [limit policy](#step-7--limit-policy).
Each step feeds the next; later steps win over earlier ones:

```
0. cooldown / sample-quality hold — start from the live CR values instead of
                                    Prometheus (steps 1b-7 still run)
1. compute_from_prom()        — raw recommendation, with floors and ceilings
1b. limit policy, seed        — keepLimits / raiseLimitsIfNeeded start the
                                 limit from the pod template's own limit
2a. memNearMissPercent         — working set within X% of the limit = a soft
                                 OOM event (memory safety, opt-in)
2. apply_oom_bump()            — if fresh OOMKilled event (or near-miss) detected
3a. oomFloorDecayDays          — the sticky floor steps down after a quiet
                                 period (opt-in; never below 3b or the value
                                 computed in step 1)
3. apply_sticky_floor()        — prior OOM floor
3b. memPeakWindow              — memory LIMIT never below the long-window peak
                                 + margin (opt-in; the request is not touched)
3c-e. cpuThrottle*             — throttled p95 above the threshold raises the CPU
                                 limit; its sticky floor, and its decay
                                 (opt-in; a computed CPU limit only)
4. apply_grow_shrink(old_res)  — operator POLICY clamp vs apiserver-source CR
   (the value wanted for step 7 is taken here, before the cap)
4b. maxChangePercent           — per-sync step cap; OOM memory growth exempt.
                                 The 3b and 3c-e floors are put back after the
                                 cap: it never takes the limit below them
5. ceilings, then floors       — hard INVARIANTS (max*, then min*); values kept
                                 from the live CR are clamped to a lowered
                                 ceiling too, a limit ceiling below the
                                 request lowers the request, and floors run
                                 last (a min* floor above the other
                                 dimension's max* raises the limit to it)
5a. limit policy, assert       — the limit of every policy-managed resource is
                                 set from the pod's own limit (plus the OOM
                                 limit of step 2/3 if it survived step 4);
                                 keepLimits clamps the request to it. Wins
                                 over the floors and the cap of 4b/5, and
                                 over the limit ceilings for a limit the policy
                                 only keeps from the template (not emitted)
5a'. limit >= request          — a limit below its request is raised to it
5b. emitCpuLimits=false        — drop limits.cpu (wins over a CPU policy)
6. OOM suppression detection   — floor/history only for bumps that survived
6b. HPA-aware step            — keeps an autoscaler's scale point (request x
                                 target); may raise / clamp a request, then the
                                 same tail (5-5b) re-applies the hard invariants.
                                 Runs on the value that would be written and
                                 again on the held values when 7 holds
7. apply thresholds (workload) — the value wanted (as in 4, then run through
                                 5-5b and 6b, so AFTER the limit policy and the
                                 HPA step, and in the
                                 emitted form: a limit the policy only passes
                                 through from the template is not in the CR
                                 and is not compared) vs the live CR. No
                                 container reaching the thresholds → every
                                 container keeps its live CR values, which go
                                 through the same 3-4 (3b and 3c-e included)
                                 and 5-5b. An OOM / near-miss bump, a sticky
                                 floor, a memory-peak floor or a throttle bump
                                 that raises the emitted value above the live
                                 one is never held: it is a safety increase
```

Steps 5-5b are one function in the code (`_finalize_resources`), shared by the
written value, the apply-threshold comparison and the threshold hold, so the
three cannot drift apart.

> **Interaction with OOM-aware:** `shrinkOnly` is **absolute** — even when the slow-path detects a fresh OOMKilled event, the bump is computed but reverted by `shrinkOnly` (operator policy beats kernel signal, the tool doesn't second-guess). The pod will continue OOMing. A clear WARNING is logged:
>
> ```
> [oom-bump-suppressed] my-app/api/main: shrinkOnly clamped bump 200Mi → 300Mi back to 200Mi;
>     pod will continue OOMing until operator removes shrinkOnly OR sets
>     oomDetectionEnabled=false on this workload.
> ```
>
> When `oom-bump-suppressed` fires, the `oom-floor.<container>` annotation is NOT stamped (truthful — floor reflects what was applied, not what was attempted), but `oom-last-event.<container>` advances so dedupe doesn't re-process the same event next sync.
>
> `growOnly` has no conflict — bump grows, growOnly allows growth.

> **Both flags active = "freeze":** the workload is held at its current CR values; OOM bumps are suppressed by `shrinkOnly`; only floors/ceilings can still change values. Logged loudly per sync:
>
> ```
> [freeze] my-app/api: growOnly + shrinkOnly both active — workload frozen at current CR values
>     (only floors/ceilings can still change values; OOM bumps will be suppressed by shrinkOnly
>     with a separate warning). Remove one flag to resume normal operation.
> ```

> **First sync for a workload:** the apiserver-source CR's `spec.containers` is the comparison baseline for grow/shrink. On the very FIRST sync for a workload (no CR exists yet), grow/shrink no-op — there's nothing to compare against. Subsequent syncs use the previously-written CR as the baseline.

### Step 7 — Limit policy

`limitPolicy` decides how a container's **limit** is chosen, separately from
the request. It exists for runtimes that size themselves from the container
limit when they start (a JVM taking its heap from the memory limit, for
example), which break when a sync moves the limit under them, and for
admission policies that require `limits >= requests`.

| Policy | Limit | Request |
|---|---|---|
| `compute` (default) | From the Prometheus peak or the multipliers, as in steps 1-6 | Unchanged |
| `raiseLimitsIfNeeded` | The **pod-template** limit is the base (the template is the source of truth, not the live CR). Only while the new request exceeds it is the limit raised to `request x limitRaiseRatio` (default `1.0` = the request), trimmed by `maxCpuLimitM` / `maxMemoryLimitMi` but never below the request. Switching a workload from `compute` therefore returns its limits to the template values on the next sync; a raised limit is derived again from the template each sync, so it comes back down once the request fits | Unchanged |
| `keepLimits` | Never computed or emitted: the pod keeps its template limit | Clamped to the template limit |

Set it globally (`config.limitPolicy`), per resource (`config.cpuLimitPolicy`,
`config.memoryLimitPolicy`; empty inherits `limitPolicy`), or per namespace /
workload through the same-named annotations (`kube-resource-updater.limitPolicy`,
`.cpuLimitPolicy`, `.memoryLimitPolicy`, `.limitRaiseRatio`; the ratio must be a
finite number in 1.0-10.0, otherwise it is ignored with a warning). A generic
`limitPolicy` annotation replaces whatever a lower layer set per resource
(helm or namespace); a per-resource annotation beats a generic one in the same
layer, and a more specific layer's key beats a less specific layer's.
An invalid value is dropped with a warning and the inherited policy stays in
force; an invalid value in the chart config fails at startup (exit 2).

A resource with no limit in the template gets none (a live CR limit left by an
earlier `compute` run is not carried over): the policy never invents a limit, and there
is nothing to clamp a request against.

**How a kept limit reaches the pod.** The admission webhook replaces a
container's whole `limits` sub-tree whenever the CR carries a non-empty one. So
when every limit of a container is the template's own, the CR carries **no**
`limits` at all and the pod keeps its template limits untouched. When any other
limit is emitted (a computed limit on the other resource, or a raised one), the
kept limit is **pinned**: emitted with the template's value, so the replace
cannot drop it. The result, checked end to end in the QA suite: a limit present
in the template is present on the admitted pod, and `limit >= request` holds on
every container, under every policy.

**Clamp order.** The limit policy takes part in the single
[operation order](#step-6--grow-only--shrink-only-modes) above: it is seeded
before the OOM steps (1b) and asserted after the ceilings and floors (5a), so
it wins over the request floors, `maxChangePercent` and the `max*` ceilings on
the limit, because a request above its limit is rejected by the apiserver
after the webhook has mutated the pod. A request lowered this way is logged
(`[limit-policy]`). The OOM bump is `oomBumpFactor` x the limit that was
killed, rounded up to a whole Mi, capped by `maxMemoryLimitMi`.

Interplay worth knowing:

- **OOM bumps still raise the memory limit under both non-compute policies** — relieving the OOM is the point of the bump. The bumped limit is recorded as the sticky `oom-floor`, so later syncs keep it (they do not fall back to the template limit), and `keepLimits` clamps the request to the bumped limit, not the template's. `shrinkOnly` still suppresses the bump with the existing `oom-bump-suppressed` warning.
- **`emitCpuLimits: false` wins over a CPU policy**: the CPU limit (the template's included) is removed and no CPU request clamp applies, since no CPU limit is in force. A kept memory limit is pinned in that case so removing the CPU limit cannot drop it. To keep a template CPU limit, leave `emitCpuLimits: true`.
- **`growOnly` / `shrinkOnly` / `maxChangePercent`** keep acting on requests. They cannot move a policy-managed limit away from the pod's limit, except `shrinkOnly` suppressing an OOM bump as above.
- **`min*` floors and `max*` ceilings bound only the values the tool emits.** A limit the policy preserves is the pod template's own, so it is not rewritten: a template limit above `maxCpuLimitM` / `maxMemoryLimitMi` (or below a `min*Limit*` floor) is left as it is. A *raised* limit is emitted, so `maxCpuLimitM` / `maxMemoryLimitMi` apply to it: they trim the headroom `limitRaiseRatio` adds, and a ceiling below the request lowers the request (steps 5 and 5a of the [operation order](#step-6--grow-only--shrink-only-modes)), so `limit >= request` still holds.
- **Request floors vs `keepLimits`**: when `minMemoryRequestMi` (or the CPU floor) is above the kept limit, the limit wins and the request is lowered to it.
- Only `cpu` and `memory` limits are managed; other keys in a template's `limits` (for example `ephemeral-storage`) are dropped whenever a CR emits any limit, as before.

---

## Write-back target

The tool writes a single target: one `ResourceOverride` CR per workload, grouped per-namespace into one multi-doc YAML file inside the cluster's gitops repo. There are no Helm-value-tree or Kustomize-patch write-back modes anymore — the CR + admission webhook combination decouples the resource override from the underlying app's structure.

### File layout

```
<crWriteback.repoUrl>@<crWriteback.branch>:
  <crWriteback.path>/
    <namespace-1>.resource-override.yaml    ← one file per opted-in namespace
    <namespace-2>.resource-override.yaml
    ...
```

The three `crWriteback.*` values are chart values; the chart `required` template fails the install when `repoUrl` or `path` is empty.

> **Changing `crWriteback.path` after first sync leaves orphans.** The orphan-cleanup pass only scans inside the configured `crWriteback.path` — it doesn't know the old path. Files written under the previous path stay in the repo and (if the ArgoCD Application's `directory.recurse: true`) still get applied as CRs in the cluster, including stale ones for workloads that no longer opt in. Mitigation: when you change the path, manually `git rm -r <old-path>/` in the gitops repo before the next sync. The tool will not detect or warn about this — moving the path is a deliberate operator action and recursive-scanning the whole repo for orphan CR-shaped files would be expensive and risky.

> **Two workloads with the same name in the same namespace** (e.g. `Deployment/foo` + `StatefulSet/foo`) get their CR names auto-disambiguated with a kind prefix: `deployment-foo` + `statefulset-foo`. The tool logs a WARNING with the rename so operators with selectors hardcoded against the bare CR name can update. To avoid the prefix, rename one of the colliding workloads. Non-colliding workloads keep their bare workload name as `cr_name`.

### One file, one document per workload

```yaml
# manifests/kube-resource-updater/my-app.resource-override.yaml
apiVersion: kube-resource-updater.io/v1
kind: ResourceOverride
metadata:
  name: my-app-api          # == workload name (Deployment / StatefulSet)
  namespace: my-app
  labels:
    app.kubernetes.io/managed-by: kube-resource-updater
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: my-app-api
  containers:
    - name: api
      requests: { cpu: 280m, memory: 412Mi }
      limits:   { cpu: 1120m, memory: 1236Mi }
---
apiVersion: kube-resource-updater.io/v1
kind: ResourceOverride
metadata:
  name: my-app-worker
  namespace: my-app
  ...
```

The selector is derived from the workload's PodTemplate labels in priority order: `app.kubernetes.io/instance` → `app.kubernetes.io/name` → `app.kubernetes.io/component`. Loki specifically motivated using all three: its chart deploys four StatefulSets sharing `instance` and `name`, and only `component` disambiguates them. A workload whose PodTemplate carries none of the three (charts using `app:` / `run:`, plain manifests) gets the workload's own `spec.selector.matchLabels`, which every pod of the workload carries by construction. Without one (a CronJob) the stable template labels are used (rollout hashes, Job ids, `version`, `managed-by` and `helm.sh/chart` dropped). The old guess `app.kubernetes.io/instance: <release>` / `app.kubernetes.io/name: <target-name>` is kept only when the pods really carry it: a selector label the pods lack makes a CR that never matches a pod, so nothing is applied and nothing is restarted.

Container resources land **flat** under `spec.containers[i].{requests,limits}` — no `resources:` wrapper (the CRD's OpenAPI v3 schema rejects it).

### Orphan cleanup

When a namespace stops opting in (`kube-resource-updater.enabled: "true"` removed), the next sync detects the orphan file under `crWriteback.path` and `git rm`s it as part of the same commit. A file is pruned only when it is **tool-owned** — one of its documents carries `app.kubernetes.io/managed-by: kube-resource-updater` — and it is not a file this sync writes. That covers `<namespace>.resource-override.yaml` files at the path root and `*.yaml` files one directory below it (older per-namespace layouts); operator-added YAMLs without the label survive wherever they are. Per-workload `dryRun` workloads keep their committed doc and file. Nothing is pruned on a sync that produced no CRs at all.

In `writebackMode: direct` the same notion applies to live objects: CRs labelled `managed-by: kube-resource-updater` that this sync does not render are deleted, **when they belong to this release** (see [Two releases in one cluster](#two-releases-in-one-cluster)); CRs without the `managed-by` label are never listed.

### Push direct vs Merge Request

`config.createMr` (default `true`) selects between:
- **`createMr: true`** — push to the work branch (`config.mr.workBranch`, default `resource-updater/sync`), open or update one MR/PR per repo. MR metadata (`assignees` / `reviewers` / `labels` / `squash`) comes from `config.mr.*`. Clusters sharing one repo need distinct work branches.
- **`createMr: false`** — push direct to `crWriteback.branch`. Useful when the operator wants OOM-aware bumps to apply without manual review gates. `createMr` also resolves per namespace / workload, so one sync can push some workloads direct and route the rest through an MR.

A direct push rejected because the branch moved on since the clone (another writer) is rebased onto `origin/<branch>` and retried **once**. A second rejection, a rebase conflict, or any other rejection (protected branch, missing permission) ends the sync with one redacted `[push]` error and exit code 1 — no traceback, no retry loop; the next scheduled sync re-renders from the new tip.

### Write-back modes

`config.writebackMode` (default `gitops`) chooses the write path:

- **`gitops`** — everything above: CRs are committed to git and a GitOps engine applies them.
- **`direct`** — no git. Each rendered CR is server-side applied to the API (`PATCH` with `application/apply-patch+yaml`, field manager `kube-resource-updater`, `force=true`). The apply body holds only tool-owned fields — `spec`, the `managed-by` and owner labels, the OOM and audit annotations — so operator annotations and labels stay with their own field manager and `force` takes nothing foreign. A container field that another manager still co-owns after the apply (typically one written by Argo CD before the switch) is cleared by replacing `spec.containers` wholesale. CRs whose spec and tool annotations already match are not written.

  Audit trail: every change stamps `kube-resource-updater.io/last-changed` (RFC3339) and `kube-resource-updater.io/previous-resources` (compact JSON `{container: {requests, limits}}` of the prior values) on the CR, and records a `ResourcesUpdated` Event (`kubectl get events --field-selector involvedObject.kind=ResourceOverride`) whose message lists `old→new` per field. The same two annotations are rendered into gitops-mode CRs too (refreshed only when the resources change, so no-op syncs stay byte-identical).

  Foreign ownership: if any field manager other than `kube-resource-updater` owns something under `spec` (the CR is still in an Argo CD Application, or was hand-applied), the CR is skipped — no apply, no orphan delete — with an `[direct] … spec is owned by …` error. Set `config.direct.adoptForeignCRs: true` for one deliberate migration sync: the forced apply (plus the `spec.containers` replace) moves ownership to the tool, after which the flag can go back to `false`.

  ArgoCD tracking metadata is removed from live CRs in direct mode: the `argocd.argoproj.io/tracking-id` annotation, plus `app.kubernetes.io/instance` **only** when its `managedFields` owner is an `argocd*` manager (Argo CD label tracking) — the same label set by Helm, kustomize or a person is left alone, as are operator-set Argo CD options such as `sync-options` / `compare-options`. In gitops mode only a committed `argocd.argoproj.io/tracking-id` is dropped; operator-set Argo CD options in git are kept. The CR path must not stay under an Argo CD Application in direct mode.

  No `crWriteback`, git token or author identity is required or validated. RBAC: the chart adds `create`/`patch`/`delete` on `resourceoverrides` and `create`/`patch` on `events` to the sync ClusterRole only in this mode. `dryRun` logs every would-be apply and delete without writing.

A third mode, `push-only` (commit + push a branch, no MR), is planned — see the ROADMAP.

### Two releases in one cluster

Two releases can share a cluster, for example a dry-run release for some namespaces and a live release for others. Every CR the tool writes (both modes) carries `kube-resource-updater.io/owner: <releaseName>.<releaseNamespace>`, injected by the chart (`releaseName` / `releaseNamespace` in the ConfigMap; `RELEASE_NAME` / `POD_NAMESPACE` outside the chart). A value that is not a valid label value, or longer than 63 characters, is cut and suffixed with a hash of the pair.

- **Prune is scoped to the owner.** Direct-mode orphan deletion and the "managed CRs remain" warning only consider CRs carrying this release's owner, so two releases with disjoint selections never delete each other's `ResourceOverride`s.
- **Release identity unknown.** A ConfigMap without `releaseName` (the image bumped before the chart, an image-only bump, a chart rollback) gives the tool no owner. It then deletes only CRs **without** an owner label **inside the namespaces it selects** (never cluster-wide), never deletes or relabels one that carries an owner (direct apply and gitops rendering both keep an existing owner label as it is), and logs one WARNING per run: `release identity unknown (releaseName missing): pruning restricted to ownerless CRs inside the selection`. Upgrade chart and image together.
- **Upgrading from 0.3.1 or earlier.** Existing CRs carry no owner label. A release adopts an ownerless CR only when its namespace is selected by that release right now: the next sync stamps the owner on every CR it keeps, and prunes the orphans in that selection as before. A CR that is kept but has no entry this sync (held, no Prometheus data) gets the owner by a label-only patch. An ownerless CR in any namespace the release does not select is never pruned; the sync (and the empty-selection check) logs `N legacy ResourceOverride(s) without an owner label outside the selection are left alone`, so delete or relabel them. Stamping only the label is not a resource change: it emits no `ResourcesUpdated` Event, and the sync logs one INFO line with the count. In gitops mode the committed docs gain the same label once (one commit or MR).
- **Owner conflicts, renames and moves.** A live CR carrying an owner that is not this release's is never applied over or deleted. It is an **owner conflict**: the CR is skipped with an ERROR, the sync exits 1 at the end, and the count shows as `owner_conflicts` in the run summary and in `resource_updater_sync_apply_results{result="owner_conflicts"}`. Two things cause it: two releases selecting the same namespace (give each a disjoint selection), or one release renamed, reinstalled under another name, or moved to another namespace, so its derived owner no longer matches the CRs it wrote. For the second case pick one:
  - `config.owner` (env `RELEASE_OWNER`): an explicit owner value, used instead of `<releaseName>.<releaseNamespace>`. Set it to the value the CRs already carry and nothing changes.
  - `config.adoptOwners` (env `ADOPT_OWNERS`, comma separated): former owner values. CRs carrying one of them are adopted: relabelled to the current owner on the next sync and pruned when orphaned, **only** inside the namespaces this release selects. Remove the entry once every CR has the new owner.
  - Relabel by hand: `kubectl label resourceoverride <name> -n <namespace> kube-resource-updater.io/owner=<new owner> --overwrite` (all CRs of an old owner in a namespace at once: `kubectl label resourceoverrides -n <namespace> -l kube-resource-updater.io/owner=<old> kube-resource-updater.io/owner=<new> --overwrite`).
- **gitops mode.** Each release writes under its own `crWriteback.path` (the files are `<namespace>.resource-override.yaml`), so there is no cross-release prune: orphan-file cleanup only walks the release's own path. **Sharing a path does not make two releases safe.** The only safeguard there is that a file whose CRs carry another owner is not *pruned*; a namespace file that two releases both write is rewritten from scratch by whichever commits last, and a path shared by releases with the same namespace silently overwrites the other's content. Give every release its own path. Files without an owner label are still pruned.
- **The webhook is release-agnostic on purpose.** A pod must be patched by exactly one CR, so the validating webhook compares every `ResourceOverride` in a namespace whichever release wrote it: a CR whose selector and container names overlap a CR of another release is rejected like any other overlap. Each release's mutating webhook patches only pods in the namespaces its own selection covers.
- **Chart.** Install the second release with `crds.install: false` (the CRD is cluster-scoped and has one owner), a distinct release name, and disjoint `config.includeNamespaces` (with `webhook.restrictToSelectedNamespaces: true` so each webhook only ever sees its own namespaces).

---

## Git operations and MR creation

### Clone

The repository is cloned with `--depth=1` on the branch configured via `config.crWriteback.branch` (default `main`).

### Commit

Author name and email are configurable via `GIT_AUTHOR_NAME` / `GIT_AUTHOR_EMAIL`.

Commit message format:
```
chore(resources): update resource requests/limits

[one line per workload: container → cpu_req / mem_req / cpu_lim / mem_lim]
```

### Push vs MR

When `CREATE_MR=true` (default):
- Changes are pushed to the work branch (`config.mr.workBranch`, default `resource-updater/sync`)
- A GitLab Merge Request is opened with a full diff table showing before/after values
  and percentage deltas for every container

When `CREATE_MR=false`:
- Changes are pushed directly to the target branch

**MR deduplication:** if an MR from the work branch (`config.mr.workBranch`) to the target branch
already exists, the existing MR is reused (HTTP 409 → list and return the existing URL).

**Repository grouping:** applications sharing the same `repoURL + targetRevision` are
batched into a single git clone + commit + push, producing one MR per repository
regardless of how many Applications reference it.

### Dry run

When `DRY_RUN=true`, all Prometheus queries, resource computation, and YAML patching
run normally, but no git (or, in direct mode, API) writes are performed. Computed values are logged.

---

## Annotations reference

> The tool runs in **webhook + `ResourceOverride` CRD** mode. Annotations are set on **`Namespace`** (opt-in marker — required) and optionally on individual workloads (`Deployment` / `StatefulSet`) to override defaults for that workload only. All keys use the prefix `kube-resource-updater.` and camelCase value names matching `values.yaml`. The full source of truth is [`src/overrides.py`](../src/overrides.py) (`_KEY_SPEC`).

### Markers (no Config field; behavior-only)

| Annotation | Scope | Description |
|---|---|---|
| `kube-resource-updater.enabled` | Namespace only | **Required**. `"true"` opts the namespace into discovery; everything in this namespace is then evaluated. |
| `kube-resource-updater.skip` | Workload only | `"true"` excludes this specific workload from sync + webhook patches. **Important:** if the workload previously had a CR managed by the tool, setting `skip` causes the next sync to REMOVE the CR from the file → ArgoCD prunes the CR → admission webhook stops patching → new pods admit with deployment-spec resources (whatever `resources:` is in the chart/manifest). If you want to keep the existing CR frozen instead, use `growOnly: "true"` + `shrinkOnly: "true"` together (freeze semantics). |
| `kube-resource-updater.skipContainers` | Namespace OR workload | CSV of container names to leave alone (e.g. `"istio-proxy,linkerd-proxy"`). Init containers are always skipped automatically. An explicit empty string at workload-level clears an inherited namespace list. |
| `kube-resource-updater.inPlaceResize` | Namespace OR workload | `"true"` makes the webhook resize the workload's running pods in place (`pods/resize`) when its CR changes, before (and instead of) an auto-rollout restart; the restart is only the fallback for a change that cannot be applied in place. Hierarchy: workload > namespace > `webhook.inPlaceResize.defaultEnabled` (default `false`). Only acts when the chart's `webhook.inPlaceResize.enabled` is `true`. See [In-place resize](#in-place-resize). |
| `kube-resource-updater.autoRollout` | Namespace OR workload | `"true"` makes the webhook stamp `kubectl.kubernetes.io/restartedAt` on the workload's PodTemplate when its CR changes, triggering a rolling restart. Hierarchy: workload > namespace > `webhook.autoRollout.defaultEnabled` (default `false`). Only acts when the chart's `webhook.autoRollout.enabled` is `true`; that toggle alone restarts nothing. |
| `kube-resource-updater.healthGateEnabled` | Namespace OR workload | Opt-out of the sample-quality gates (default `true` via helm). False = recompute the recommendation from the window even when the source pods were crash-looping or the percentile is backed by almost no samples. See [Sample-quality gates](#sample-quality-gates). |
| `kube-resource-updater.oomDetectionEnabled` | Namespace OR workload | Opt-out of OOM-aware bumps for a specific workload (default `true` via helm). |
| `kube-resource-updater.oomFloorEnabled` | Namespace OR workload | Makes OOM bumps **sticky** via `oom-floor.<container>` annotation on the CR (default `true`). False = one-shot bumps; the limit goes up this sync but no floor is recorded, so the next Prom-driven recommendation can drop the limit again. |
| `kube-resource-updater.oomFloorReset` | Namespace OR workload | One-shot opt-in. `"true"` causes the next sync to clear `oom-floor.<c>` + `oom-last-event.<c>` + `oom-boost-history.<c>` (and, when present, `oom-decay-backoff.<c>` and the `throttle-*` annotations) for every container of every CR in scope. The tool does NOT auto-remove this annotation — operator deletes it manually after confirming the reset took effect. |
| `kube-resource-updater.createMr` | Namespace OR workload | `"true"` (default) opens a Merge Request for this workload's diff; `"false"` pushes direct to the target branch; resolution follows the workload > namespace > helm hierarchy. A single sync can produce two parallel pushes per repo: one direct (workloads with `createMr=false`), one MR (workloads with `createMr=true`). |

### Config overrides (anything from the chart's `config:` block)

Every key in `config:` of [`values.yaml`](../charts/kube-resource-updater/values.yaml) is overridable per-namespace and per-workload via `kube-resource-updater.<key>` (camelCase preserved). Resolution order: **workload > namespace > helm default**. Common overrides:

| Annotation | Type | Description |
|---|---|---|
| `kube-resource-updater.cpuPercentile` | float | e.g. `"0.95"` — percentile for CPU request estimation |
| `kube-resource-updater.memPercentile` | float | Percentile for memory request estimation |
| `kube-resource-updater.cpuRequestWindow` | duration | Prometheus lookback, e.g. `"5d"` |
| `kube-resource-updater.memRequestWindow` | duration | Same for memory request |
| `kube-resource-updater.marginFraction` | float | `"0.20"` = +20% headroom over the percentile |
| `kube-resource-updater.cpuLimitMultiplier` | float | Fallback: limit = request × N when no Prometheus data |
| `kube-resource-updater.memoryLimitMultiplier` | float | Same for memory |
| `kube-resource-updater.minCpuRequestM` | int | Floor in millicores |
| `kube-resource-updater.minMemoryRequestMi` | int | Floor in MiB |
| `kube-resource-updater.maxMemoryLimitMi` | int | Hard ceiling, also caps OOM bumps and sticky OOM floors |
| `kube-resource-updater.coldStartCpuFloorM` | int | Cold-start CPU floor (millicores) for a freshly-OOMed container with no Prometheus history; avoids the sub-10m CFS throttle trap. Default `10` |
| `kube-resource-updater.growOnly` | bool | Only allow resources to increase this sync |
| `kube-resource-updater.shrinkOnly` | bool | Only allow resources to decrease |
| `kube-resource-updater.oomBumpFactor` | float | Multiplier applied to the limit at OOM time, default `"1.5"` |
| `kube-resource-updater.memPeakWindow` | duration | Long window whose memory working-set peak (+ `memPeakMargin`) is a floor for the memory limit; `""` (default) = off. See [Memory safety](#memory-safety) |
| `kube-resource-updater.memPeakMargin` | float | Headroom over that peak, `0`-`5`, default `"0.10"` |
| `kube-resource-updater.memNearMissPercent` | float | Percent (`0`-`100`) of the memory limit the measured memory must reach to count as a near-miss (a soft OOM); `0` (default) = off |
| `kube-resource-updater.memNearMissSignal` | enum | `rss` (default) or `working_set`: what the near-miss ratio is measured on. An unknown value is ignored with a warning |
| `kube-resource-updater.oomFloorDecayStepIntervalHours` | float | Hours between two decay steps of a floor, `0`-`8760`, default `"24"`; `0` = every sync |
| `kube-resource-updater.cpuThrottleMaxBumps` | int | Throttle bumps in a row before bumping stops and the container is flagged, `1`-`20`, default `"3"` |
| `kube-resource-updater.oomFloorDecayDays` | float | Days without an OOM / near-miss before the sticky OOM floor may decay; `0` (default) = never |
| `kube-resource-updater.oomFloorDecayStepPercent` | float | Largest step a floor takes down per sync, `1`-`100`, default `"10"`; also used by `cpuThrottleFloorDecayDays` |
| `kube-resource-updater.cpuThrottleThresholdPercent` | float | Throttled share of CFS periods (p95) above which the CPU limit is raised; `0` (default) = off. See [Throttle-aware CPU](#throttle-aware-cpu) |
| `kube-resource-updater.cpuThrottleBumpFactor` | float | Multiplier on the running CPU limit, `1`-`10`, default `"1.25"` |
| `kube-resource-updater.cpuThrottleFloorDecayDays` | float | Days without a throttle bump before the throttle floor may decay; `0` (default) = never |
| `kube-resource-updater.maxRestartsInWindow` | int | Restarts tolerated inside the widest request window before the recommendation is held. Default `3`; `0` disables the gate |
| `kube-resource-updater.minSampleCoverage` | float | Fraction of the window's evaluation points that must carry data before a percentile is trusted. Default `"0.25"`; `0` disables the gate |
| `kube-resource-updater.maxChangePercent` | float | Per-sync change cap in percent of the current value; `0` disables. See [Guardrails](#guardrails) |
| `kube-resource-updater.cooldownHours` | float | Minimum hours between non-OOM changes of this workload; `0` disables |
| `kube-resource-updater.cpuGoal` / `memGoal` | enum | `savings`, `balanced` or `reliability` — percentile + request margin preset. See [Goal presets](#goal-presets). An unknown value is ignored with a warning |
| `kube-resource-updater.minCpuChangeM` / `minCpuChangePercent` | int / float | CPU apply thresholds; `0` disables each. See [Apply thresholds](#apply-thresholds). Negative or non-numeric values (e.g. `"10m"`) are ignored with a warning |
| `kube-resource-updater.minMemoryChangeMi` / `minMemoryChangePercent` | int / float | Memory apply thresholds; same rules |
| `kube-resource-updater.emitCpuLimits` | bool | `"false"` = never write `limits.cpu` (requests-only CPU) |
| `kube-resource-updater.limitPolicy` | enum | `compute` \| `raiseLimitsIfNeeded` \| `keepLimits` for both resources. See [Limit policy](#step-7--limit-policy) |
| `kube-resource-updater.cpuLimitPolicy` / `memoryLimitPolicy` | enum | Same, for one resource (beats `limitPolicy` in the same annotation set) |
| `kube-resource-updater.limitRaiseRatio` | float | `raiseLimitsIfNeeded`: new limit = request × N when the request exceeds the limit (`1.0`–`10.0`, default `1.0`) |
| `kube-resource-updater.hpaMode` | enum | How to treat an autoscaler on a `Utilization` target: `ignore` (default), `adjust`, `preserve`, `preserveUnlessUnderProvisioned`. See [HPA-aware rightsizing](#hpa-aware-rightsizing) |
| `kube-resource-updater.hpaTargetMin` / `hpaTargetMax` | int | Bounds in percent (1-100) for an autoscaler target the tool writes. Defaults `50` / `90` |
| `kube-resource-updater.hpaSkipScaledResources` | bool | `"true"` = never rightsize the resources an autoscaler scales on |
| `kube-resource-updater.hpaScalePointHeadroom` | float | Fraction above observed usage the scale point must keep when the needed target is out of bounds. Default `"0.2"` |
| `kube-resource-updater.hpaHeadroomLoadSignal` | bool | `"false"` = check the cpu headroom against the per-pod usage alone instead of the workload load at minReplicas (memory always uses the per-pod usage). Default `"true"` |
| `kube-resource-updater.hpaScaleOutFloorWindow` | duration | Window of the [scale-out floor](#scale-out-floor): an HPA that ran above `minReplicas` in it keeps the cpu request at the anchored one. Also the window of the cpu [burst peak](#burst-peak) the headroom rule checks. `"0"` / `"off"` = both off. Default `"7d"` |

Unknown keys log a typo warning at sync time listing the known set. A malformed value (e.g. `oomBumpFactor: "yes"`) falls through to the next layer of the hierarchy rather than crashing.

---

## Configuration reference

Configuration is loaded from a ConfigMap mounted at
`/etc/kube-resource-updater/config.yaml`. The Helm chart renders this file from
`values.yaml`; only `GITLAB_TOKEN` stays as an environment variable (from the
`gitlab.existingSecret`).

**Config file structure:**

```yaml
config:            # global defaults
  dryRun: false
  createMr: true
  cpuPercentile: "0.90"
  ...
```

One install serves one cluster; per-namespace / per-workload tuning goes through annotations.

> **Local development fallback:** when no config file is found, the tool falls back to
> environment variables with a deprecation warning. Env var names are listed below each
> table entry. This fallback will be removed in a future major release.

### Git / GitLab

| Config key | Env var (deprecated) | Default | Description |
|---|---|---|---|
| — | `GITLAB_TOKEN` | `""` | GitLab token — always read from env var, never in the ConfigMap |
| — | `GITLAB_URL` | `""` | GitLab base URL — always read from env var |
| `gitlabUsername` | `GITLAB_USERNAME` | `""` | Username for token auth (user-generated tokens) |
| `gitAuthorName` | `GIT_AUTHOR_NAME` | `kube-resource-updater` | Git commit author name |
| `gitAuthorEmail` | `GIT_AUTHOR_EMAIL` | `kube-resource-updater@cluster.local` | Git commit author email |
| `writebackMode` | `WRITEBACK_MODE` | `gitops` | `gitops` commits CRs to git; `direct` server-side applies them to the cluster API (see [Write-back modes](#write-back-modes)) |
| `direct.adoptForeignCRs` | `DIRECT_ADOPT_FOREIGN_CRS` | `false` | Direct mode: take over CRs whose `spec` another field manager owns; default skips them with an error |
| `createMr` | `CREATE_MR` | `true` | `true` opens a GitLab MR; `false` pushes directly |
| `mr.workBranch` | `MR_WORK_BRANCH` | `resource-updater/sync` | Source branch of the MR/PR. Must start with `resource-updater/` (the tool force-pushes it); one per cluster when several share a repo, e.g. `resource-updater/<cluster>` |
| `dryRun` | `DRY_RUN` | `false` | `true` skips all git operations |

### Namespace selection keys

See [Namespace selection](#namespace-selection) for the precise rule.

| Config key | Env var (deprecated) | Default | Description |
|---|---|---|---|
| `includeNamespaces` | `INCLUDE_NAMESPACES` (CSV) | `[]` | Namespaces managed without a Namespace annotation; exact names or `*` / `?` globs |
| `excludeNamespaces` | `EXCLUDE_NAMESPACES` (CSV) | `[]` | Namespaces never managed; always wins |
| `defaultEnabled` | `DEFAULT_ENABLED` | `false` | Manage every namespace except excluded / opted-out ones |
| `releaseNamespace` | `POD_NAMESPACE` | `""` | Chart-injected; never managed, even when annotated |

### Prometheus

| Config key | Env var (deprecated) | Default | Description |
|---|---|---|---|
| `prometheusUrl` | `PROMETHEUS_URL` | `""` | Prometheus base URL (required). |
| `prometheusHeaders` | — | `{}` | Plain HTTP headers sent on every Prometheus call, e.g. `X-Tenant-Id`. See [Authentication and multi-tenant headers](#authentication-and-multi-tenant-headers). |
| — | `PROMETHEUS_HEADERS` | unset | JSON object of extra headers whose value is secret (from a Secret via `prometheus.headersKey`); merged over `prometheusHeaders`. |
| — | `PROMETHEUS_BEARER_TOKEN` | unset | Bearer token (from a Secret via `prometheus.bearerTokenKey`). Exclusive with basic auth. |
| — | `PROMETHEUS_BASIC_AUTH_USERNAME` / `_PASSWORD` | unset | Basic auth (from a Secret via `prometheus.basicAuth*Key`). |
| `prometheusSanityQuery` | `PROMETHEUS_SANITY_QUERY` | `count(container_memory_working_set_bytes)` | Must return at least one series before a sync runs, else the sync aborts (empty-tenant guard). `""` disables. |
| `scrapeInterval` | `PROMETHEUS_SCRAPE_INTERVAL` | `""` | cAdvisor scrape interval (5s-2m, e.g. `10s`). Set = detection skipped, no warning; empty = detect. See [Scrape interval](#scrape-interval). |
| `resourceSource` | `RESOURCE_SOURCE` | `prometheus` | Resource source. Only `prometheus` is supported. |

### Query parameters

| Config key | Env var (deprecated) | Default | Description |
|---|---|---|---|
| `cpuGoal` | `CPU_GOAL` | `""` | `savings`, `balanced` or `reliability` — sets the CPU request percentile and `cpuRequestMargin`. See [Goal presets](#goal-presets) |
| `memGoal` | `MEM_GOAL` | `""` | Same for memory |
| `cpuPercentile` | `CPU_PERCENTILE` | `""` (→ `0.90`) | Percentile for CPU request estimation (`0.0`–`1.0`). Empty = the goal's value, else `0.90`; an explicit value wins over the goal |
| `memPercentile` | `MEM_PERCENTILE` | `""` (→ `0.90`) | Percentile for memory request estimation; same rules |
| `cpuRequestWindow` | `CPU_REQUEST_WINDOW` | `3d` | Lookback window for CPU request percentile query |
| `memRequestWindow` | `MEM_REQUEST_WINDOW` | `8d` | Lookback window for memory request percentile query |
| `cpuLimitWindow` | `CPU_LIMIT_WINDOW` | `7d` | Lookback window for CPU limit max query |
| `memLimitWindow` | `MEM_LIMIT_WINDOW` | `7d` | Lookback window for memory limit max query |

### Margins

All margins are fractions (e.g. `0.20` = +20%). Per-type margins fall back to
`marginFraction` when unset.

| Config key | Env var (deprecated) | Default | Description |
|---|---|---|---|
| `marginFraction` | `MARGIN_FRACTION` | `0.00` | Global fallback margin for all types |
| `cpuRequestMargin` | `CPU_REQUEST_MARGIN` | unset | Margin added on top of CPU request raw value |
| `memRequestMargin` | `MEM_REQUEST_MARGIN` | unset | Margin added on top of memory request raw value |
| `cpuLimitMargin` | `CPU_LIMIT_MARGIN` | unset | Margin added on top of CPU limit raw value |
| `memLimitMargin` | `MEM_LIMIT_MARGIN` | unset | Margin added on top of memory limit raw value |

### Bounds

`0` disables the bound.

| Config key | Env var (deprecated) | Default | Description |
|---|---|---|---|
| `minCpuRequestM` | `MIN_CPU_REQUEST_M` | `0` | Minimum CPU request in millicores |
| `minMemoryRequestMi` | `MIN_MEMORY_REQUEST_MI` | `0` | Minimum memory request in MiB |
| `maxCpuRequestM` | `MAX_CPU_REQUEST_M` | `0` | Maximum CPU request in millicores |
| `maxMemoryRequestMi` | `MAX_MEMORY_REQUEST_MI` | `0` | Maximum memory request in MiB |
| `maxCpuLimitM` | `MAX_CPU_LIMIT_M` | `0` | Maximum CPU limit in millicores |
| `maxMemoryLimitMi` | `MAX_MEMORY_LIMIT_MI` | `0` | Maximum memory limit in MiB |
| `minCpuLimitM` | `MIN_CPU_LIMIT_M` | `0` | Global minimum CPU limit in millicores |
| `minMemoryLimitMi` | `MIN_MEMORY_LIMIT_MI` | `0` | Global minimum memory limit in MiB |

### Fallback multipliers (no Prometheus data)

| Config key | Env var (deprecated) | Default | Description |
|---|---|---|---|
| `cpuLimitMultiplier` | `CPU_LIMIT_MULTIPLIER` | `4` | CPU limit = CPU request × N when no Prometheus data |
| `memoryLimitMultiplier` | `MEMORY_LIMIT_MULTIPLIER` | `3` | Memory limit = memory request × N when no Prometheus data |

### OOM-aware

Slow-path scans `pod.status.containerStatuses[*].lastState.terminated.reason == "OOMKilled"` at sync time and bumps memory limits on opted-in workloads. Fully covered below in [OOM-aware bumps](#oom-aware-bumps).

| Config key | Env var | Default | Description |
|---|---|---|---|
| `oomDetectionEnabled` | `OOM_DETECTION_ENABLED` | `true` | Enable OOM scan + bump. Set false to disable detection entirely. Per-workload override via annotation. |
| `oomBumpFactor` | `OOM_BUMP_FACTOR` | `1.5` | New limit = `pod.spec.limits.memory × bumpFactor`. Clamped to `≥ 1.0` at load with warning (operator footgun guard). |
| `oomFloorEnabled` | `OOM_FLOOR_ENABLED` | `true` | Make bumps **sticky** via `oom-floor.<container>` annotation on the CR. False = one-shot help; the limit goes up this sync but no floor recorded. Per-workload override. |

The companion **`kube-resource-updater.oomFloorReset`** annotation (no helm default — explicit opt-in only) clears all OOM state for the next sync. See [Annotations reference](#annotations-reference).

### Memory safety

Opt-in; every default leaves behaviour as it was. Details in [Memory safety](#memory-safety).

| Config key | Env var | Default | Description |
|---|---|---|---|
| `memPeakWindow` | `MEM_PEAK_WINDOW` | `""` (off) | Long window (e.g. `30d`). The emitted memory **limit** is never below `max_over_time(working_set[window]) x (1 + memPeakMargin)`. Per-workload override. |
| `memPeakMargin` | `MEM_PEAK_MARGIN` | `0.10` | Headroom over that peak (`0`-`5`). Per-workload override. |
| `memNearMissPercent` | `MEM_NEAR_MISS_PERCENT` | `0` (off) | Memory that reached this percent (`1`-`100`) of the memory limit the pods ran with, inside `memRequestWindow`, is a soft OOM: the OOM bump, no crash needed. Use a value above `100 / (1 + memLimitMargin)` (90.9% at the default margin): a limit this tool sized itself sits there (startup warning otherwise); set `maxMemoryLimitMi` too (warning otherwise). Per-workload override. |
| `memNearMissSignal` | `MEM_NEAR_MISS_SIGNAL` | `rss` | `rss` (`container_memory_rss`) or `working_set`. Page cache is in the working set and reclaimable, so a cache-heavy container reads near its limit without being at risk. Per-workload override. |
| `oomFloorDecayDays` | `OOM_FLOOR_DECAY_DAYS` | `0` (never) | Days without an OOM or near-miss before the sticky `oom-floor` may step down. Per-workload override. |
| `oomFloorDecayStepPercent` | `OOM_FLOOR_DECAY_STEP_PERCENT` | `10` | Largest step a floor takes down per step (`1`-`100`); also the step of `cpuThrottleFloorDecayDays`. Per-workload override. |
| `oomFloorDecayStepIntervalHours` | `OOM_FLOOR_DECAY_STEP_INTERVAL_HOURS` | `24` | After the delay a floor steps at most once per this many hours, whatever the CronJob schedule (`0` = every sync); also for `cpuThrottleFloorDecayDays`. Per-workload override. |
| `safetyQueryBudgetSeconds` | `SAFETY_QUERY_BUDGET_SECONDS` | `600` | Time budget of the whole safety-query phase of a sync (`0` = none). Global only. See [cost](#optional-safety-queries). |

### Throttle-aware CPU

Opt-in. Details in [Throttle-aware CPU](#throttle-aware-cpu).

| Config key | Env var | Default | Description |
|---|---|---|---|
| `cpuThrottleThresholdPercent` | `CPU_THROTTLE_THRESHOLD_PERCENT` | `0` (off) | p95 of the throttled share of CFS periods, over `cpuLimitWindow`, above which the CPU limit is raised. Per-workload override. |
| `cpuThrottleBumpFactor` | `CPU_THROTTLE_BUMP_FACTOR` | `1.25` | New limit = the limit the pods run with x this (`1`-`10`), recorded as the sticky `throttle-floor.<container>`. Per-workload override. |
| `cpuThrottleMaxBumps` | `CPU_THROTTLE_MAX_BUMPS` | `3` | Bumps in a row, without the throttling clearing, before bumping stops and the container is flagged `throttle-investigation-required` (`1`-`20`). Set `maxCpuLimitM` too (startup warning otherwise). Per-workload override. |
| `cpuThrottleFloorDecayDays` | `CPU_THROTTLE_FLOOR_DECAY_DAYS` | `0` (never) | Days without a throttle bump before the throttle floor may step down (same step percent, same 2x / 4x / 8x backoff as the OOM floor). Per-workload override. |

### Sample-quality gates

Held workloads keep the values already committed to their `ResourceOverride`; the CR is never removed. Fully covered below in [Sample-quality gates](#sample-quality-gates).

| Config key | Env var | Default | Description |
|---|---|---|---|
| `healthGateEnabled` | `HEALTH_GATE_ENABLED` | `true` | Hold the recommendation when the sample window is untrustworthy. Per-workload override via annotation. |
| `maxRestartsInWindow` | `MAX_RESTARTS_IN_WINDOW` | `3` | Restarts tolerated inside the widest request window before holding. `0` disables the gate. |
| `minSampleCoverage` | `MIN_SAMPLE_COVERAGE` | `0.25` | Fraction of the window's evaluation points that must carry data. `0` disables the gate. |

### Guardrails

| Config key | Env var | Default | Description |
|---|---|---|---|
| `maxChangePercent` | `MAX_CHANGE_PERCENT` | `0` | Each request/limit moves at most N% of its current value per sync. Baseline: the live CR; else the workload's pod-template value; else no clamp. OOM-driven memory growth (fresh bump or sticky floor) is exempt upward but still respects `maxMemoryLimitMi`; the max bounds win over the cap's lower edge. A capped change logs `[max-change] <ns>/<workload>/<container>: change capped at N% of the current values (wanted req=… lim=… → capped req=… lim=…, current req=… lim=…)`: the arrow goes from what the sync wanted to what it will write, and `current` is the baseline. Per-workload override. |
| `cooldownHours` | `COOLDOWN_HOURS` | `0` | A workload whose CR `last-changed` is younger than N hours keeps its current values (Prometheus is not queried for it); a fresh OOM still bumps memory on top. In gitops mode `last-changed` is the render time, not the merge time. Per-workload override. |
| `emitCpuLimits` | `EMIT_CPU_LIMITS` | `true` | `false` never writes `limits.cpu` and drops one an existing CR carries on the next sync. The webhook replaces each patched container's `limits` with the CR's, so the pod ends up with no CPU limit (one from the workload spec is removed too) — keep `true` where a ResourceQuota requires `limits.cpu`. Per-workload override. |
| `minCpuChangeM` | `MIN_CPU_CHANGE_M` | `0` | CPU apply threshold in millicores. See [Apply thresholds](#apply-thresholds). Per-workload override. |
| `minCpuChangePercent` | `MIN_CPU_CHANGE_PERCENT` | `0` | CPU apply threshold in percent of max(live, new), 0–100. Per-workload override. |
| `minMemoryChangeMi` | `MIN_MEMORY_CHANGE_MI` | `0` | Memory apply threshold in MiB. Per-workload override. |
| `minMemoryChangePercent` | `MIN_MEMORY_CHANGE_PERCENT` | `0` | Memory apply threshold in percent of max(live, new), 0–100. Per-workload override. |
| `limitPolicy` | `LIMIT_POLICY` | `compute` | How limits are chosen: `compute` (Prometheus peak / multipliers), `raiseLimitsIfNeeded` (keep the pod's limit, raise it only when the request exceeds it), `keepLimits` (never emit a limit; clamp the request to the template limit). Per-workload override. See [Limit policy](#step-7--limit-policy). |
| `cpuLimitPolicy` / `memoryLimitPolicy` | `CPU_LIMIT_POLICY` / `MEMORY_LIMIT_POLICY` | unset | Per-resource policy; unset inherits `limitPolicy`. Per-workload override. |
| `limitRaiseRatio` | `LIMIT_RAISE_RATIO` | `1.0` | `raiseLimitsIfNeeded`: the raised limit is request × N (`1.0`–`10.0`). Per-workload override. |
| `cronjob.suspend` (chart) | — | `false` | Kill switch: suspends the sync CronJob; the webhook keeps applying existing CRs. |

#### Apply thresholds

A deadband against noisy MRs: a workload's `ResourceOverride` changes only
when, for at least one container, a CPU request or limit moves by at least
`minCpuChangeM` **and** `minCpuChangePercent`, or a memory request or limit
moves by at least `minMemoryChangeMi` **and** `minMemoryChangePercent`. Both
comparisons are inclusive (a move exactly at a threshold is written). The
percent is `|new − live| / max(new, live)`, so a move and its reverse are
judged alike (90m → 100m and 100m → 90m are both 10%); measuring against the
live value alone would let 100m → 110m (10%) pass while 110m → 100m (9.1%) is
held, so values could go up but not come back down. It is always at most 100%.
When no container passes, every container keeps its live values. One passing
container writes the whole workload, small moves of its siblings included.

- **Gate both resources.** A resource whose two thresholds are both `0` is
  **not gated**: any move of it, however small, writes the whole workload. So
  setting only the memory thresholds still lets CPU noise through (and the
  other way round). A startup WARNING names the ungated resource when only
  one of them is set at the helm level. To gate on only the unit or only the
  percent of a resource, set that one and leave the other `0`.
- **Off by default.** All four at `0` keeps the previous behaviour.
- **Valid values.** Each threshold is a finite number `>= 0`; the percents are
  at most `100` (the change percent never exceeds it, so a larger value would
  hold the workload forever). `nan` / `inf` or an out-of-range value fails
  startup in helm values / env, and is ignored with a warning in an
  annotation. Every other float setting rejects `nan` / `inf` the same way. A reasonable
  starting point: `10m` / `10%` and `64Mi` / `10%`.
- **Always written:** the first CR of a workload (no live CR), a container or
  a field added or removed (including `limits.cpu` dropped by
  `emitCpuLimits: false`), and OOM-driven memory growth: a fresh bump that
  took effect, or a sticky OOM floor above the live limit, **and** the memory
  actually written is above the live value after growOnly/shrinkOnly, the
  change cap and the bounds. A floor that cannot land (shrinkOnly, a freeze,
  a `maxMemoryLimitMi` at or below the live limit) does not exempt the
  workload, so its other containers stay under the deadband.
- **Hard invariants still win, the same way on both paths.** Kept values go
  through the sticky OOM floor, growOnly/shrinkOnly, the `max*` ceilings and
  the `min*` floors again, so a newly tightened bound applies even when the
  recommendation is held. The ceiling caps OOM growth (as it caps a fresh
  bump), and the wanted value is compared after the same bounds, so two syncs
  in a row produce the same CR.
- **vs the limit policy.** The wanted value is compared after the limit policy
  and in the form the CR carries it: a limit the policy only passes through from
  the pod template is not in the live CR, so it is not a change, and a kept
  value goes through the same policy before it is held (steps 5-5b of the
  [operation order](#step-6--grow-only--shrink-only-modes)).
- **vs `maxChangePercent`.** The thresholds are a minimum move, the cap is a
  maximum one. The threshold compares the value the sync *wants* (before the
  cap) with the live CR, so a cap smaller than the threshold (e.g.
  `maxChangePercent: 5` with `minCpuChangePercent: 10`) still converges in
  capped steps instead of holding forever; once the wanted value is within
  the threshold of the live one, the workload stays put.
- **vs `cooldownHours`.** A workload in cooldown already keeps its live
  values, so it has no non-OOM change for the thresholds to judge; an OOM bump
  in cooldown is written. A held workload is not "changed", so it does not
  refresh `last-changed` or restart the cooldown.

### HPA-aware

See [HPA-aware rightsizing](#hpa-aware-rightsizing) for semantics: `hpaMode` (`HPA_MODE`, `adjust`), `hpaTargetMin` / `hpaTargetMax` (`50` / `90`), `hpaSkipScaledResources` (`false`), `hpaScalePointHeadroom` (`0.2`) — all per-workload overridable — and the cluster-wide `hpaAdapters` (`HPA_ADAPTERS`, empty).

### Other

| Config key | Env var (deprecated) | Default | Description |
|---|---|---|---|
| `growOnly` | `GROW_ONLY` | `false` | Global grow-only mode (see Step 6) |
| `shrinkOnly` | `SHRINK_ONLY` | `false` | Global shrink-only mode (see Step 6) |
| `roundValues` | `ROUND_VALUES` | `false` | Round computed values up to nearest order-of-magnitude step |
| `logLevel` | `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `logFormat` | `LOG_FORMAT` | `text` | `text` for human-readable, `json` for structured (Loki-compatible) |

---

## OOM-aware bumps

Workloads that OOM at limit `X` will OOM again at `X` after restart if the recommendation stays at `X`. The Prometheus history is **capped at `X`** (kubelet kills before the working_set can grow past the limit), so a percentile-based recommendation never escapes — the loop is structural, not statistical.

The slow-path OOM-aware path breaks the loop by reading pod status directly at sync time and stamping a per-container **floor** annotation that subsequent syncs respect.

### Detection

`cmd_sync` lists pods in every opted-in namespace and scans `containerStatuses[*].lastState.terminated.reason == "OOMKilled"`. For every match, it produces an `OomEvent`:

```python
OomEvent(
    namespace="<ns>",
    workload_name="<deployment-or-statefulset>",  # ownerReferences chain
    container="<container-name>",
    finished_at="2026-05-09T18:05:11Z",            # RFC3339Z, dedupe key
    trap_limit_bytes=104857600,                    # the limit kernel killed at
)
```

Workload identity follows `ownerReferences`: a pod from a `ReplicaSet` strips the pod-template-hash to recover the `Deployment` name; `StatefulSet` / `DaemonSet` owners are used directly. Pods with no recognized owner are skipped silently.

### Bump

When a fresh OOM is detected (`finished_at > prior_last_event[c]`), `_build_containers_payload` applies:

```
bump_target = trap_limit_bytes × oomBumpFactor
new_limit   = max(prom_recommendation, bump_target)
new_limit   = min(new_limit, max_memory_limit_mi × MiB)   # if maxMemoryLimitMi > 0
```

The request scales proportionally so `lim / req` stays at `memoryLimitMultiplier` (typically 3×). `_enforce_floors` runs once before and once after the bump.

### Per-container annotations stamped on the CR

| Key | Format | Meaning |
|---|---|---|
| `kube-resource-updater.io/oom-floor.<container>` | quantity (e.g. `760Mi`) | Sticky minimum. Every subsequent sync clamps memory request/limit UP to this value. Only written when `oomFloorEnabled` resolves true. |
| `kube-resource-updater.io/oom-last-event.<container>` | RFC3339Z | Durable dedupe — the bump fires only when a more-recent OOM `finishedAt` is observed. |
| `kube-resource-updater.io/oom-boost-history.<container>` | multi-line, FIFO 10 | Audit trail. Each line: `<RFC3339Z> <from>→<to> (×<factor>)`, `<from>` being the limit the container ran with when it was killed. Older entries roll off. |

### Convergence example

Pod with `limits.memory: 16Mi` allocating 600 MiB, `min_memory_request_mi: 100Mi`, `oomBumpFactor: 1.5`:

```
Sync 1   trap=16Mi   bump=24Mi   limit=100Mi   (covered by floor; logged as [oom-noop])
Sync 2   trap=100Mi  bump=150Mi  limit=150Mi   floor=150Mi
Sync 3   trap=150Mi  bump=225Mi  limit=225Mi   floor=225Mi
Sync 4   trap=225Mi  bump=338Mi  limit=338Mi   floor=338Mi
Sync 5   trap=338Mi  bump=507Mi  limit=507Mi   floor=507Mi
Sync 6   trap=507Mi  bump=760Mi  limit=760Mi   floor=760Mi   ← converged, no further OOM
```

End-to-end latency per iteration: `cronjob.schedule + MR merge + ArgoCD sync + autoRollout`. Default 6h cron → days to converge with manual merge. Operators on OOM-heavy clusters set `cronjob.schedule: "*/10 * * * *"` and configure GitLab auto-merge (or set `createMr: false` to push direct).

### No-Prom + fresh OOM (newly-deployed workloads)

A brand-new workload has no Prometheus history. Without special handling, `_build_container_resources` returns empty for that container and the sync skips it — the CR is never written, the workload OOMs forever waiting for Prometheus data.

The slow-path detects this case and **synthesizes** a minimal `requests/limits` from the OOM trap + floors:

```
mem_req = max(min_memory_request_mi × MiB, 1)
mem_lim = max(trap_limit_bytes, mem_req)        # holds lim ≥ req invariant
```

Then the bump path runs normally — the workload escapes the OOM loop on the first sync that detects an event.

### Operator controls

- **`kube-resource-updater.oomDetectionEnabled: "false"`** — turn off OOM scanning for one workload that does its own memory management.
- **`kube-resource-updater.oomFloorEnabled: "false"`** — keep detection on, but make bumps one-shot. Useful when Prometheus is the long-term source of truth and a sticky floor would block sizing-down after a code optimization.
- **`kube-resource-updater.oomFloorReset: "true"`** — clear accumulated floor state once (e.g. after the workload was optimized). The tool does NOT auto-remove this annotation; the operator deletes it manually after confirming the reset took effect, otherwise every sync re-resets and blocks future bumps from accumulating.

---

## Memory safety

The failure this section answers: a workload stabilises, the 7-day limit window forgets a peak
(a monthly job, a quarterly report), the limit shrinks back, and the next peak is an OOM. The
sticky OOM floor only protects what has already OOMed. Three opt-in features, all off by default,
close the gap. Every key has a per-namespace / per-workload override, like the rest of the
configuration.

### Long peak window (`memPeakWindow`)

With `memPeakWindow: 30d` the **memory limit** a sync emits is never below

```
bound = ceil_Mi( max_over_time(working_set[memPeakWindow]) x (1 + memPeakMargin) )     # margin default 0.10
```

The request is not touched (this is a limit floor, not an OOM floor, which scales the request).
It is read on every sync and needs no annotation; it ends when the peak ages out of the window.

- **Coverage.** The query is a subquery at the scrape interval x 20 (5m at a 15s scrape), a
  coarser step than the 7-day limit query because the window is long. A window longer than the
  Prometheus retention returns what exists; the decision record carries `samples`, `expected` and
  `coverage` (the share of the window's steps that had data). Never a failure: no data means no floor.
- **Ceilings win.** `maxMemoryLimitMi` caps it (the bound is clipped to it), exactly as it caps an
  OOM bump. `shrinkOnly` is absolute, as for an OOM bump.
- **Only a computed limit.** Under `keepLimits` / `raiseLimitsIfNeeded` for memory the limit is the
  pod's own, and the stage reports not applicable.
- **Safety increase.** The floor is put back after `maxChangePercent` (the cap never takes the
  limit below it), and a raise it causes is never held by the [apply thresholds](#apply-thresholds);
  the hold path applies it to the kept live values.

### Near-miss (`memNearMissPercent`)

Memory that reached `memNearMissPercent` of the **memory limit the pods ran with**, inside
`memRequestWindow`, is treated as a soft OOM: the same bump (`oomBumpFactor` x the limit in force
when it happened), the same sticky `oom-floor`, the same history (the entry ends in `near-miss`),
the same runaway-bump cap, with no crash. It takes the OOM path in every respect: gated by
`oomDetectionEnabled` (global and per workload) and `oomFloorEnabled`, taken back by `shrinkOnly`,
capped by `maxMemoryLimitMi`, exempt from `maxChangePercent` and the apply thresholds upward.

- **RSS, by default.** The ratio is `container_memory_rss / limit` (`memNearMissSignal: rss`). The
  working set also holds page cache, which the kernel reclaims before it kills anything: a
  cache-heavy container (a file server, a database) reads 90%+ of its limit in normal operation and
  would ratchet its own floor by `oomBumpFactor` each time its pods rolled to a bump, with no OOM
  in sight. `memNearMissSignal: working_set` restores that measure for workloads where the cache
  is not an issue.
- **The ratio is per step.** `memory / limit` is evaluated at each step against the limit the
  pod ran with *at that step* (`kube_pod_container_resource_limits`, else cAdvisor's
  `container_spec_memory_limit_bytes`), so a limit raised since does not make an old peak look
  smaller. One of the two series has to exist; otherwise the result is `no_signal` and nothing
  happens. (The pod template or the CR are not used for the limit: after a bump the CR runs ahead
  of the pods until they roll, and a bump computed from it would compound.)
- **Dedupe.** The near-miss time (the last step at or above the threshold) is written to
  `oom-last-event.<container>`; it bumps only when newer than that. A kill and the near-miss that
  led to it are one event (within ten minutes, or before it): the later of the two times is stamped
  and the kill takes precedence. A kill that was already handled never hides a newer near-miss, and
  a near-miss hours after a fresh kill is its own event, bumped on the next sync. A near-miss the
  sticky floor already covers (the same one seen again before the pods rolled to the new limit) is
  logged `[oom-noop]` and adds no history line.
- **After a reset or a recreation.** `oomFloorReset` stamps `oom-reset-at` on the CR (one key,
  carried forward); a near-miss (and throttle evidence) from before it is the history the operator
  just discarded and is ignored, although the 8-day window still holds it. A CR with no record of the
  container (recreated without annotations) ignores a near-miss older than its own
  `creationTimestamp`. The first sync of a workload (no CR yet) acts on what the window shows.
- **Pick a threshold above `100 / (1 + memLimitMargin)`.** The tool sizes the limit at the 7-day
  peak plus the margin, so a limit it sized itself sits at 90.9% of that peak by default; a
  threshold at or under that makes every workload a near-miss once. A startup warning says so.
- **Cost.** The ratio is a subquery over `memRequestWindow` at a step of the scrape interval x 4
  (a maximum compared with 90%+ hardly changes on a coarser grid). The time and limit queries run
  only when the ratio reaches the threshold. See [the cost table](#optional-safety-queries).
- **Set `maxMemoryLimitMi`.** With it at 0 nothing bounds the bump but the runaway-bump cap (five
  bumps, then `oom-investigation-required`); a startup warning says so.

### Floor decay (`oomFloorDecayDays`)

The sticky `oom-floor` is permanent by default. With `oomFloorDecayDays: 14` it may step down by
`oomFloorDecayStepPercent` (default 10) once `oomFloorDecayDays x backoff` days have passed since its
last OOM or near-miss (the `oom-last-event.<container>` time); each step is rounded up to a whole
Mi. **The decay is time-based, not per sync:** after the delay a floor steps at most once per
`oomFloorDecayStepIntervalHours` (default 24), measured from the `oom-floor-decayed-at.<container>`
stamp, so a 6-hour CronJob decays one step per day and the schedule does not change how fast a
floor falls (`0` = every sync).

- **Never below** the long peak bound (`memPeakWindow`) nor the value this sync computed. A step
  that would reach the higher of the two **removes** the floor: from there it is redundant, and
  the emitted limit does not change.
- **Backoff.** A new OOM or near-miss that raises the floor doubles the delay: the annotation
  `oom-decay-backoff.<container>` holds the multiplier 2, 4, 8 and stays at 8 (the cap). It is
  written only while the decay is enabled and is not reset by a removal, so a workload that keeps
  coming back waits longer each time. `oomFloorReset` clears it.
- **Only on a fresh recommendation and a computed limit.** No decay in the sync of a new event,
  while the values come from a cooldown, a sample-quality hold or a cold start, with no event time
  on the CR, or under a `keepLimits` / `raiseLimitsIfNeeded` memory policy (there the floor *is*
  the kept limit and its request follows it).
- **Never while flagged.** A container carrying `oom-investigation-required` (or, for the CPU floor,
  `throttle-investigation-required`) keeps its floor: it is the evidence the operator was asked to
  look at.
- Logged as `[floor-decay]`; the `oom_floor_decay` stage of the decision record says `waiting`
  (with the age and the delay), `stepped`, `removed`, `no_event_time`, or not applicable.

Annotations (per container, `kube-resource-updater.io/` prefix):

| Key | Format | Written when |
|---|---|---|
| `oom-floor.<container>` | quantity | as before; a near-miss bump records it too; the decay lowers or removes it |
| `oom-last-event.<container>` | RFC3339Z | as before; a near-miss records its own time |
| `oom-boost-history.<container>` | lines | as before; near-miss entries end in `near-miss` |
| `oom-decay-backoff.<container>` | `2`, `4` or `8` | an event raised the floor while `oomFloorDecayDays > 0` |
| `oom-floor-decayed-at.<container>` | RFC3339Z | the floor stepped down (removed with the floor) |
| `oom-reset-at` | RFC3339Z, one per CR | `oomFloorReset` cleared the state; carried forward |

**Annotation key length.** An annotation key's name is at most 63 characters, and
`throttle-investigation-required.` alone is 32. Every per-container key is built by one function:
when the container name does not fit after the prefix it is cut and followed by `-` and 8 hex digits of
its SHA-1; a name that fits is used as is, which is the historical key, so existing CRs read back
unchanged (the reader resolves both forms by the CR's container names).

---

## Throttle-aware CPU

A CPU limit is a hard quota: a container that wants more than its limit is throttled, not killed,
and the latency shows it long before anything fails. With `cpuThrottleThresholdPercent: 10` the
sync raises a CPU limit that keeps throttling. Off by default.

**Signal.** The throttled share of CFS periods,
`rate(container_cpu_cfs_throttled_periods_total[5m]) / rate(container_cpu_cfs_periods_total[5m])`,
largest across the workload's pods, sampled every 5 minutes over `cpuLimitWindow` (default 7d). The
decision uses its **p95 over that window**, compared to the threshold. Why p95 and not "the
fraction of time above the threshold": the two are one test (p95 above T means more than 5% of the
time above T), but p95 is in the unit an operator reasons in ("throttled 14% of periods"), takes one
knob and is read straight off the decision record. A short burst (under 5% of the window, about 8
hours of 7 days) does not move it, which keeps a bursty batch workload from being bumped. Two
guards against noise: steps where the container ran in under 0.1 CFS periods per second (about 1%
of the time) are dropped (one throttled period out of three would read 33%), and fewer than 12
usable steps (an hour) is `insufficient_samples`, not a signal.

**Usage must back it up.** Throttling a container that uses well under its limit is a burst against
the 100ms period, not a lack of quota: a bigger limit does not cure it. A bump therefore also needs
the p95 of the container's CPU usage over the same steps to be at least 80% of the limit the pods
run with (`usage_ratio` in the decision record); otherwise the result is `low_usage` and nothing is
recorded.

**Bump.** `new_limit = ceil(running_limit x cpuThrottleBumpFactor)` (default 1.25), where
`running_limit` is the CPU limit the pods run with (`kube_pod_container_resource_limits`, else
cAdvisor's `container_spec_cpu_quota / container_spec_cpu_period`), not the limit in the CR, so a
bump the pods have not rolled to yet is not compounded. The result is clipped to `maxCpuLimitM` and
recorded as the sticky `throttle-floor.<container>` (`1250m`), with `throttle-last-event.<container>`
(RFC3339Z, the decay clock). Later syncs never emit a CPU limit below the floor. A bump is recorded
only when it raised the limit this sync computes: a computed limit already at the target is `covered`.

**A bounded ratchet.** Each bump is counted in `throttle-bumps.<container>`; a sync in which the
container no longer throttles under its limit clears the count. After `cpuThrottleMaxBumps` (default
3) bumps in a row with the throttling still there, the sync stops: the limit stays where it is, the
container is flagged `throttle-investigation-required.<container>` (a WARNING `[cpu-throttle-capped]`,
result `capped`), and the flag is cleared by `oomFloorReset`. A limit that three bumps of 25% did not
cure is not the problem (a runaway loop, a quota the workload cannot satisfy). Without
`maxCpuLimitM` nothing else bounds it, so a startup warning asks for one.

**No re-bump on stale evidence.** With a floor in the CR, only the steps at which the pod's limit
was at or above it count. Throttling seen under a lower limit has been acted on; counting it again
would raise the limit every sync until the new limit rolled out and the window forgot the old
samples. A floor of 1250m therefore asks "does it still throttle with 1250m or more?".

**Not applicable** (the stage says why, nothing is queried, no floor is written) when no CPU limit
is emitted: `emitCpuLimits: false`, a `cpuLimitPolicy` / `limitPolicy` other than `compute` (the
limit is then the pod's own), or a container without a CPU limit. An existing `throttle-floor`
stays in the CR and applies again once the limit is emitted.

**Decay.** `cpuThrottleFloorDecayDays` (default 0 = never) works like the OOM floor decay: after
that many days (times the `throttle-decay-backoff.<container>` multiplier 2, 4, 8, which a bump
doubles) without a bump it steps down by `oomFloorDecayStepPercent` per sync, never below the CPU
limit this sync computed, and is removed (with its `throttle-last-event`) when a step reaches it.

**Guardrails.**
- `maxChangePercent`: the cap never takes the limit below the floor, and the bump is not cut by
  it. Decision: a throttle bump is exempt upward, like an OOM bump, because a container that is
  throttled now cannot wait several syncs.
- Apply thresholds: a bump or floor that raises the emitted CPU limit above the live one is never
  held (`apply_threshold` reason `<container>: throttle-driven`); the hold path applies the floor
  to the kept live values.
- `shrinkOnly` takes the bump back: no floor is recorded, `[cpu-throttle-suppressed]` is logged
  and the next sync tries again. `growOnly` is no conflict.
- `oomFloorReset` clears the throttle annotations too (and restarts the evidence window at the
  reset); so does deleting them.

| Key | Format | Written when |
|---|---|---|
| `throttle-floor.<container>` | millicores, e.g. `1250m` | a bump took effect |
| `throttle-last-event.<container>` | RFC3339Z | a bump took effect |
| `throttle-decay-backoff.<container>` | `2`, `4` or `8` | a bump took effect while `cpuThrottleFloorDecayDays > 0` |
| `throttle-bumps.<container>` | count | a bump took effect; removed when the throttling clears |
| `throttle-investigation-required.<container>` | `true` | `cpuThrottleMaxBumps` bumps did not clear it |
| `throttle-floor-decayed-at.<container>` | RFC3339Z | the throttle floor stepped down |

---

## Sample-quality gates

A percentile over a Prometheus window is only a recommendation when the samples in that window describe the workload doing its job. Two situations produce samples that describe something else:

1. **The source pods were crash-looping.** What lands in the window is a series of failed startups — a burst of CPU while the process boots, then nothing, repeated. The percentile of that is not steady-state usage, and a request sized from it is far too small for the workload once it starts working.
2. **There were barely any samples.** A workload deployed an hour before the sync, a Prometheus outage, retention shorter than the configured window. The percentile is computed; it just isn't backed by anything.

Case 1 is self-sustaining. The admission webhook re-applies the stored CR values on every restart and never recomputes, so an undersized CR keeps the workload restarting, which keeps the samples bad. Nothing in the loop corrects it.

### What the gates measure

Both signals come from Prometheus, over the same window that feeds the percentile:

| Gate | Query | Held when |
|---|---|---|
| Crash-loop | `max(increase(kube_pod_container_status_restarts_total{...}[window]))` over the **widest** request window | result > `maxRestartsInWindow` |
| Data sufficiency | `count_over_time(...)` mirroring `query_cpu_request_m` / `query_mem_request_bytes` — same series, same subquery step | `samples / expected < minSampleCoverage` |

The crash-loop gate deliberately does **not** read the live pod API's `restartCount`. That number is cumulative over the container's lifetime, so a workload that crash-looped a month ago and has been stable since would read as unhealthy forever; and it disappears with the pod, so a crash-looping replica that was already replaced leaves no trace even though its samples are still in the window.

The coverage query mirrors the request query's subquery step (`[window:1m]` for CPU, `[window:5m]` for memory) because the number is only meaningful as "how many of the points that fed the percentile actually existed".

### What happens when a gate trips

The workload keeps flowing through the write-back layer and emits the values **already committed to its `ResourceOverride`**. It is not skipped: skipping would remove the workload from `entries`, the CR file rebuild would drop its doc, ArgoCD would prune the CR, the admission webhook would stop patching, and the workload's pods would silently fall back to whatever `resources:` is in the Deployment spec. Preserving the CR unchanged is the only outcome that keeps the workload sized while the tool declines to re-size it.

A container with **no** committed CR yet is omitted instead — there is nothing to preserve and nothing to prune, and emitting the values the tool just decided not to trust is exactly how the failure starts.

OOM bumps still apply to a held container. An OOM bump is driven by the trap limit read from the pod spec at kill time, not by Prometheus, so it stays trustworthy for a crash-looping workload and must not be gated away.

Every hold is logged at WARNING as `[health-hold]` with the reason and the preserved values, and listed in a **Held back** table in the MR description so a reviewer can tell "nothing changed because usage is stable" apart from "nothing changed because the tool refused to trust the data".

### Missing signals

`kube_pod_container_status_restarts_total` comes from kube-state-metrics. When it has no data for a container (no kube-state-metrics, or the query failed) the crash-loop gate **fails closed**: it cannot tell a crash loop from a healthy pod, so the container is held with reason `no-restart-signal` — committed values kept, or the container omitted when it has no CR yet — and one summary WARNING per sync names the metric. Clusters that do not run kube-state-metrics opt out explicitly with `maxRestartsInWindow: 0` (or `healthGateEnabled: false`).

The coverage gate fails open: a container with no series at all also produces no request/limit values, and the existing "no Prometheus data" path already skips it.

### Operator controls

- **`kube-resource-updater.healthGateEnabled: "false"`** — size the workload from the current window regardless. Use it for a workload whose restarts are expected and unrelated to its sizing (a job runner that exits non-zero by design), where the gate would otherwise freeze the recommendation indefinitely.
- **`kube-resource-updater.maxRestartsInWindow`** — raise for workloads that restart routinely; `"0"` turns the crash-loop gate off for that workload only.
- **`kube-resource-updater.minSampleCoverage`** — raise to demand more history before trusting a percentile; `"0"` turns the coverage gate off.

---

## HPA-aware rightsizing

A HorizontalPodAutoscaler (autoscaling/v2) with a `Utilization` target scales on a **percentage of the pod's request**: the scale point is `request x target%`. Lowering a request without adjusting the target moves that point down and the workload scales out earlier, so the rightsizing costs replicas instead of saving resources. The sync therefore reads the autoscalers that target each workload and keeps the scale point where it was.

**Off by default.** `config.hpaMode` is `ignore`: an upgrade changes no request and renders no autoscaler RBAC. To turn it on set `config.hpaMode: adjust` (or `preserve`), or keep `ignore` and set `rbac.autoscalerRead: true` so the `kube-resource-updater.hpaMode` annotation can opt namespaces or workloads in (a workload opted in without that read access is treated as unknown, below).

### What is read

| Source | Notes |
|---|---|
| `autoscaling/v2` `HorizontalPodAutoscaler` | Always. `Resource` and `ContainerResource` metrics on `cpu` / `memory`. |
| Optional scaler adapters (`config.hpaAdapters`) | Scalers that generate an HPA from their own object; the target must be adjusted on that object. None enabled by default; one whose CRD is absent is skipped (info log), one RBAC does not allow is skipped (warning). Known id: `keda` (keda.sh `ScaledObject` cpu / memory triggers). Other scalers plug in as another `ScalerAdapter` in [`src/hpa_adapters.py`](../src/hpa_adapters.py). |

Per metric: `Utilization` is adjusted. `AverageValue` is absolute — no adjustment needed. External / pods / object metrics are ignored for target adjustment; the workload is still rightsized. An HPA that another controller generates (an owner reference) cannot hold a patched target; without its adapter enabled it is flagged in the log, not silently sized around. Two autoscalers on one workload: warned, nothing adjusted.

Utilization is computed on the **sum of the pod's container requests** (or on one container for `ContainerResource` / container-scoped triggers), so the math runs on that sum: the baseline includes containers the tool does not manage (`skipContainers`, containers with no Prometheus data), and a clamp is spread over the managed containers in proportion.

### The math

```
new_target = round(anchor / new_request)          # anchor = request x target when first seen
```

which for a fresh anchor is `round(current_request x current_target / new_request)`.

*current_request* = what a running pod has today (see [Which pod is measured](#which-pod-is-measured)); `current_request x current_target` is the **anchor** (below), not a value re-derived each sync. Bounds `hpaTargetMin` / `hpaTargetMax` (default 50 / 90) are widened to include the target in effect, so a target you already run outside them is never pulled in by a recalculation.

| `hpaMode` | Behaviour |
|---|---|
| `adjust` | Move the target so the scale point stays. If the needed target is **out of bounds**: set it to the nearest bound and accept the lower scale point **only while `request x bounded_target >= observed usage x (1 + hpaScalePointHeadroom)`** (usage: see [Headroom signal](#headroom-signal); margin not applied) **and, for cpu, `request x bounded_target >=` the [burst peak](#burst-peak)**; otherwise raise the request just enough, which may go above the current request, up to the request that restores the anchored scale point at the bound (beyond it the target would leave the bound and the scale point stay the anchored one) and within `maxChangePercent`. A workload idling at 1-4% of a 90% HPA therefore keeps its 90% target untouched and gets a request just large enough for the headroom. Unknown usage (of any container the metric is computed over): the resource is **held**, not accepted unchecked. |
| `preserve` | Never move the scale point: clamp the request so the needed target stays in bounds. The cost: with a 90% target and a `hpaTargetMax` of 90, a request can barely drop. OOM-driven memory growth is exempt from the upward clamp. |
| `preserveUnlessUnderProvisioned` | `preserve`, except a request **increase** is allowed when the HPA is saturated (`status.currentReplicas >= spec.maxReplicas`): the target is kept and the scale point rises. |
| `ignore` (**default**) | Size as if no autoscaler existed; no autoscaler is read, no `spec.hpa`, no RBAC rendered. |

`hpaSkipScaledResources: "true"` never rightsizes the resources an autoscaler scales on (both `Utilization` and `AverageValue`): their requests stay at what pods run with today, the other resource is sized normally.

#### Headroom signal

An HPA scales on the **average** utilization across the workload's pods at each instant, and it has to fit the whole workload's load into `minReplicas` pods to scale back in. A per-container percentile of the pod samples answers neither: with uneven load (one hot pod, the others near idle) it can sit well below the average the HPA sees, the headroom check passes, the request drops, and the HPA scales out because the average crosses the lowered scale point; and with the load spread over more replicas than `minReplicas`, it never shows that the scale point is too low for the HPA to return to `minReplicas`. With `hpaHeadroomLoadSignal` (default `true`) the **cpu** usage the headroom is checked against is the **workload load at minReplicas**: the request percentile over the request window of the usage **summed across the workload's pods**, divided by the autoscaler's `minReplicas` (the current replica count when it has none, else 1), summed over the containers the metric is computed over. The per-pod usage is a floor: when it is higher, it is used. **Memory always uses the per-pod usage**: a pod's working set (a heap, a cache, the runtime) does not shrink when the load is spread over more pods, so the summed working set over `minReplicas` would overstate it and pin memory requests at the ceiling. The PromQL, per container:

```promql
quantile_over_time(<cpuPercentile>,
  sum by(namespace)(
    max by(namespace, pod, container)(
      rate(container_cpu_usage_seconds_total{namespace="<ns>",container="<c>",pod=~"<pod regex>"}[1m])))
  [<cpuRequestWindow>:1m])
```

`<pod regex>` matches only the pod names the workload's controller generates, because the query sums across pods and a bare `<workload>-.*` prefix would add another workload sharing the prefix (`api` and `api-worker`, a CronJob `api-backup`) when the container names match:

| Workload kind | Pod regex |
|---|---|
| Deployment, Argo Rollout | `<name>-[a-z0-9]+-[a-z0-9]{5}` |
| StatefulSet | `<name>-[0-9]+` |
| DaemonSet, Job | `<name>-[a-z0-9]{5}` |
| CronJob | `<name>-[0-9]+-[a-z0-9]{5}` |
| other | `<name>-.*` |

`max by(namespace, pod, container)` keeps one series per pod: cAdvisor exports the old and the new container of a restarted pod side by side for a few minutes, and summing both would count that pod twice. The query runs only when the headroom rule applies (target out of bounds and the scale point dropping), and not when a container of the scope is held this sync (cooldown, health hold): the log then says the load was not queried. When it fails or returns nothing the check falls back to the per-pod usage and logs `the workload load ... could not be read`. The `[hpa]` line names the signal used (`workload load over minReplicas N`, `per-pod usage`) and the real request move: `raised A -> B`, or `held at A` / `raised A -> B, short of the C that keeps the scale point ...` with the reason (`capped by maxChangePercent`, `growOnly`, `shrinkOnly`, `kept by hpaRequestDeadbandPercent`, `capped by a request ceiling or limit`, or limited to the request that restores the anchored scale point). `hpaHeadroomLoadSignal: "false"` checks the per-pod cpu usage alone (the 0.5.0 behaviour).

A headroom raise is bounded like every other move of the step, also for the memory of a container with a fresh OOM or a sticky OOM floor: the OOM exemption from growOnly / shrinkOnly / `maxChangePercent` covers the OOM-driven value only, and a bounded raise never goes below the request the OOM handling settled on.

#### Burst peak

The headroom above checks a percentile (p90 by default), and a percentile hides short bursts: the lowered scale point can sit below a burst the workload really had, the HPA scales out on the next one, and only the following sync's [scale-out floor](#scale-out-floor) sees it. So when the headroom rule applies to a **cpu** metric (target out of bounds and the scale point dropping), with `hpaHeadroomLoadSignal` on and `hpaScaleOutFloorWindow` set, the sync also reads the highest value the HPA's own signal reached in that window: the peak of the per-step **average** across the pods the workload had at that step, summed over the containers the metric is computed over. The PromQL, per container (same selector and per-pod dedup as the load query):

```promql
max_over_time(
  avg by(namespace)(
    max by(namespace, pod, container)(
      rate(container_cpu_usage_seconds_total{namespace="<ns>",container="<c>",pod=~"<pod regex>"}[1m])))
  [<hpaScaleOutFloorWindow>:1m])
```

The request the rule keeps is then the larger of the percentile headroom's and `ceil(peak x 100 / bounded_target)`. No margin is added to the peak: the HPA's own tolerance (10% by default) is the margin. The ceiling is unchanged (never past the request that restores the anchored scale point at the bound), and the raise is bounded like every headroom raise (`maxChangePercent`, `shrinkOnly`, the request deadband). It covers HorizontalPodAutoscalers and adapter-generated autoscalers alike. The query runs only when the headroom rule applies, the usage is known and no container of the scope is held this sync; when it fails or returns nothing the sync logs `the peak of the workload's pods over the last <window> could not be read — only the percentile headroom was checked` and decides on the percentile alone. Memory is not checked. When the peak sets the request the `[hpa]` line says so, for example `the workload's pods averaged up to 410m in the last 7d, more than the 20% headroom above usage 200m (workload load over minReplicas 2) covers — request raised 300m -> 456m so the scale point is not below that peak`; the decision record's `hpa` stage carries `peak` and `peak_request` for the metric. `hpaScaleOutFloorWindow: "0"` (or `"off"`) or `hpaHeadroomLoadSignal: "false"` turns the check off.

#### Scale-out floor

The headroom checks a percentile of the usage, but the HPA reacts to what it sees at each instant (metrics-server readings, a JVM start, a burst a 1m rate smooths away). With the cpu request lowered below the one the scale point was anchored on, such bursts cross the lower scale point and the HPA scales out; every extra pod then idles at its own baseline, so the total cpu grows and keeps the average up. The load signal raises the request back while the replicas are up, but once they return to `minReplicas` the measured load drops and the request would be lowered again: a loop, and the opposite of the goal (the least resources **without** extra replicas).

With `hpaScaleOutFloorWindow` (default `7d`; `"0"` or `"off"` turns it off) in `adjust` mode, for the **cpu** metric of an autoscaling/v2 HorizontalPodAutoscaler: when the step would leave the pod's cpu request below the **anchored request** (`ceil(anchored scale point / the autoscaler's own target)`, the request the scale point was anchored on; for a fresh anchor, the current request), the sync reads the most replicas the HPA ran over the window:

```
max(max_over_time(kube_horizontalpodautoscaler_status_current_replicas{namespace="<ns>",horizontalpodautoscaler="<hpa>"}[<window>]))
```

If that exceeds `minReplicas`, the cpu request is planned at the anchored request: a **raise** when the pods run below it (`raised-for-scale-out`), a **hold** when they run at or above it and the pipeline wanted less (`held-for-scale-out`). It applies to every lowering, the headroom rule's and the ordinary one, and never raises past the anchored request. A raise is bounded like every move of the step (`maxChangePercent`, `shrinkOnly`, the request deadband), so a request that was cut to half reaches the anchored one over a few syncs. With no scale-out in the window (max == `minReplicas`) nothing changes. When the history cannot be read (the query fails, or kube-state-metrics is not scraped and there is no series) the cpu request is **not lowered below the current one** that sync (`held-scale-out-unknown`, with a warning); turn the window off where kube-state-metrics is not available. The query runs once per autoscaler per sync, only when the request would end below the anchored one, and not when a container of the scope is held this sync (cooldown, health hold).

Memory is not floored. The replica history does not say which metric scaled the HPA, so a scale-out driven by memory floors the cpu request too: this is accepted, since the floor never goes above the request the scale point was anchored on. Autoscalers generated by a scaler adapter (KEDA `ScaledObject`) are not covered. The `[hpa]` line says what happened, for example `the autoscaler ran up to 6 replicas (minReplicas 2) in the last 7d — the request is kept at the anchored 100m instead of 50m`, or `request raised 62m -> 80m, short of the anchored 100m (capped by maxChangePercent)`; the decision record's `hpa` stage carries `scale_out_max` and `scale_out_floor` per cpu metric, and the workload outcome is `scale_out_floor`.

### Where it sits in the pipeline

The HPA step is **step 6b** of the [operation order](#step-6--grow-only--shrink-only-modes): after OOM bump / sticky floor, growOnly / shrinkOnly, `maxChangePercent`, cooldown, the ceilings / floors and the limit policy, so it sees the request those steps settled on (a capped change moves the target accordingly; a cooldown keeps requests, so the target does not move), and **before** the apply thresholds, so the deadband compares the request the step leaves: a request it lifts for headroom is what the thresholds see, and a workload the thresholds hold keeps its live requests, its autoscaler target and its anchor (the step is derived again from those held requests, so nothing moves). Only the `preserve` modes, the headroom rule and `hpaSkipScaledResources` ever change a request, and they only move it **toward the current one** except where a floor forces more, or where the headroom rule raises it past the current request (never past the request that restores the anchored scale point). A request the step moves is bounded like every other move: `shrinkOnly` allows no raise, `growOnly` no cut, and `maxChangePercent` caps the step against the live CR (the pod template when there is none); an OOM container's memory is exempt. When a bound keeps the scale point from being held, the target is derived from the bounded request (and clamped to `hpaTargetMin` / `hpaTargetMax`), and the log says so. The re-run on held values only derives targets and the anchor and never changes a request. The step plans the pod-level request and spreads it over the containers; when a hard invariant (a kept limit, a ceiling) caps one container below its share, the shortfall goes to the containers that are not capped, so the pod keeps the request the plan needs instead of shrinking a little every sync. A move within `hpaRequestDeadbandPercent` (default 2%, at least 5m CPU / 8Mi memory) of the live request is not made at all, so the request does not crawl by a few millicores per sync; **enable the apply thresholds when `hpaMode` is not `ignore`**, they are the general deadband (a request that still moves by 1-2% rewrites the CR, and restarts the workload with autoRollout). The hard invariants then run again through the same tail as every other value (ceilings, floors, limit policy, `limit >= request`, `emitCpuLimits`): under `compute` the limit follows a request the step raised (a request above its limit is invalid and admission policies reject it), `raiseLimitsIfNeeded` raises it, `keepLimits` clamps the request to the kept limit, and a `max*` ceiling lowers the request instead of being exceeded. The target is always derived from the request that ends up in the CR; if a bound moved it off the plan the log says so. A failure anywhere in the step is isolated to its workload like any other computation error (`[workload-error]`, dry-run placeholder).

The decision record carries an `hpa` stage (action, autoscaler, per metric the target and the scale-point anchor in and out), `sync_workloads` and `resource_updater_sync_hpa_workloads` count the outcome, the autoscaler discovery and the pod read are spans of the run, and `explain` prints the plan (see [Observability](#observability)). Namespace selection (`includeNamespaces`, `excludeNamespaces`, `defaultEnabled`, the release namespace) decides which namespaces the sync reads autoscalers in and which namespaces the `/mutate-hpa` webhook patches, exactly as for pods.

### The anchor: why targets do not drift

Each target is derived from an **anchor** kept on the CR (`kube-resource-updater.io/hpa-anchor`): the scale point `request x percent` taken the first time the tool saw the autoscaler, with the autoscaler's own target it came from. `new_target = round(anchor / new_request)`; the previous (rounded) target is never the input, so rounding does not accumulate and a request that goes up and down does not ratchet the scale point. `hpaTargetDeadband` (default 2 points) keeps the target in effect when the recomputation moves it less than that; the anchor is not touched, so skipping a change costs nothing later.

**Changing a target yourself.** Edit the autoscaler's own target where you manage it (the manifest in git, or `kubectl edit`). When the sync sees that its own target differs from the one the anchor was taken from, it re-anchors on your target and the pod's current request sum (INFO in the log) — your value is never overridden. With the webhook on, the live object holds the webhook's value; the webhook records the value the object carried before it patched (and what it wrote) in `kube-resource-updater.io/hpa-source` on the object, and the sync uses that to tell your edit from its own patch. A new autoscaler (different kind or name for the workload) is anchored afresh.

### Which pod is measured

Utilization is computed over **every container of the pod**, including ones injected at admission (service-mesh proxies and the like) that the workload spec does not list. The pod-level sum therefore comes from a **running pod** of the workload (the newest Running, non-terminating one), read from the pod listing OOM detection already makes (one listing, shared). Containers the tool does not size (`skipContainers`, injected ones, containers with no data) count in the sum, and their **usage** is queried like the managed ones' (same percentile and window) for the idle-HPA headroom check. If no running pod is readable, or a needed usage stays unknown, the scaled resources are **held** (below) rather than guessed.

**What the anchor records and when it is not trusted.** Per metric: the scale point, the autoscaler's own target it came from (`src`), the last target the tool asked for (`set`), the container names of the pod and the summed request of the containers the tool does not size, and a last-seen stamp (refreshed only when the anchor changes or the stored stamp is a quarter of `hpaAnchorRetentionHours` old, so a steady-state sync rewrites nothing). It is **not** reused, and the tool re-anchors on the autoscaler's current target and the pod's current request sum, when: the autoscaler's own target is neither `src` nor `set` (an edit; `set` is what lets a target you applied by hand from the printed value be recognised as the tool's own, with the webhook off); the stored scale point is not within 0.2x-5x of the current request x target (the window spans the autoscaler's own target and the last target the tool asked for, `set`, so the tool's own target moves do not walk the anchor out of it), or is not a sane positive integer (WARNING); the pod's composition changed, e.g. a sidecar was injected since (INFO with old and new); the annotation is unreadable (WARNING) or belongs to another autoscaler (INFO, e.g. an HPA to ScaledObject migration). A sync without the autoscaler (absent, no cpu/memory metric, `hpaMode: ignore`) keeps the anchor for `hpaAnchorRetentionHours`.

**Known limitation.** An operator edit that equals the value the tool last asked for (`set`, or the webhook's last write) is indistinguishable from the tool's own value and goes unseen; with the webhook on it is rewritten at the next admission until the next sync notices a different value.

### Unknown or ambiguous autoscaler state: hold

When the tool cannot be sure what the autoscaler is, moving a request would move the scale point blindly. In these cases the resources the autoscaler scales on are **held at the live CR values** (the pod template's when there is no CR yet), `spec.hpa` and the anchor are carried forward unchanged, and one WARNING per workload names the reason:

- listing autoscalers failed or was **not permitted** in the namespace (a 403 is unknown, not absent); an enabled adapter that may not be listed makes every namespace unknown;
- two autoscalers target the workload;
- an HPA is generated by a scaler whose adapter is not enabled (its target cannot be adjusted on the HPA);
- the merged `hpaTargetMin` / `hpaTargetMax` of a workload contradict each other;
- no running pod of the workload is readable;
- the live `ResourceOverride`s of the namespace could not be read (no anchor or baseline to trust).

OOM safety always wins inside a hold (and under `hpaSkipScaledResources`): a container with a fresh OOM or a sticky floor keeps the OOM-driven memory request and limit. When there is no live CR or template value to hold at, the running pod's request is used; with none at all the request is not written.

Which resources: those named in the carried `spec.hpa` plus those of the autoscalers that are known; with neither (a failed list on a first sync) both cpu and memory. `minReplicas == maxReplicas` is not horizontal scaling: no saturation logic, no clamp, sized as if there were no autoscaler (noted once per run).

### Rollout window

A target reaches the autoscaler when the autoscaler is admitted; the new requests reach pods when they restart. Between the two the autoscaler's scale point differs from the pods' by the ratio of old to new request. The sync plans from what running pods actually have (so the window does not compound across syncs), and with `autoRollout` on the window is the time of the rollout. Applying the target only after the rollout completes is not done; keep `maxChangePercent` modest where this matters.

### What is written

The result is carried on the CR as an optional `spec.hpa` section (gitops and direct mode alike):

```yaml
spec:
  hpa:
    ref:
      apiVersion: autoscaling/v2
      kind: HorizontalPodAutoscaler    # or the kind a scaler adapter handles
      name: web
    metrics:
      - resource: cpu
        averageUtilization: 88
        # container: app               # only for container-scoped metrics
```

The section is carried forward unchanged when the autoscalers cannot be known (discovery failed for the namespace) and dropped when the autoscaler is gone or the workload is on `ignore`. The sync **never patches an autoscaler itself**: the MR description gets an "HPA targets" table (old -> new target, request, scale point, the math), and the log shows the same per metric. When a target must change and mutation is off, the MR row says `NOT applied: set the target to N% by hand`, and the run logs **one** summary WARNING listing every such target.

### Applying it: `webhook.hpa.enabled` (opt-in, default `false`)

With it on, the webhook gets a second webhook entry (`autoscalers.kube-resource-updater.io`, CREATE / UPDATE of `autoscaling/v2` HPAs plus the resources of the enabled adapters, `failurePolicy: Ignore` always) and rewrites, at admission, just the matching `Utilization` targets from the CR whose `spec.hpa.ref` names the object (matched by namespace + kind + name; the namespace must have opted in; `kube-resource-updater.skip: "true"` on the object bypasses it). The patch is minimal and idempotent: an object already at the target gets no patch and no annotation; otherwise `kube-resource-updater.applied-from` records the CR.

**When the target reaches the autoscaler.** At admission: whenever the object is created or updated (a GitOps sync, `kubectl apply`, a Helm upgrade), and, with `webhook.hpa.readmitOnChange` (default `true`), as soon as the CR's `spec.hpa` changes.

**Re-admission on a CR change (`webhook.hpa.readmitOnChange`).** A CR change does not, by itself, make the apiserver admit the autoscaler again. So when a ResourceOverride with `spec.hpa` is added or modified, the webhook reads the autoscaler the CR names and asks the admission code whether it would rewrite a target on it. If it would, the webhook *touches* the autoscaler: a PATCH of one annotation,

```yaml
metadata:
  annotations:
    kube-resource-updater.io/hpa-readmitted-for: "<CR uid>/<CR generation>"
```

The apiserver admits that update through the `autoscalers.kube-resource-updater.io` entry and the admission handler writes the targets. The touch never writes `spec`: admission stays the only writer of targets. Details:

- **Only when needed.** "Needed" is the admission handler's own answer, so nothing is touched when every target already equals the CR's, when the autoscaler carries `kube-resource-updater.skip: "true"`, when it is an HPA a scaler generated (it has an owner), or when the CR's entries match none of its `Utilization` metrics. That case is a DEBUG line.
- **At startup too.** After each list of the CRs (the first one is at webhook startup) every CR with `spec.hpa` that the process has not handled yet is checked the same way, so drift that predates the upgrade is repaired without waiting for a CR change.
- **Paced.** Autoscalers are handled on their own thread, one at a time, 0.2s apart, and a CR event waits 2s before it is processed. A cluster with several hundred CRs is swept in a few minutes without a burst on the apiserver.
- **Several webhook replicas.** Each replica sees the same CR event. The first touch makes the targets equal, so the others read an autoscaler that needs nothing and skip. Two touches sent at the same moment are separated by the `resourceVersion` each carries: the second gets 409, re-reads once and finds the work done. One process touches an autoscaler at most once per CR generation.
- **Result.** After the touch the autoscaler is read once more. Applied: `[hpa-readmit] re-admitted HorizontalPodAutoscaler <ns>/<name> for ResourceOverride <cr>: memory 90→58` at INFO and `resource_updater_webhook_hpa_readmitted_total{kind}`. Still different: one WARNING for that CR generation and `resource_updater_webhook_hpa_readmit_still_differs_total{kind}`, and no retry until the CR changes again or the webhook restarts. The usual causes are the `failurePolicy: Ignore` of the autoscaler entry hiding a webhook error or timeout, and a MutatingWebhookConfiguration `namespaceSelector` that does not select the namespace.
- **Errors.** An autoscaler that does not exist, a 403, a second 409 in a row, or a transport error is a WARNING and `resource_updater_webhook_hpa_readmit_errors_total{reason}` (`not_found`, `forbidden`, `conflict`, `api_error`); the webhook keeps running. A missing autoscaler is not retried (its creation is admitted with the CR's targets); the others are retried on a CR event at least 5 minutes later.
- **Gates.** `webhook.hpa.enabled` and `webhook.hpa.readmitOnChange` must both be on; the CR's namespace must be selected by the namespace policy; an adapter's object is handled only when its adapter is in `config.hpaAdapters`. With `config.dryRun` nothing is patched and the line reads `[hpa-readmit] DRY RUN: would re-admit ...`.
- **GitOps.** The annotation is on the live object only, like `kube-resource-updater.applied-from`; the drift handling below is unchanged.

With `webhook.hpa.readmitOnChange: false` the webhook holds no autoscaler grant and a changed target waits for the autoscaler's next create or update. To apply it right away by hand, update the object:

```bash
kubectl -n <ns> annotate hpa <name> kube-resource-updater.io/touched="$(date +%s)" --overwrite
```

**Drift in GitOps engines.** The webhook makes the live `spec.metrics` target differ from the manifest in git, so a diff computed *without* admission shows drift. Handle it for the engine you use (each snippet is for HPAs; an enabled adapter's object needs the same for its trigger values):

*Argo CD* — ignore the field and tell sync to respect it:

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Application
spec:
  ignoreDifferences:
    - group: autoscaling
      kind: HorizontalPodAutoscaler
      jsonPointers:
        - /spec/metrics
  syncPolicy:
    syncOptions:
      - RespectIgnoreDifferences=true
```

(`/spec/metrics` ignores all metrics, including targets nobody manages here; a `jqPathExpressions` entry can narrow it to `averageUtilization`. Alternatively, Argo CD's server-side diff, `ServerSideDiff=true`, runs the diff through admission and needs no ignore rule on versions that support it.)

*Flux* — kustomize-controller detects drift with a server-side dry-run apply, which runs mutating admission webhooks, so the webhook's result equals the live object and no drift is reported; verify on your Flux version. For a `HelmRelease` with drift detection enabled, ignore the field:

```yaml
spec:
  driftDetection:
    mode: enabled
    ignore:
      - paths: ["/spec/metrics"]
        target:
          kind: HorizontalPodAutoscaler
```

*Plain `kubectl`* — `kubectl apply` goes through admission, so the webhook sets the target on every apply; `kubectl diff` uses a server-side dry-run and shows no difference for it. `kubectl get hpa <name> -o yaml` shows the patched target and the `applied-from` annotation.

Without the webhook, set the target shown in the MR / log by hand (or in git); the CR's `spec.hpa` is still written, so enabling the webhook later needs no re-sync.

### Configuration

| Config key | Env var | Default | Description |
|---|---|---|---|
| `hpaMode` | `HPA_MODE` | `ignore` | `ignore`, `adjust`, `preserve`, `preserveUnlessUnderProvisioned`. Per-workload override. |
| `hpaTargetMin` / `hpaTargetMax` | `HPA_TARGET_MIN` / `HPA_TARGET_MAX` | `50` / `90` | Bounds (percent, 1-100) for a target the tool writes. Per-workload override. |
| `hpaSkipScaledResources` | `HPA_SKIP_SCALED_RESOURCES` | `false` | Never rightsize the resources an autoscaler scales on. Per-workload override. |
| `hpaScalePointHeadroom` | `HPA_SCALE_POINT_HEADROOM` | `0.2` | Fraction above observed usage the scale point must keep when the needed target is out of bounds (`adjust`). Per-workload override. |
| `hpaHeadroomLoadSignal` | `HPA_HEADROOM_LOAD_SIGNAL` | `true` | For cpu, check that headroom against the workload load at minReplicas (usage summed across pods / minReplicas, never less than the per-pod usage) instead of the per-pod usage alone. Memory always uses the per-pod usage. Also gates the cpu [burst peak](#burst-peak) check. See [Headroom signal](#headroom-signal). Per-workload override. |
| `hpaScaleOutFloorWindow` | `HPA_SCALE_OUT_FLOOR_WINDOW` | `7d` | `adjust`, cpu, autoscaling/v2 HPAs: when the HPA ran more replicas than `minReplicas` inside this window, the cpu request is not lowered below the request its scale point was anchored on; unreadable history = not lowered that sync. The same window governs the cpu [burst peak](#burst-peak) of the headroom rule (every autoscaler kind): the scale point is not lowered below the highest average the pods had in it. A Prometheus duration; `"0"` / `"off"` = both off. See [Scale-out floor](#scale-out-floor). Per-workload override. |
| `hpaRequestDeadbandPercent` | `HPA_REQUEST_DEADBAND_PERCENT` | `2` | A request move the HPA step makes within this percent of the live request (and 5m CPU / 8Mi memory, whichever is larger) is not made: the step sizes around the pods' running requests, which follow what it wrote, so without this the request crawls by a few millicores every sync, rewriting the CR (and restarting the workload with autoRollout). The target and anchor are derived from the kept request. `0` always follows. Per-workload override. **Enable the apply thresholds alongside `hpaMode`** (`minCpuChangeM` / `minCpuChangePercent` ...): they are the general deadband, this one only damps the step's own feedback. |
| `hpaTargetDeadband` | `HPA_TARGET_DEADBAND` | `2` | A recomputed target within this many points of the one in effect is not written; the anchor is untouched, so nothing accumulates. `0` follows every change. Per-workload override. |
| `hpaAnchorRetentionHours` | `HPA_ANCHOR_RETENTION_HOURS` | `168` | How long the anchor outlives its autoscaler (absent, no cpu/memory metric, `hpaMode: ignore`); the same autoscaler returning inside the window reuses it. `0` = no grace. Per-workload override. |
| `hpaAdapters` | `HPA_ADAPTERS` | `[]` | Scaler adapter ids to look for besides plain HPAs (cluster-wide; also grants RBAC and webhook rules). |
| `webhook.hpa.enabled` (chart) | `WEBHOOK_HPA_ENABLED` | `false` | Mutate autoscaler targets at admission. The chart also tells the sync (`hpaWebhookEnabled`) so logs / MR wording match. |
| `webhook.hpa.readmitOnChange` (chart) | `WEBHOOK_HPA_READMIT_ENABLED` | `true` | With `webhook.hpa.enabled`: touch the autoscaler when its CR's `spec.hpa` changes (and once per CR at startup) so the targets apply right away. Adds `get` + `patch` on autoscalers to the webhook ClusterRole. The env var is `true` only when both chart values are. |

Annotations: `kube-resource-updater.hpaMode`, `hpaTargetMin`, `hpaTargetMax`, `hpaSkipScaledResources`, `hpaScalePointHeadroom`, `hpaHeadroomLoadSignal`, `hpaScaleOutFloorWindow` (namespace or workload). A malformed value is dropped with a warning and falls through to the next layer; a workload whose merged bounds contradict each other (`hpaTargetMin > hpaTargetMax`) is skipped for HPA handling with a warning.

---

## Credential resolution

Git credentials come from the **`GITLAB_TOKEN`** env var only (the chart populates it from `gitlab.token` or `gitlab.existingSecret`). The ArgoCD repo-Secret fallback that earlier versions supported was removed — a single source kept the matrix of "where did the token actually come from?" small.

Auth format used for `git clone`:

```
https://<GITLAB_USERNAME>:<GITLAB_TOKEN>@<host>/<path>.git
```

`GITLAB_USERNAME` defaults to `oauth2` when unset (the right value for GitLab project access tokens). For user-generated personal access tokens, set `gitlabUsername` in chart values to the token-owner's username.

The active credential is logged once at startup:

```
INFO [git] using GITLAB_TOKEN
WARNING [git] GITLAB_TOKEN not set — git operations will fail (set gitlab.existingSecret or gitlab.token in chart values)
```

The token needs `read_repository` + `write_repository` scope on the cluster gitops repo (or `api` for the MR-opening path).

---

## Effective config logging

At startup, global configuration is logged in two compact lines plus an optional flags line:

```
INFO [config] cpu: p=80%  req-win=3d  lim-win=7d  margin=20%  floor=200m  ceil=off  mult=4.0x
INFO [config] mem: p=80%  req-win=3d  lim-win=7d  margin=20%  floor=100Mi  ceil=off  mult=3.0x
INFO [config] flags: createMr=false  dryRun=true
```

The flags line is omitted when all flags are at their defaults (`growOnly=false shrinkOnly=false dryRun=false createMr=true roundValues=false`).

Per workload, any field whose effective value differs from the helm default is logged immediately after the workload discovery line:

```
=== my-app ===  (workloads=2)
  my-app-api  containers=1
    my-app/my-app-api [override]: cpuPercentile=95%  marginFraction=30%
  my-app-worker  containers=2
    my-app/my-app-worker [override]: growOnly=True  oomFloorEnabled=False
```

The source layer is approximate (namespace vs. workload annotation) and grouped under `[override]`. Workloads whose effective config matches the helm defaults produce no `[override]` line.

---

## Commands

### `sync`

Main sync command. Discovers apps, queries Prometheus, and writes back resources.

```bash
python main.py sync [--mr | --no-mr]
```

`--mr` / `--no-mr` overrides the `CREATE_MR` env var for this run.

### `explain`

Read-only: prints the decision a sync would make for one workload — the inputs,
every guard in order with before/after, and the final value.

```bash
python main.py explain <namespace>/<workload> [--json]
python main.py sync --explain <namespace>/<workload>    # same thing
```

See [Observability → explain](#explain).

### `check-prometheus`

Probes the configured Prometheus URL with its headers/credentials and reports
its status: `/api/v1/status/buildinfo`, then the data-access sanity query.
Exits with code `1` if the URL is unreachable, rejects the credentials, or
answers with no data (`NO DATA`, typical of a wrong tenant header).

```bash
python main.py check-prometheus
```

Output example:
```
INFO [check] ops-cluster: OK (version: 2.45.0)
INFO [check] staging-cluster: OK (version: 2.45.0)
WARNING [check] prod-cluster: UNREACHABLE: ...
WARNING [check] tenant-cluster: NO DATA: 'count(container_memory_working_set_bytes)' returned no series - ...
```

---

## Kubernetes RBAC

The chart renders two ClusterRoles + ClusterRoleBindings, both bound to ServiceAccounts in the release namespace.

### CronJob ClusterRole (`kube-resource-updater`)

Always granted:

| Resource | Verbs | Reason |
|---|---|---|
| `namespaces` | `get`, `list` | Discover opted-in namespaces |
| `deployments.apps`, `statefulsets.apps`, `daemonsets.apps`, `cronjobs.batch` | `get`, `list` | Workload discovery in opted-in namespaces |
| `resourceoverrides.kube-resource-updater.io` | `get`, `list` | Live CRs: baseline for growOnly / shrinkOnly, maxChangePercent, cooldown, health-gate holds, OOM dedupe and floors |

Gated on `config.hpaMode` not being `ignore` (default `ignore`), or on `rbac.autoscalerRead: true` (per-workload opt-in under a global `ignore`):

| Resource | Verbs | Reason |
|---|---|---|
| `horizontalpodautoscalers.autoscaling` | `get`, `list`, `watch` | Read the autoscalers that target each workload (read-only; the sync never patches one). One further grant per adapter in `config.hpaAdapters` (e.g. `scaledobjects.keda.sh` for `keda`). The `pods` read below is rendered for this too |

Gated on `config.oomDetectionEnabled` (default true):

| Resource | Verbs | Reason |
|---|---|---|
| `pods` | `get`, `list` | Scan `containerStatuses[*].lastState.terminated.reason` at sync time |

Gated on `config.writebackMode: direct` and `config.dryRun: false`:

| Resource | Verbs | Reason |
|---|---|---|
| `resourceoverrides.kube-resource-updater.io` | `create`, `patch`, `delete` | Server-side apply of each CR; deletion of tool-owned CRs no longer wanted |
| `events` | `create`, `patch` | `ResourcesUpdated` audit Event per change |

With `config.dryRun: true` the direct-mode rows above are not rendered: a dry run reads (`get`/`list` on `resourceoverrides`, namespaces, workloads, pods) and logs the would-be applies and deletes, so the ServiceAccount holds no write verb at all. The chart-level flag is what the RBAC follows, and in the code it overrides any namespace / workload `dryRun: "false"` annotation, so a dry-run install can never reach a write verb. Switch to live by setting `config.dryRun: false` and upgrading.

Blast radius: the direct-mode grant is cluster-wide on purpose — namespaces opt in by annotation at any time, so a fixed namespace list would go stale. The sync therefore holds create/patch/delete on every `ResourceOverride` in the cluster, which is the ability to change pod resources anywhere the webhook admits pods. The code narrows what it does with it: the only delete call is the orphan prune, which lists with a `managed-by` label selector and re-checks the label on each listed object before deleting it; namespaces with a discovery, Prometheus or live-CR read failure that sync are left untouched; CRs whose `spec` another field manager owns are never applied or deleted (unless `direct.adoptForeignCRs`).

**No discovery-mode grants**: Prometheus auto-discovery was
removed along with the three cluster-wide reads it required (`endpoints`,
`services`, `prometheuses.monitoring.coreos.com`). The operator sets
`config.prometheusUrl` explicitly; the chart fails `helm install` when
it's empty.

### Webhook ClusterRole (`kube-resource-updater-webhook`)

Autoscalers are not listed or watched: with `webhook.hpa.enabled` the object being admitted arrives in the request, and the CR is read from the same informer as for pods. The only autoscaler grant is the `get` + `patch` of `webhook.hpa.readmitOnChange` below.

| Resource | Verbs | Reason |
|---|---|---|
| `namespaces` | `get`, `list`, `watch` | Cache opt-in markers, short-circuit admission for non-opted-in namespaces |
| `resourceoverrides.kube-resource-updater.io` | `get`, `list`, `watch` | Informer that feeds `/mutate-pod` and `/validate-resourceoverride` |
| `resourceoverrides.kube-resource-updater.io/status` | `patch` | Stamp `lastAppliedAt` |
| `mutatingwebhookconfigurations`, `validatingwebhookconfigurations` | `get`, `patch` | In-process cert reconciler patches `clientConfig.caBundle` on the chart's own MWC/VWC objects (only with `webhook.tls.mode: self`) |
| `deployments.apps`, `statefulsets.apps`, `daemonsets.apps` | `get`, `list`, `watch` | Auto-rollout watcher; `get` also reads rollout status for `maxConcurrent` (gated on `webhook.autoRollout.enabled`) |
| `pods` | `get`, `list` | Auto-rollout: list a workload's pods to skip a restart whose CR values they already run (gated on `webhook.autoRollout.enabled`). In-place resize: list the running pods of an opted-in workload and re-read each one before and after its resize (gated on `webhook.inPlaceResize.enabled`). Rendered once when both are on |
| `pods/resize` | `patch` | In-place resize of container requests (and limits with `webhook.inPlaceResize.limits`). No verb on `pods` itself (gated on `webhook.inPlaceResize.enabled`) |
| `deployments.apps`, `statefulsets.apps`, `daemonsets.apps` | `get`, `list` | In-place resize: find the workloads a CR selects (granted with `watch` and `patch` instead when `webhook.autoRollout.enabled`) |
| `deployments.apps`, `statefulsets.apps`, `daemonsets.apps` | `patch` | Stamp `restartedAt` on the workload's PodTemplate, and the `kube-resource-updater.io/rolled-for` marker on its metadata, when its CR changes (gated on `webhook.autoRollout.enabled`) |
| `horizontalpodautoscalers.autoscaling` (plus the resource of each adapter in `config.hpaAdapters`) | `get`, `patch` | Re-admit on CR change: read the autoscaler a changed ResourceOverride names, and stamp the `kube-resource-updater.io/hpa-readmitted-for` annotation on it so the apiserver re-admits it. The webhook never patches its `spec`. No `list` / `watch` (gated on `webhook.hpa.enabled` and `webhook.hpa.readmitOnChange`) |

Namespaced `Role` in the release namespace (only with `webhook.tls.mode: self`):

| Resource | Verbs | Reason |
|---|---|---|
| `secrets` | `get`, `list`, `watch`, `create`, `update`, `patch` | In-process cert reconciler owns its serving-cert Secret |

With `webhook.tls.mode: existingSecret` neither the `Role` nor the
admission-configuration rules above are rendered: the webhook holds no Secret
permission and no write access to any webhook configuration.

---

## Webhook TLS

`webhook.tls.mode` picks where the serving certificate comes from.

| | `self` (default) | `existingSecret` |
|---|---|---|
| Certificate | Self-signed CA + serving cert generated by the in-process reconciler, 1 year, renewed 30 days ahead | Provided and renewed by you — any issuer that can produce a `kubernetes.io/tls` Secret (for example cert-manager, or a secret-sync operator publishing a corporate-PKI cert) |
| Secret | Created and updated by the webhook | A `kubernetes.io/tls` Secret you provide (`tls.crt` + `tls.key`), mounted read-only |
| `caBundle` | Patched on the MWC/VWC by the reconciler (templates render none) | Rendered by the chart from `webhook.tls.caBundle` on the MWC and, when enabled, the VWC |
| Reconciler | Creates/patches Secret and caBundle | Makes **no** API call; only validates and watches the mounted files |
| Webhook RBAC | Secret `Role` + MWC/VWC patch rules | Neither rendered |
| Rotation | Reconciler rewrites Secret, then exits; the pod restarts | Hot reload, no restart (below) |

```yaml
webhook:
  tls:
    mode: existingSecret
    secretName: kube-resource-updater-webhook-tls   # kubernetes.io/tls, in the release namespace
    caBundle: LS0tLS1CRUdJTiBD...                  # base64 of the PEM of the CA that signed it
```

The render fails when the Secret name or the `caBundle` is missing, or when
the `caBundle` is not a base64 PEM certificate (without a trusted CA the
apiserver cannot verify the webhook, and `failurePolicy: Ignore` would admit
pods unpatched with no visible error). `secretName` / `caBundle` with
`mode: self` also fail rather than being silently ignored.

Requirements on the certificate: a DNS SAN `<webhook-service>.<namespace>.svc`
(the apiserver dials that name; the webhook logs a warning at start-up and on
rotation when it is absent), and `tls.crt` carrying the full chain. The Secret
must exist before the webhook pod can start (the volume is mandatory) — with
an issuer driven by a custom resource (cert-manager's `Certificate`, for example), create that resource in the same release or an earlier sync
wave.

**Rotation.** kubelet refreshes a mounted Secret volume on its own (typically
within 1-2 minutes of the Secret changing). The webhook compares the mounted
`tls.crt` + `tls.key` every `webhook.tls.reloadIntervalSeconds` (default 30)
and reloads a changed pair into its live TLS context: new handshakes use the new
certificate at once, no pod restarts, and replicas never leave admission
together. A pair that does not load (cert and key from different issuances
mid-write) is refused and the previous certificate keeps serving until the next
check. This replaces a reloader annotation or a checksum-triggered restart,
neither of which can work for a Secret the chart does not render; any
`Reloader`-style controller that restarts the pod on a Secret change remains
compatible but is unnecessary. A certificate expiring in under 30 days is
logged (at most once a day) — renewal is the issuer's job, this process never
regenerates anything in this mode.

A **CA rotation** (a new issuer, not just a renewed leaf) changes
`webhook.tls.caBundle`: roll it as a chart upgrade, and keep the old CA in the
bundle (concatenated PEMs) until every serving cert has been reissued.

---

## Compatibility

Minimum and tested versions for each external dependency the chart and tool
talk to. "Minimum" = the lowest version where every feature this chart uses
is available; "Tested" = what the project's live validation cluster runs
against today.

| Dependency | Minimum | Tested | Why |
|---|---|---|---|
| **Kubernetes** | 1.27 | 1.34 | `CronJob.spec.timeZone` is GA in 1.27 (Beta in 1.25, default-off; not safe to require pre-1.27). `ServerSideApply=true` in `Application.spec.syncPolicy.syncOptions` requires server-side apply (GA in 1.22 — covered by the floor). Admission webhooks use `admissionregistration.k8s.io/v1` (GA 1.16). |
| **Argo CD** | 2.6 | 2.13 | The `ResourceOverride` CRs are consumed by any GitOps engine that reconciles `argoproj.io/v1alpha1` `Application` resources. An SCM webhook lets Argo CD auto-sync the write-back commit without a manual `argocd app sync`. |
| **Helm** | 3.10 | 3.16 | Chart uses Helm v2 API (`apiVersion: v2` in Chart.yaml), Bitnami `common` chart as a dependency (2.x.x), and the `required` / `fail` template functions for fail-fast validation. All available in Helm 3.10+. |
| **GitLab** | 14.0 | self-hosted (current) | MR creation / lookup goes through `/api/v4/projects/:id/merge_requests` and `/api/v4/users` (REST v4, stable since GitLab 10.x). Squash-merge + assignee/reviewer arrays are accepted as documented in 14.0+. |
| **Prometheus** | 2.30 | 2.x (kube-prometheus-stack) | Tool queries `/api/v1/query_range` and uses `quantile_over_time(...)` aggregation, both stable since 2.x. No PromQL features specific to newer 2.4x+ are used. |
| **Python (build-time)** | 3.10 | 3.12 | The image's base interpreter. `match` statements and PEP 604 unions (`int \| None`) are required by the code; both land in 3.10. |
| **kubernetes (Python client)** | 29.0 | 30.x | `client.CustomObjectsApi.patch_namespaced_custom_object` + `apply_namespaced_custom_object` semantics + the watch reconnect-friendly behavior the cache relies on. Pinned in `requirements.txt`. |

**What an operator needs to verify before deploying:** the cluster runs
Kubernetes ≥ 1.27 (mostly — clouds tend to be 1.28+ now), the GitOps engine
can reconcile a chart with `argoproj.io/v1alpha1` Applications **or** is
applied with plain `helm install` / `kubectl apply`, and either a Prometheus
URL is configured explicitly or the in-cluster auto-discovery finds a
reachable instance.

**What's NOT a dependency:**
  - **cert-manager** — dropped. The webhook owns its own serving cert
    through an in-process reconciler; cert-manager (or any other issuer) is
    optional, via `webhook.tls.mode: existingSecret`.
  - **VPA** — removed in 1.0.0. The tool never read VerticalPodAutoscaler
    objects; it always read raw Prometheus.
  - **MetricsServer** — only Prometheus is queried for usage data.

---

## Helm chart reference

The tool is deployed via a Helm chart as a `CronJob`.

### Minimum values to override

```yaml
cronjob:
  schedule: "0 */6 * * *"
  timeZone: "America/Sao_Paulo"

config:
  cpuPercentile: "0.80"
  memPercentile: "0.80"
  marginFraction: "0.20"

gitlab:
  existingSecret: my-gitlab-token-secret
  existingSecretKey: token

nodeSelector:
  kubernetes.io/os: linux
```

### Prometheus URL configuration

Single-cluster only. `config.prometheusUrl`
is **required** — the helm install fails when it's empty AND
`cronjob.enabled: true`. The kube-prometheus-stack convention is:

```yaml
config:
  prometheusUrl: "http://prometheus-operated.monitoring.svc.cluster.local:9090"
```

Auto-discovery (Service-DNS + Prometheus CR `externalUrl` fallback) was dropped
in 1.20.0; see the [Prometheus URL](#prometheus-url) section above for the
rationale.

### CRD parameters

| Parameter | Default | Description |
|---|---|---|
| `crds.install` | `true` | Render the `ResourceOverride` CRD, independent of `webhook.enabled` (the sync reads it in every mode, dry run included). Kept on `helm uninstall`. `false` when something else owns the CRD. A sync against a cluster without the CRD stops with one `[crd]` error. |

### CronJob parameters

| Parameter | Default | Description |
|---|---|---|
| `cronjob.suspend` | `false` | Kill switch — suspend the CronJob without uninstalling |
| `cronjob.schedule` | `0 */6 * * *` | Cron expression |
| `cronjob.timeZone` | `UTC` | Timezone for the schedule |
| `cronjob.concurrencyPolicy` | `Forbid` | Prevent overlapping runs |
| `cronjob.backoffLimit` | `2` | Retries before marking job failed |
| `cronjob.activeDeadlineSeconds` | `1800` | Kill the job after 30 min |
| `cronjob.ttlSecondsAfterFinished` | `3600` | Clean up completed jobs after 1h |
| `cronjob.restartPolicy` | `OnFailure` | Pod restart policy |

### Triggering a manual run

```bash
kubectl create job -n kube-resource-updater \
  --from=cronjob/kube-resource-updater \
  kube-resource-updater-manual

kubectl logs -n kube-resource-updater \
  -l job-name=kube-resource-updater-manual -f
```

### Alerting (PrometheusRule)

The chart ships a `PrometheusRule` (requires prometheus-operator / kube-prometheus-stack).
It exists because the `MutatingWebhookConfiguration` runs `failurePolicy: Ignore`: when the
webhook is down the apiserver silently bypasses it and pods admit with their chart-default
`resources:` instead of the kube-resource-updater recommendation. That bypass went undetected
for ~15h in the 2026-05-28 outage. Enable it:

```yaml
webhook:
  metrics:
    serviceMonitor:
      enabled: true        # required — the up/error alerts depend on the scrape working
      labels:
        release: kp        # match your kube-prometheus-stack release name
    prometheusRule:
      enabled: true
      labels:
        release: kp        # must match kube-prometheus-stack's ruleSelector
```

Confirm pickup:

```bash
kubectl get prometheusrule -n kube-resource-updater \
  -o jsonpath='{.items[0].spec.groups[0].rules[*].alert}'
```

#### The alerts

| Alert | Severity | for | Signal |
|---|---|---|---|
| `KubeResourceUpdaterWebhookDown` | critical | 2m | `up{job=<webhook>,namespace=<ns>} == 0` — Prometheus can no longer scrape the webhook |
| `KubeResourceUpdaterWebhookFailingOpen` | critical | 0m | `increase(apiserver_admission_webhook_fail_open_count{name="pods.kube-resource-updater.io",type="admit"}[5m]) > 0` — the apiserver is admitting pods without the webhook *right now* |
| `KubeResourceUpdaterValidatingWebhookFailingOpen` | warning | 0m | same counter, `type="validating"` — only rendered when `webhook.validating.enabled=true` |
| `KubeResourceUpdaterWebhookErrors` | warning | 5m | `rate(resource_updater_webhook_admission_errors_total[5m]) > 0` — degraded but not yet failing open |

`WebhookDown` is the upstream signal (pod gone); `WebhookFailingOpen` is the confirmation
straight from the apiserver's own counter (the definitive "patches are being skipped" signal).
`apiserver_admission_webhook_fail_open_count` is exported by OKE's managed control plane
under the default `job="apiserver"` scrape — no extra config (verified on OKE).

If kube-prometheus-stack's `ruleNamespaceSelector` watches a different namespace (e.g.
`monitoring`), set `webhook.metrics.prometheusRule.namespace` accordingly (mirrors
`serviceMonitor.namespace`).

---

## Observability

Metrics, traces and decision logs for troubleshooting and for tuning the
recommendation algorithm. Everything is **optional and off by default**, and
built on open standards only: OpenTelemetry (OTLP over HTTP/protobuf and the
standard `OTEL_*` variables), the Prometheus text exposition format and
Pushgateway protocol, and JSON on stdout. No signal can fail a sync or an
admission: telemetry errors are swallowed, exports have short timeouts, and a
down collector or gateway costs at most a bounded delay at the end of a run.

### Signals and switches

| Signal | Component | Transport | Switch (chart value / environment) |
|---|---|---|---|
| Webhook metrics | webhook | scrape `:8080/metrics` (always served) | `webhook.metrics.serviceMonitor` / `podMonitor` / `prometheusRule` (optional Operator CRDs), or any scraper |
| Sync metrics | sync CronJob | **push** at the end of a run: Pushgateway and/or OTLP | `observability.pushgateway.url` (`KRU_PUSHGATEWAY_URL`); `observability.otel.metrics.enabled` |
| Per-container gauges | sync | same as sync metrics | `observability.metrics.perContainer.enabled` (`KRU_METRICS_PER_CONTAINER`), capped by `maxSeries` (`KRU_METRICS_PER_CONTAINER_MAX`, default 2000) |
| Traces | both | OTLP/HTTP | `observability.otel.endpoint` (`OTEL_EXPORTER_OTLP_ENDPOINT`) |
| Decision records | sync | stdout JSON | `observability.decisionRecords.enabled` (`KRU_DECISION_RECORDS`) |
| Run / trace correlation | both | stdout JSON | always on in `LOG_FORMAT=json`; `trace_id` / `span_id` only when tracing is on |

OpenTelemetry is configured with the standard variables and nothing else:
`OTEL_EXPORTER_OTLP_ENDPOINT` (or the per-signal `..._TRACES_ENDPOINT` /
`..._METRICS_ENDPOINT`), `OTEL_EXPORTER_OTLP_HEADERS` (e.g. a tenant header),
`OTEL_EXPORTER_OTLP_TIMEOUT`, `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`,
`OTEL_TRACES_SAMPLER` / `_ARG`, `OTEL_TRACES_EXPORTER=none` and
`OTEL_METRICS_EXPORTER=none` to turn one signal off, `OTEL_SDK_DISABLED=true`
to turn everything off. With no endpoint the SDK is never started and no
exporter is built. Only OTLP over HTTP/protobuf is supported (a `grpc` protocol
setting is reported and ignored: point the endpoint at the collector's HTTP
port, usually 4318). The chart sets `OTEL_METRICS_EXPORTER=none` unless
`observability.otel.metrics.enabled` is true, because Prometheus scrape (webhook)
and the Pushgateway (sync) are the primary metric paths and not every collector
ingests OTLP metrics. Bounds: exports time out after 5 s
(`observability.otel.timeoutMs`), and the final flush of a sync is limited to
`KRU_TELEMETRY_FLUSH_TIMEOUT_SECONDS` (default 5).

A collector that is down (scaled to zero at night, say) is not an error of this
tool, so it never logs one. The OpenTelemetry SDK reports a failed export
through its own loggers at `ERROR` and `WARNING` on every attempt; those records
are moved to `DEBUG` (visible with `LOG_LEVEL=DEBUG`) and replaced by **one**
`WARNING` per sync run, at the end:

```
WARNING [telemetry] traces not exported: collector http://otel-collector:4318 unreachable (1 batch dropped)
```

It names the signals (`traces`, `metrics` or `traces and metrics`), the collector's
`scheme://host:port` and the number of dropped batches. A collector that answers but
refuses the export reports `returned HTTP 401` (a wrong tenant header or token)
instead of `unreachable`. It never carries a header, a credential or a URL path or
query. The webhook, which runs for weeks, logs it when the first export fails and
then at most once per hour, counting the drops since the last line, and once more at
shutdown if drops are pending and an hour has passed. A log alert keyed on `ERROR`
therefore stays quiet while the collector is down.

With `networkPolicy.allowExternalEgress: false`, allow the collector and the
Pushgateway through `networkPolicy.extraEgress`.

### Webhook metrics

Scraped from `/metrics` on `webhook.metricsPort` (the Service port is
`http-metrics`; a PodMonitor uses the container port `metrics`). Use either the
ServiceMonitor or the PodMonitor, not both. Operators select monitors by label
and silently ignore the rest, so set `webhook.metrics.<monitor>.labels` to what
your Prometheus selects on (for example `release: <stack>`); `annotations` and
`namespace` are values too.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `resource_updater_webhook_admission_requests_total` | counter | `outcome`, `reason` | Pod admission requests by outcome (patched \| noop \| no_cr \| error) and reason. |
| `resource_updater_webhook_admission_duration_seconds` | histogram | `outcome` | Time spent handling one pod admission request, by outcome. |
| `resource_updater_webhook_patch_operations_total` | counter | `kind` | JSON patch operations returned to the apiserver, by kind of patch (resources). |
| `resource_updater_webhook_validation_requests_total` | counter | `outcome` | ResourceOverride validation requests by outcome (allowed \| rejected \| error). |
| `resource_updater_webhook_cache_objects` | gauge | `cache` | Objects held by an in-memory cache. |
| `resource_updater_webhook_cache_age_seconds` | gauge | `cache` | Seconds since the cache last completed a full list (bootstrap or reconnect). |
| `resource_updater_webhook_cache_last_event_age_seconds` | gauge | `cache` | Seconds since the cache last saw a watch event or completed a list. Grows on a quiet cluster: read it with cache_ready and watch_reconnects_total, not alone. |
| `resource_updater_webhook_cache_ready` | gauge | `cache` | 1 when the cache finished its initial list, else 0. |
| `resource_updater_webhook_watch_reconnects_total` | counter | `cache` | Watch loops restarted after a failure, by cache. |
| `resource_updater_webhook_cert_expiry_seconds` | gauge | — | Seconds until the webhook serving certificate expires (negative once expired). |
| `resource_updater_webhook_rollout_queue_depth` | gauge | — | Workload restarts waiting for their debounce or a free slot. |
| `resource_updater_webhook_rollout_in_flight` | gauge | — | Workload restarts started and not yet complete. |
| `resource_updater_webhook_rollout_restarts_total` | counter | `kind` | Workload restarts issued by autoRollout, by workload kind. |
| `resource_updater_webhook_rollout_deduplicated_total` | counter | `kind` | Workload restarts skipped because another webhook replica already issued them, by kind. |
| `resource_updater_webhook_rollout_skipped_not_opted_in_total` | counter | `kind` | ResourceOverride changes that restarted nothing because the workload is not opted in to autoRollout (annotation / defaultEnabled), once per CR generation, by workload kind. |
| `resource_updater_webhook_rollout_skipped_already_in_effect_total` | counter | `kind` | ResourceOverride changes that restarted nothing because the CR's values were already in effect on every running pod of the workload, by workload kind. |
| `resource_updater_webhook_rollout_timeouts_total` | counter | — | autoRollout restarts given up on after rolloutTimeoutSeconds. |
| `resource_updater_webhook_rollout_errors_total` | counter | `reason` | autoRollout failures by reason (restart_failed \| status_read_errors). |
| `resource_updater_webhook_inplace_resize_jobs` | gauge | — | Workloads waiting for or in the middle of an in-place resize. |
| `resource_updater_webhook_inplace_resize_pods_in_flight` | gauge | — | Pods resized in place whose result the kubelet has not reported yet. |
| `resource_updater_webhook_inplace_resized_total` | counter | `result` | Pods handled by inPlaceResize, by result (applied \| in_progress \| deferred \| infeasible \| deduplicated \| skipped \| error). |
| `resource_updater_webhook_inplace_fallback_total` | counter | `reason` | Workload resizes that could not be completed in place and fell back to autoRollout (or to a warning when it is not enabled), by reason. |
| `resource_updater_webhook_hpa_readmit_queue_depth` | gauge | — | ResourceOverrides whose autoscaler waits to be checked for re-admission. |
| `resource_updater_webhook_hpa_readmitted_total` | counter | `kind` | Autoscalers touched after a ResourceOverride change and found carrying the CR's targets afterwards, by autoscaler kind. |
| `resource_updater_webhook_hpa_readmit_still_differs_total` | counter | `kind` | Autoscalers touched after a ResourceOverride change whose targets still differed from the CR afterwards (admission did not apply them), once per CR generation, by autoscaler kind. |
| `resource_updater_webhook_hpa_readmit_errors_total` | counter | `reason` | Autoscaler re-admissions that failed, by reason (not_found \| forbidden \| conflict \| api_error). |

The original hand-rolled counters
(`resource_updater_webhook_admissions_total`, `..._admissions_patched_total`,
`..._admissions_skipped_*_total`, `..._admission_errors_total`,
`..._validations_total`, `..._validations_rejected_total`) are still served,
unchanged and first in the output, because the shipped `PrometheusRule` and
existing dashboards use them. The labelled `admission_requests_total` is the
same information with the outcome and reason as labels; prefer it for new
queries. `patch_operations_total{kind}` counts JSON patch operations by what
they patch; today the only kind is `resources`, and other kinds (for example an
HPA adjustment) will use the same counter. Outcomes: `patched` (the pod
was patched), `noop` (admitted untouched on purpose: cache not ready, namespace
not opted in, `skip` annotation, or a matched CR with no container to patch),
`no_cr` (namespace enabled, no override matched), `error` (failed open under
`failurePolicy: Ignore`). The process also exposes the `python_gc_*` and
(on Linux) `process_*` series from `prometheus_client`.

### Sync metrics

The sync is a CronJob, a new process per run, so a counter would restart from
zero on every push. Its metrics are therefore **gauges that describe the last
run** (and histograms of that run's samples). They are written once, at the end
of the run, to the same registry that is pushed:

- **Pushgateway** (`observability.pushgateway.*`): the gateway always describes
  only the **latest run**. Run metrics are pushed with PUT, which replaces the
  whole group, so a family the run did not produce (a namespace that had
  workloads last time and none now) is cleared instead of left stale; an
  early-return or failed run replaces the group too. `last_success_timestamp_seconds`
  is the one exception: it is POSTed to its own group (`kind="last_success"`),
  and only when the run succeeded, so a failed run never erases it. The group is
  keyed by `job` plus `release` (the Helm release name) and `release_namespace`,
  which the chart always adds, so two installs never replace each other; set
  `observability.pushgateway.cluster` when several clusters share a gateway, and
  `grouping` for anything else (values may not contain commas or `=`).
- **OTLP** (`observability.otel.metrics.enabled`): the same instruments are
  exported through the OpenTelemetry meter. Counters are not used, so no
  backend sees a reset.

**Exit budget.** At the end of a run the Pushgateway push and every OTLP
flush/shutdown run in parallel under one deadline,
`KRU_TELEMETRY_FLUSH_TIMEOUT_SECONDS` (default 5). That, plus well under a
second, is the most telemetry can add to a sync however many backends hang
(each backend gets the same full budget, none can starve another). The webhook
exports in the background and never waits on a collector at admission time.

Alert on staleness, not on a single failed run:
`time() - resource_updater_sync_last_success_timestamp_seconds > 2 * 86400`.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `resource_updater_sync_run_success` | gauge | — | 1 when the last sync run succeeded, 0 when it failed. |
| `resource_updater_sync_last_run_timestamp_seconds` | gauge | — | Unix time the last sync run finished. |
| `resource_updater_sync_last_success_timestamp_seconds` | gauge | — | Unix time the last SUCCESSFUL sync run finished (kept across failed runs). |
| `resource_updater_sync_run_duration_seconds` | gauge | — | Wall-clock duration of the last sync run. |
| `resource_updater_sync_phase_duration_seconds` | gauge | `phase` | Duration of a phase of the last run. |
| `resource_updater_sync_namespaces` | gauge | — | Opted-in namespaces seen by the last run. |
| `resource_updater_sync_workloads_discovered` | gauge | `namespace` | Workloads discovered per namespace in the last run. |
| `resource_updater_sync_workloads` | gauge | `namespace`, `outcome`, `reason` | Workloads by outcome (updated \| unchanged \| held \| skipped \| error) and reason in the last run. |
| `resource_updater_sync_hpa_workloads` | gauge | `namespace`, `outcome` | Workloads whose HPA-aware step ran, by outcome (`unchanged`, `adjusted`, `bounded`, `clamped`, `raised_for_headroom`, `scale_out_floor`, `saturated_increase`, `skipped`, `unusable`, `held_unknown`, `other`; a fixed vocabulary) in the last run. Workloads with no autoscaler in play are not counted. |
| `resource_updater_sync_clamps_fired` | gauge | `namespace`, `stage` | Containers whose recommendation was changed by a guard/clamp stage in the last run. |
| `resource_updater_sync_safety_signals` | gauge | `namespace`, `signal`, `result` | Containers an opt-in safety feature evaluated in the last run. `signal` is `mem_peak` (`raised`, `covered`, `no_data`, `not_applicable`), `near_miss` (`bumped`, `covered`, `below_threshold`, `deduplicated`, `superseded`, `no_signal`, `suppressed`, `not_applicable`), `oom_floor_decay` or `throttle_floor_decay` (`stepped`, `removed`, `waiting`, `no_event_time`, `not_applicable`), `cpu_throttle` (`bumped`, `covered`, `at_ceiling`, `below_threshold`, `insufficient_samples`, `no_signal`, `no_limit`, `low_usage`, `capped`, `suppressed`, `not_applicable`). A fixed vocabulary per signal; anything else counts as `other`. A feature that is off counts nothing. |
| `resource_updater_sync_namespace_issues` | gauge | `namespace`, `issue` | Namespaces where discovery, the live-CR read or Prometheus queries failed in the last run. |
| `resource_updater_sync_prometheus_queries` | gauge | `kind`, `result` | Prometheus instant queries issued in the last run. |
| `resource_updater_sync_prometheus_query_duration_seconds` | histogram | `kind` | Prometheus instant query latency in the last run. |
| `resource_updater_sync_writeback_duration_seconds` | gauge | `mode` | Duration of the write-back step (gitops \| direct). |
| `resource_updater_sync_writeback_result` | gauge | `mode`, `outcome` | Write-back outcome of the last run (1 on the label that applies). |
| `resource_updater_sync_git_operations` | gauge | `op`, `outcome` | Git/MR operations in the last run by operation and outcome. |
| `resource_updater_sync_git_operation_duration_seconds` | histogram | `op` | Git/MR operation latency in the last run. |
| `resource_updater_sync_apply_results` | gauge | `result` | Direct-mode ResourceOverride results in the last run (applied \| unchanged \| failed \| deleted \| owner_conflicts). |

Workload outcomes: `updated` (the recommendation differs from the live
ResourceOverride, or none exists yet), `unchanged`, `held` (the committed values
were kept: by a sample-quality gate, reason `restarts`, `insufficient-data` or
`no-restart-signal`, or by the apply-threshold deadband, reason `apply_threshold`),
`skipped` (reasons
`annotation_skip`, `cr_name_too_long`, `bounds_conflict`,
`all_containers_skipped`, `no_prometheus_data`, `empty_resources`, `no_containers`) and `error`
(`prometheus_query_failed`: every container's queries failed; `workload_error`: the
workload's overrides could not be resolved or its computation raised, so it was
skipped and kept as a dry-run placeholder). `skipped` also
covers `empty_resources` (the pipeline left a container with neither requests nor
limits). Guard stages
counted by `clamps_fired` are the stage names of the decision record below.
`prometheus_queries.kind` is `cpu_request`, `cpu_limit`, `mem_request`,
`mem_limit`, `restarts`, `cpu_samples` or `mem_samples`, plus, only with the
[safety features](#memory-safety) on, `mem_peak`, `mem_peak_samples`, `mem_near_miss`,
`mem_near_miss_time`, `mem_near_miss_limit`, `cpu_limit_running`, `cpu_throttle`,
`cpu_throttle_samples` or `cpu_throttle_usage`, and, only with `hpaMode: adjust`,
`cpu_load`, `cpu_peak` or `hpa_max_replicas`; `result` is `ok`,
`empty` (no series) or `error`. Git operations are named by subcommand
(`clone`, `commit`, `push`, ...) plus `mr`; their arguments are never recorded.

#### Per-container decision gauges

Off by default: one series per container, per resource, per gauge.
`resource` is `cpu` or `memory`; `unit` is `core` or `byte` and the values are
in that unit. Publishing is capped at `KRU_METRICS_PER_CONTAINER_MAX`
**containers** per run (both resources of a kept container stay together), in
namespace/workload/container order; the rest are dropped with a warning.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `resource_updater_container_current_request` | gauge | `namespace`, `workload`, `container`, `resource`, `unit` | Request pods are admitted with today (live ResourceOverride). cpu in cores, memory in bytes. |
| `resource_updater_container_current_limit` | gauge | `namespace`, `workload`, `container`, `resource`, `unit` | Limit pods are admitted with today (live ResourceOverride). |
| `resource_updater_container_prometheus_request_raw` | gauge | `namespace`, `workload`, `container`, `resource`, `unit` | Raw request percentile from Prometheus, before margin, bounds and guards. |
| `resource_updater_container_prometheus_limit_raw` | gauge | `namespace`, `workload`, `container`, `resource`, `unit` | Raw limit maximum from Prometheus, before margin, bounds and guards. |
| `resource_updater_container_recommended_request` | gauge | `namespace`, `workload`, `container`, `resource`, `unit` | Request this run decided on, after every guard. |
| `resource_updater_container_recommended_limit` | gauge | `namespace`, `workload`, `container`, `resource`, `unit` | Limit this run decided on, after every guard. |
| `resource_updater_container_request_delta_ratio` | gauge | `namespace`, `workload`, `container`, `resource`, `unit` | recommended / current - 1 for the request. |
| `resource_updater_container_limit_delta_ratio` | gauge | `namespace`, `workload`, `container`, `resource`, `unit` | recommended / current - 1 for the limit. |
| `resource_updater_container_oom_bump_applied` | gauge | `namespace`, `workload`, `container` | 1 when an OOM bump raised this container's memory in the last run. |

### Traces

OpenTelemetry spans, exported over OTLP/HTTP when an endpoint is set. A span
tree per sync run, one root span per admission request in the webhook:

```
kru.sync.run                          kru.run_id, kru.outcome, kru.writeback.mode, counts
  kru.sync.discovery | kru.sync.recommend | kru.sync.result      the log phases
    kru.sync.namespace                k8s.namespace.name
      kru.sync.workload               k8s.workload.name/kind, kru.outcome, kru.reason
        kru.prometheus.query          db.system=prometheus, db.statement (the PromQL),
                                      kru.query.kind/series/result/duration_ms
    kru.writeback.gitops | kru.writeback.direct       kru.outcome
      kru.git.<clone|commit|push|...>                 argv is never recorded (it can carry a token)
      kru.git.mr
kru.webhook.admission                 k8s.namespace.name, k8s.pod.name, kru.outcome, kru.reason,
                                      kru.override.matched/names, kru.patch.ops
```

Nothing is propagated from or to outside callers: admission spans are roots.
`service.name` defaults to `kube-resource-updater-sync` / `-webhook`;
`service.version` and `k8s.namespace.name` are set by the chart. A busy
cluster's webhook should sample (`observability.otel.tracesSampler`,
for example `parentbased_traceidratio` with `tracesSamplerArg: "0.1"`).

### Log correlation

In `LOG_FORMAT=json`, every line of a sync run carries `run_id` (also logged
once as `[run] id=...`), and every line written while a span is active carries
`trace_id` and `span_id`. The run ends with one `[run-summary]` line (status,
duration, outcome counts, query counts). The text format is unchanged.

### Decision records

One structured log line per container **per resource** per run, enabled with
`observability.decisionRecords.enabled` (`KRU_DECISION_RECORDS=true`), best with
`config.logFormat: json`. It captures every input, every guard that ran in
order with the value before and after it, and the final value, so a later tuning
pass can read one row per decision without joining anything. Identity fields are
top-level so a log pipeline can label on them: `namespace`, `workload`,
`container`, `resource`, plus `run_id`, `trace_id` and `span_id` added by the
logger.

Schema `kru.decision/v1`. All numbers are in the record's `unit`: `m` (millicores)
for `cpu`, `By` (bytes) for `memory`.

| Field | Meaning |
|---|---|
| `schema`, `namespace`, `workload`, `kind`, `container`, `resource`, `unit` | Identity |
| `outcome` | `emitted` (a value was produced), `held` (a sample-quality gate or the apply-threshold deadband kept the committed values), `omitted` (nothing produced), `error` (the workload's computation raised) |
| `reason` | For `held`: `restarts`, `insufficient-data`, `no-restart-signal`, `apply_threshold`. For `omitted`: `no_prometheus_data`, `prometheus_query_failed`, `health_hold_no_committed_cr`, `empty_resources`. For `error`: `workload_error` |
| `error` | The exception type when `outcome` is `error` (never its message, which can carry a secret), else `null` |
| `changed` | This resource's emitted values differ from the live CR (or none exists) |
| `current_request`, `current_limit` | What pods are admitted with now (live ResourceOverride); `null` on a first write, when there is no CR yet |
| `baseline_request`, `baseline_limit`, `baseline_source` | What the change is measured against: the live ResourceOverride (`live_cr`), else the values of the pod template the container runs with today (`template`), else nothing (`none`, both values `null`). Equal to `current_*` whenever a CR exists |
| `prometheus_request_raw`, `prometheus_limit_raw` | The percentile / maximum from Prometheus before margin, bounds and guards |
| `recommended_request`, `recommended_limit` | The final value after every guard |
| `request_delta_ratio`, `limit_delta_ratio` | `recommended / baseline - 1`; `null` when there is no baseline, or nothing was recommended |
| `oom_bump_applied` | `true` when an OOM bump raised the memory limit this run (memory records only) |
| `config` | The effective settings this decision used for this resource (percentile, windows, margins, bounds, multiplier, `oom_*`, `cooldown_hours`, `max_change_percent`, ...), after the helm < namespace < workload merge; it follows the config, so settings added later appear here without a schema change |
| `flags` | `grow_only`, `shrink_only`, `dry_run`, `create_mr`, `writeback_mode` |
| `inputs.goal` | The goal preset in force for this resource (`savings`, `balanced`, `reliability` or `null`) and the `percentile` and `request_margin` it resolved to |
| `inputs.prometheus` | `raw`, `after_margin` and the `margins` applied |
| `inputs.health` | The sample-quality gate's facts: `restarts`, `max_restarts`, `restart_window`, `restart_signal`, `cpu_samples`/`cpu_expected`, `mem_samples`/`mem_expected`, `min_sample_coverage` (sample coverage), and whether it `held` |
| `inputs.current`, `inputs.template` | Live CR values; the pod template's values at discovery |
| `inputs.oom` | `prior_floor_bytes`, the fresh `event` (trap limit, finished_at, `kind`: `oom` or `near-miss`) and the `bump` applied (memory only) |
| `inputs.safety` | What the opt-in safety features measured and decided: `mem_peak` (window, margin, `peak_bytes`, `bound_bytes`, `samples` / `expected` / `coverage`, `result`) and `near_miss` (threshold, `ratio`, time, limit in force, `result`) on the memory record; `cpu_throttle` (threshold, `ratio_p95`, `samples`, `running_limit_m`, `target_m`, `result`) on the cpu record. Absent when none is on |
| `inputs.queries` | The Prometheus queries behind this container: `kind`, `result`, `series`, `duration_ms` (the PromQL itself is on the trace span) |
| `stages[]` | Every pipeline stage **in execution order**: `{stage, evaluated, fired, before, after, detail}`. `before`/`after` are `{request, limit}`. `evaluated: false` means the stage did not apply (feature off, or the path skipped it) |
| `emitted` | The `{request, limit}` strings written to the CR, or `null` |

Stages, always listed in this order (the numbers are the steps of the
[operation order](#step-6--grow-only--shrink-only-modes)): `health_gate` (0,
sample-quality gate), `source` (1, where the starting values came from:
`prometheus`, `cooldown`, `health_hold`, `cold_start_oom` or `target`),
`bounds_initial` (1, floors, ceilings and rounding applied to the Prometheus
value), `limit_policy_seed` (1b, `keepLimits` / `raiseLimitsIfNeeded` start the
limit from the pod template), `mem_near_miss` (2a, a soft OOM from a near-miss; `fired` is a verdict, memory only),
`oom_bump` (2), `oom_floor_decay` (3a, the sticky floor stepping down; a verdict, memory only), `oom_floor` (3, sticky floor),
`mem_peak_floor` (3b, the long peak window's floor on the memory limit), `cpu_throttle_bump` (3c, a throttle bump of the CPU limit; a verdict, not FIRED when the pipeline took the bump back),
`cpu_throttle_decay` (3d, a verdict) and `cpu_throttle_floor` (3e, the sticky throttle floor), all opt-in and listed
as not evaluated for the resource they do not concern,
`grow_shrink` (4, `growOnly` / `shrinkOnly` against the live CR), `max_change`
(4b, `maxChangePercent`; `detail.safety_floors_kept` when a peak or throttle floor held against the cap), `ceilings_final` and `floors_final` (5, ceilings then
floors re-applied, also to values kept from the live CR; hard invariants win over
policy), `limit_policy` (5a, the limit policy's last word on the limit),
`limit_covers_request` (5a', `limit >= request`), `cpu_limit_policy` (5b,
`emitCpuLimits: false`), `limit_passthrough` (limits the policy keeps from the
pod template are not emitted), `hpa` (6b, the HPA-aware step: `detail.action` is one of `adjusted`, `bounded`, `clamped`, `raised_for_headroom`, `scale_out_floor`, `saturated_increase`, `unchanged`, `skipped`, `unusable`, `held_unknown` with a `reason` code; per metric the target and the anchor in and out, and for a cpu metric under the scale-out floor `scale_out_max` and `scale_out_floor`, under the burst-peak check `peak` and `peak_request`; not evaluated without an autoscaler or with `hpaMode: ignore`) and `apply_threshold` (7, the workload-wide
deadband: `fired` means the live values were kept, `detail.reason` says why; the
container is then `held` / `apply_threshold`). A stage added by a later feature
appears after these, in call order; a value that moves after the last recorded
stage is reported as `post_pipeline`, which none of the stages above ever needs.

Example (cpu, trimmed): Prometheus asks for 1000m (909m raw plus the 10%
margin) but `maxChangePercent: 50` holds the move to 600m:

```json
{"schema":"kru.decision/v1","namespace":"acme","workload":"api","kind":"Deployment","container":"web",
 "resource":"cpu","unit":"m","outcome":"emitted","reason":null,"changed":true,
 "current_request":400,"current_limit":800,"baseline_request":400,"baseline_limit":800,"baseline_source":"live_cr",
 "prometheus_request_raw":909,"prometheus_limit_raw":3636,
 "recommended_request":600,"recommended_limit":1200,"request_delta_ratio":0.5,"limit_delta_ratio":0.5,
 "inputs":{"prometheus":{"raw":{"request":909,"limit":3636},"after_margin":{"request":1000,"limit":4000},
   "margins":{"request":0.1,"limit":0.1}},"current":{"request":400,"limit":800}},
 "stages":[
  {"stage":"health_gate","evaluated":true,"fired":false},
  {"stage":"source","evaluated":true,"fired":true,"after":{"request":1000,"limit":4000},"detail":{"source":"prometheus"}},
  {"stage":"bounds_initial","evaluated":true,"fired":false,"before":{"request":1000,"limit":4000},"after":{"request":1000,"limit":4000}},
  {"stage":"oom_bump","evaluated":false,"fired":false}, {"stage":"oom_floor","evaluated":false,"fired":false},
  {"stage":"grow_shrink","evaluated":false,"fired":false},
  {"stage":"max_change","evaluated":true,"fired":true,"before":{"request":1000,"limit":4000},"after":{"request":600,"limit":1200},"detail":{"percent":50}},
  {"stage":"floors_final","evaluated":true,"fired":false,"before":{"request":600,"limit":1200},"after":{"request":600,"limit":1200}},
  {"stage":"cpu_limit_policy","evaluated":false,"fired":false}],
 "emitted":{"request":"600m","limit":"1200m"}}
```

```logql
# Decisions that moved a request by more than 30%
{app="kube-resource-updater"} | json | tag="decision" | request_delta_ratio > 0.3 or request_delta_ratio < -0.3
# Everything one run did to one workload
{app="kube-resource-updater"} | json | run_id="<id>" | workload="api"
```

### `explain`

`explain` answers "why this recommendation?" for one workload without opening
a merge request or querying by hand. It runs the sync's own computation read-only
(workload discovery, annotation resolution, the live-CR baseline, the OOM scan
and the full guard pipeline) and prints the decision record in human form. It
writes nothing: no git, no apply, no status patch, no event, and it starts no
telemetry run.

```bash
python main.py explain acme/api            # or: python main.py sync --explain acme/api
python main.py explain acme/statefulset/api   # when two kinds share the name
python main.py explain acme/api --json     # the raw decision records, one per line
```

It needs the same configuration as a sync (`CONFIG_FILE` with
`config.prometheusUrl`, see [Running locally](#running-locally)), read access to
the cluster through your kubeconfig, and a reachable Prometheus. Exit codes:
`0` printed, `1` workload not found or ambiguous, `2` bad target. A namespace
that is not opted in is still computed, with a warning. It also says whether a
change of the workload's CR restarts its pods (auto-rollout machinery on, and
the workload opted in, with the layer that decided); `--json` prints only the
decision records, without that line. Output (abridged):

```
kube-resource-updater explain: acme/api (Deployment)
Auto-rollout: not enabled for this workload (no annotation; release default webhook.autoRollout.defaultEnabled); pods pick up new values on next restart (annotate Namespace or workload with kube-resource-updater.autoRollout: "true")
Container web
  cpu (millicores)
    live CR          request 400m  limit 800m
    Prometheus raw   request 909m (p90 over 3d)  limit 3636m (max over 7d)
    after margin     request 1000m (+10%)  limit 4000m (+10%)
    guards, in order:
      health_gate       passed
      source            prometheus: request 1000m  limit 4000m
      bounds_initial    no change
      ...
      max_change        FIRED  request 1000m -> 600m; limit 4000m -> 1200m   (percent=50.0)
      floors_final      no change
      ...
    result           request 600m  limit 1200m  [emitted, changed vs live CR]  written: request/limit = 600m / 1200m
```

---

## JSON log fields reference

When `LOG_FORMAT=json`, every log line is a JSON object. The baseline fields
(`timestamp`, `level`, `logger`, `message`) appear on every line. The
formatter additionally surfaces two computed fields when applicable —
both let Loki / ELK / Splunk consumers filter on event categories without
regex-parsing the message body:

| Field | When emitted | Value |
|---|---|---|
| `tag`   | Any line whose message starts with `[<word>]` (e.g. `[OK]`, `[oom-bump]`, `[DRY RUN]`). | The bracketed token without brackets — `"OK"`, `"oom-bump"`, `"DRY RUN"`. The message body keeps the bracketed form. |
| `phase` | Any line emitted inside a `phase_ctx(...)` block in `main.cmd_sync`. | One of `"discovery"`, `"recommend"`, `"result"`. |
| `run_id` | Every line of a sync run. | A short random id, the same for the whole run (also logged once as `[run] id=...`). |
| `trace_id`, `span_id` | Lines written while an OpenTelemetry span is active (tracing on). | 32 / 16 hex characters; paste into your trace backend. |

Per-event `extra={...}` fields:

| Event | Extra fields |
|---|---|
| Prometheus discovered | `prometheus_url`, `discovery_method` |
| Namespace listed for sync | `namespace`, `workload_count` |
| Workload skipped | `namespace`, `workload`, `status: "skip"`, `reason` |
| Workload delta line | `namespace`, `workload`, `container`, `req_cpu`, `req_mem`, `lim_cpu`, `lim_mem` |
| Namespace CR file acknowledged | `namespace`, `cr_path`, `status: "ok"` |
| OOM event detected | `namespace`, `workload`, `container`, `finished_at`, `trap_limit_bytes` |
| MR opened | `mr_url`, `source_branch`, `target_branch`, `namespaces`, `mode: "mr"` |
| Direct push | `files_changed`, `files_deleted`, `namespaces`, `repo_url`, `branch`, `mode: "direct"` |
| MR metadata | `assignees`, `reviewers`, `labels`, `squash` |
| Sync summary | `namespace_count`, `workload_count` |
| Run summary (`[run-summary]`) | `status`, `duration_seconds`, `namespaces`, `workloads_discovered`, `workload_outcomes`, `prometheus_queries`, `prometheus_query_errors` |
| Decision record (`[decision]`, opt-in) | the full record, top-level: see [Decision records](#decision-records) |

Example Loki queries:

```logql
# All workloads skipped this sync (with the reason)
{job="kube-resource-updater"} | json | status="skip"

# Which discovery method is being used for Prometheus
{job="kube-resource-updater"} | json | discovery_method!=""

# All MR URLs opened
{job="kube-resource-updater"} | json | tag="OK" | mode="mr"

# All OOM bumps applied
{job="kube-resource-updater"} | json | tag="oom-bump"

# Per-workload delta on a specific container
{job="kube-resource-updater"} | json
  | namespace="my-app" | container="cache"
  | line_format "{{.req_cpu}} cpu, {{.req_mem}} mem"

# All lines emitted during the recommend phase
{job="kube-resource-updater"} | json | phase="recommend"
```
