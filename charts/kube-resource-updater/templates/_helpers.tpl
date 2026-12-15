{{/*
Expand the name of the chart.
*/}}
{{- define "kube-resource-updater.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "kube-resource-updater.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Chart label.
*/}}
{{- define "kube-resource-updater.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels — applied to every resource.
*/}}
{{- define "kube-resource-updater.labels" -}}
helm.sh/chart: {{ include "kube-resource-updater.chart" . }}
{{ include "kube-resource-updater.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- with .Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{/*
Selector labels — used in matchLabels.
*/}}
{{- define "kube-resource-updater.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kube-resource-updater.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Common annotations.
*/}}
{{- define "kube-resource-updater.annotations" -}}
{{- with .Values.commonAnnotations }}
{{- toYaml . }}
{{- end }}
{{- end }}

{{/*
ServiceAccount name.
*/}}
{{- define "kube-resource-updater.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "kube-resource-updater.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Image reference.
*/}}
{{- define "kube-resource-updater.image" -}}
{{- $registry := .Values.global.imageRegistry | default .Values.image.registry -}}
{{- $repository := .Values.image.repository -}}
{{- $separator := ":" -}}
{{- $termination := .Values.image.tag | default .Chart.AppVersion | toString -}}
{{- if .Values.image.digest }}
{{- $separator = "@" -}}
{{- $termination = .Values.image.digest -}}
{{- end }}
{{- printf "%s/%s%s%s" $registry $repository $separator $termination -}}
{{- end }}

{{/*
Image pull secrets.
*/}}
{{- define "kube-resource-updater.imagePullSecrets" -}}
{{- $pullSecrets := list }}
{{- range .Values.global.imagePullSecrets -}}
{{- $pullSecrets = append $pullSecrets (dict "name" .) -}}
{{- end }}
{{- range .Values.image.pullSecrets -}}
{{- $pullSecrets = append $pullSecrets (dict "name" .) -}}
{{- end }}
{{- if $pullSecrets }}
imagePullSecrets:
{{ toYaml $pullSecrets }}
{{- end }}
{{- end }}

{{/*
Git token Secret name — provider-agnostic.

Resolution order (first non-empty wins):
  1. git.existingSecret      → operator-managed Secret, referenced by name.
  2. git.token               → chart-rendered Secret at templates/secret.yaml
                               named `<fullname>-git`.
  3. gitlab.existingSecret   → deprecated alias, operator-managed Secret.
  4. gitlab.token            → deprecated alias, chart-rendered Secret named
                               `<fullname>-gitlab` (legacy name preserved so
                               an in-place upgrade does not orphan the Secret).

Both empty → returns empty; the CronJob env gate skips GIT_TOKEN injection.
*/}}
{{- define "kube-resource-updater.gitSecretName" -}}
{{- if .Values.git.existingSecret -}}
{{- .Values.git.existingSecret -}}
{{- else if .Values.git.token -}}
{{- printf "%s-git" (include "kube-resource-updater.fullname" .) -}}
{{- else if .Values.gitlab.existingSecret -}}
{{- .Values.gitlab.existingSecret -}}
{{- else if .Values.gitlab.token -}}
{{- printf "%s-gitlab" (include "kube-resource-updater.fullname" .) -}}
{{- end }}
{{- end }}

{{/*
Git token Secret key — provider-agnostic.

Prefers git.existingSecretKey when the new stanza is active; falls back to
gitlab.existingSecretKey for the deprecated alias path. Defaults to "token"
which matches both the chart-rendered Secret and the conventional key name.
*/}}
{{- define "kube-resource-updater.gitSecretKey" -}}
{{- if or .Values.git.existingSecret .Values.git.token -}}
{{- .Values.git.existingSecretKey | default "token" -}}
{{- else -}}
{{- .Values.gitlab.existingSecretKey | default "token" -}}
{{- end }}
{{- end }}

{{/*
GitHub App private-key Secret name.

  1. git.appPrivateKeySecret → operator-managed Secret, referenced by name.
  2. git.appPrivateKey       → chart-rendered Secret at templates/secret.yaml
                               named `<fullname>-git-app-key`.

Both empty → returns empty; the CronJob env gate skips the GITHUB_APP_PRIVATE_KEY
injection (App auth not in use).
*/}}
{{- define "kube-resource-updater.appKeySecretName" -}}
{{- if .Values.git.appPrivateKeySecret -}}
{{- .Values.git.appPrivateKeySecret -}}
{{- else if .Values.git.appPrivateKey -}}
{{- printf "%s-git-app-key" (include "kube-resource-updater.fullname" .) -}}
{{- end }}
{{- end }}

{{/*
GitLab token Secret name — DEPRECATED alias. Kept so templates that were
already using this helper continue to render correctly. Delegates to the
provider-agnostic helper.
*/}}
{{- define "kube-resource-updater.gitlabSecretName" -}}
{{- include "kube-resource-updater.gitSecretName" . -}}
{{- end }}

{{/*
GitLab token Secret key — DEPRECATED alias. Delegates to the
provider-agnostic helper.
*/}}
{{- define "kube-resource-updater.gitlabSecretKey" -}}
{{- include "kube-resource-updater.gitSecretKey" . -}}
{{- end }}

{{/*
Pod security context.
*/}}
{{- define "kube-resource-updater.podSecurityContext" -}}
{{- if .Values.podSecurityContext.enabled }}
securityContext:
  fsGroup: {{ .Values.podSecurityContext.fsGroup }}
  runAsUser: {{ .Values.podSecurityContext.runAsUser }}
  runAsGroup: {{ .Values.podSecurityContext.runAsGroup }}
  runAsNonRoot: {{ .Values.podSecurityContext.runAsNonRoot }}
  {{- with .Values.podSecurityContext.seccompProfile }}
  seccompProfile:
    type: {{ .type }}
  {{- end }}
{{- end }}
{{- end }}

{{/*
Container security context.
*/}}
{{- define "kube-resource-updater.containerSecurityContext" -}}
{{- if .Values.containerSecurityContext.enabled }}
securityContext:
  runAsNonRoot: {{ .Values.containerSecurityContext.runAsNonRoot }}
  runAsUser: {{ .Values.containerSecurityContext.runAsUser }}
  allowPrivilegeEscalation: {{ .Values.containerSecurityContext.allowPrivilegeEscalation }}
  readOnlyRootFilesystem: {{ .Values.containerSecurityContext.readOnlyRootFilesystem }}
  capabilities:
    drop:
    {{- toYaml .Values.containerSecurityContext.capabilities.drop | nindent 6 }}
{{- end }}
{{- end }}

{{/*
Affinity rules — presets take effect unless .Values.affinity is explicitly set.
Uses common.affinities.pods from bitnami/common when preset is configured.
*/}}
{{- define "kube-resource-updater.affinity" -}}
{{- if .Values.affinity }}
affinity:
  {{- toYaml .Values.affinity | nindent 2 }}
{{- else if or .Values.podAffinityPreset .Values.podAntiAffinityPreset .Values.nodeAffinityPreset.type }}
affinity:
  {{- if .Values.podAffinityPreset }}
  podAffinity:
    {{- include "common.affinities.pods" (dict "type" .Values.podAffinityPreset "component" "" "customLabels" .Values.podLabels "context" $) | nindent 4 }}
  {{- end }}
  {{- if .Values.podAntiAffinityPreset }}
  podAntiAffinity:
    {{- include "common.affinities.pods" (dict "type" .Values.podAntiAffinityPreset "component" "" "customLabels" .Values.podLabels "context" $) | nindent 4 }}
  {{- end }}
  {{- if .Values.nodeAffinityPreset.type }}
  nodeAffinity:
    {{- include "common.affinities.nodes" (dict "type" .Values.nodeAffinityPreset.type "key" .Values.nodeAffinityPreset.key "values" .Values.nodeAffinityPreset.values) | nindent 4 }}
  {{- end }}
{{- end }}
{{- end }}

{{/* ------------------------------------------------------------------ */}}
{{/* Webhook helpers                                                       */}}
{{/* ------------------------------------------------------------------ */}}

{{/*
Webhook resource name suffix. Kept short to leave room for the release prefix
within the 63-char DNS label limit. Uses "-webhook" so adjacent helm releases
(e.g. kube-resource-updater main + future test releases) don't collide.
*/}}
{{- define "kube-resource-updater.webhook.fullname" -}}
{{- printf "%s-webhook" (include "kube-resource-updater.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Webhook component label. Used in selectors and labels so the webhook Deployment
and its Pods are independently selectable from the CronJob's resources.
*/}}
{{- define "kube-resource-updater.webhook.selectorLabels" -}}
{{ include "kube-resource-updater.selectorLabels" . }}
app.kubernetes.io/component: webhook
{{- end -}}

{{- define "kube-resource-updater.webhook.labels" -}}
{{ include "kube-resource-updater.labels" . }}
app.kubernetes.io/component: webhook
{{- end -}}

{{/*
NOTE: `webhook.certName` and `webhook.dnsNames` helpers are not needed — the in-process cert
reconciler (src/webhook_cert.py) generates the serving cert at startup
and dials the apiserver to patch the MWC/VWC caBundle. The Secret name
and DNS SANs are computed inside the Python code from `POD_NAMESPACE`
+ the webhook fullname helper, not from chart templates.
*/}}

{{/*
Boolean normaliser: renders "true" or nothing, so `{{ if include "kube-resource-updater.bool" X }}`
branches the way the Python side parses the same value (`1` / `true` / `yes`, any case).
A bare `{{ if "false" }}` is truthy for a string, which is what `--set-string` and
quoted values produce, so every chart branch on a config boolean goes through this.
*/}}
{{- define "kube-resource-updater.bool" -}}
{{- if kindIs "string" . -}}
{{- if has (lower (trim .)) (list "1" "true" "yes") -}}true{{- end -}}
{{- else if . -}}true{{- end -}}
{{- end -}}

{{/*
Namespaces the webhook's namespaceSelector is restricted to, as a YAML list, or
nothing. Only with `webhook.restrictToSelectedNamespaces: true`; validate.yaml has
already required a plain (glob-free) `config.includeNamespaces` and
`config.defaultEnabled: false` by then.
*/}}
{{- define "kube-resource-updater.webhook.restrictedNamespaces" -}}
{{- if and (include "kube-resource-updater.bool" .Values.webhook.restrictToSelectedNamespaces) .Values.config.includeNamespaces -}}
{{- .Values.config.includeNamespaces | uniq | toYaml -}}
{{- end -}}
{{- end -}}

{{/*
The pod webhook's namespaceSelector as the MutatingWebhookConfiguration renders
it (same expressions, same order), as YAML. The in-place resizer receives it
(with the objectSelector) in WEBHOOK_IN_PLACE_RESIZE_SCOPE so it only resizes
pods admission would patch; a qa check compares it with the rendered MWC.
*/}}
{{- define "kube-resource-updater.webhook.podNamespaceSelector" -}}
{{- $exprs := list (dict "key" "kubernetes.io/metadata.name" "operator" "NotIn" "values" (list .Release.Namespace)) -}}
{{- with (include "kube-resource-updater.webhook.restrictedNamespaces" . | fromYamlArray) -}}
{{- $exprs = append $exprs (dict "key" "kubernetes.io/metadata.name" "operator" "In" "values" .) -}}
{{- end -}}
{{- range .Values.webhook.namespaceSelector.matchExpressions -}}
{{- $exprs = append $exprs . -}}
{{- end -}}
{{- range $k, $v := .Values.webhook.namespaceSelector.matchLabels -}}
{{- $exprs = append $exprs (dict "key" $k "operator" "In" "values" (list (toString $v))) -}}
{{- end -}}
{{- dict "matchExpressions" $exprs | toYaml -}}
{{- end -}}

{{/*
Webhook TLS mode: "self" (in-process cert reconciler, default) or
"existingSecret" (operator-provided kubernetes.io/tls Secret + chart caBundle).
*/}}
{{- define "kube-resource-updater.webhook.tlsMode" -}}
{{- (.Values.webhook.tls | default dict).mode | default "self" -}}
{{- end }}

{{/*
caBundle the webhook configurations carry. In existingSecret mode it is
webhook.tls.caBundle; in self mode only the legacy webhook.caBundle (empty by
default, so the in-process reconciler owns the field).
*/}}
{{- define "kube-resource-updater.webhook.caBundle" -}}
{{- if eq (include "kube-resource-updater.webhook.tlsMode" .) "existingSecret" -}}
{{- (.Values.webhook.tls).caBundle | default "" -}}
{{- else -}}
{{- .Values.webhook.caBundle | default "" -}}
{{- end -}}
{{- end }}

{{/*
Observability environment for one component. Call with
  (dict "ctx" . "component" "sync")   or   (dict "ctx" . "component" "webhook")
Emits container `env` list items (no indentation context: pipe through nindent),
or nothing at all when no signal is configured — so a default install carries
no OTEL_* / KRU_* variable.

OpenTelemetry uses the standard OTEL_* contract; the OTLP exporter in the image
is HTTP/protobuf only. Sync-only switches (Pushgateway, per-container gauges,
decision records) are never rendered for the webhook.
*/}}
{{- define "kube-resource-updater.observability.env" -}}
{{- $o := .ctx.Values.observability -}}
{{- $otel := $o.otel -}}
{{- if $otel.endpoint }}
- name: OBS_POD_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ $otel.endpoint | quote }}
- name: OTEL_EXPORTER_OTLP_PROTOCOL
  value: http/protobuf
{{- with $otel.serviceName }}
- name: OTEL_SERVICE_NAME
  value: {{ . | quote }}
{{- end }}
{{- $attrs := list (printf "service.version=%s" (.ctx.Chart.AppVersion | default "")) "k8s.namespace.name=$(OBS_POD_NAMESPACE)" }}
{{- range $k := keys ($otel.resourceAttributes | default dict) | sortAlpha }}
{{- $attrs = append $attrs (printf "%s=%v" $k (index $otel.resourceAttributes $k)) }}
{{- end }}
- name: OTEL_RESOURCE_ATTRIBUTES
  value: {{ join "," $attrs | quote }}
{{- if not $otel.traces.enabled }}
- name: OTEL_TRACES_EXPORTER
  value: none
{{- end }}
{{- if not $otel.metrics.enabled }}
- name: OTEL_METRICS_EXPORTER
  value: none
{{- end }}
{{- with $otel.tracesSampler }}
- name: OTEL_TRACES_SAMPLER
  value: {{ . | quote }}
{{- end }}
{{- with $otel.tracesSamplerArg }}
- name: OTEL_TRACES_SAMPLER_ARG
  value: {{ . | quote }}
{{- end }}
{{- with $otel.timeoutMs }}
- name: OTEL_EXPORTER_OTLP_TIMEOUT
  value: {{ . | quote }}
{{- end }}
{{- if $otel.headersSecret.name }}
- name: OTEL_EXPORTER_OTLP_HEADERS
  valueFrom:
    secretKeyRef:
      name: {{ $otel.headersSecret.name | quote }}
      key: {{ $otel.headersSecret.key | default "headers" | quote }}
{{- else if $otel.headers }}
{{- $hs := list }}
{{- range $k := keys $otel.headers | sortAlpha }}
{{- $hs = append $hs (printf "%s=%v" $k (index $otel.headers $k)) }}
{{- end }}
- name: OTEL_EXPORTER_OTLP_HEADERS
  value: {{ join "," $hs | quote }}
{{- end }}
{{- end }}
{{- if eq .component "sync" }}
{{- with $o.pushgateway }}
{{- if .url }}
- name: KRU_PUSHGATEWAY_URL
  value: {{ .url | quote }}
- name: KRU_PUSHGATEWAY_JOB
  value: {{ .job | default "kube-resource-updater" | quote }}
- name: KRU_PUSHGATEWAY_TIMEOUT_SECONDS
  value: {{ .timeoutSeconds | default 5 | quote }}
{{- /*
Grouping key of the run's group on the gateway. Always release name + release
namespace, so two installs (or two clusters pushing to one gateway) never replace
each other's metrics; `cluster` and free-form `grouping` labels are added on top.
`release_namespace` (not `namespace`): a grouping label may not clash with a
metric label, and the sync's metrics have a `namespace` label.
*/ -}}
{{- $g := dict "release" $.ctx.Release.Name "release_namespace" $.ctx.Release.Namespace }}
{{- with .cluster }}{{- $_ := set $g "cluster" . }}{{- end }}
{{- range $k, $v := .grouping }}{{- $_ := set $g $k $v }}{{- end }}
{{- $gs := list }}
{{- range $k := keys $g | sortAlpha }}
{{- $gs = append $gs (printf "%s=%v" $k (index $g $k)) }}
{{- end }}
- name: KRU_PUSHGATEWAY_GROUPING
  value: {{ join "," $gs | quote }}
{{- if .existingSecret }}
- name: KRU_PUSHGATEWAY_USERNAME
  valueFrom:
    secretKeyRef:
      name: {{ .existingSecret | quote }}
      key: {{ .usernameKey | default "username" | quote }}
- name: KRU_PUSHGATEWAY_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ .existingSecret | quote }}
      key: {{ .passwordKey | default "password" | quote }}
{{- end }}
{{- end }}
{{- end }}
{{- if $o.metrics.perContainer.enabled }}
- name: KRU_METRICS_PER_CONTAINER
  value: "true"
- name: KRU_METRICS_PER_CONTAINER_MAX
  value: {{ ternary 2000 ($o.metrics.perContainer.maxSeries | int) (kindIs "invalid" $o.metrics.perContainer.maxSeries) | quote }}
{{- end }}
{{- if $o.decisionRecords.enabled }}
- name: KRU_DECISION_RECORDS
  value: "true"
{{- end }}
{{- end }}
{{- end }}

{{/*
Optional scaler adapters (src/hpa_adapters.py): id -> the API resource the
adapter reads (sync RBAC) and the webhook intercepts. Nothing here is on by
default; `config.hpaAdapters` lists the ids to enable. Add a scaler by adding
an entry here and an adapter in the code.
*/}}
{{- define "kube-resource-updater.hpa.adapters" -}}
keda:
  group: keda.sh
  version: v1alpha1
  resource: scaledobjects
{{- end }}

{{/*
`config.hpaAdapters` as a YAML list of lower-cased ids. Accepts a list or a
comma-separated string, like the runtime (`config.py` parses both).
*/}}
{{- define "kube-resource-updater.hpa.adapterIds" -}}
{{- $raw := (.Values.config).hpaAdapters | default list -}}
{{- $ids := list -}}
{{- if kindIs "string" $raw -}}
{{- $raw = splitList "," $raw -}}
{{- end -}}
{{- range $raw -}}
{{- $id := . | toString | trim | lower -}}
{{- if $id -}}
{{- $ids = append $ids $id -}}
{{- end -}}
{{- end -}}
{{- $ids | toYaml -}}
{{- end }}

{{/*
The enabled adapters as a YAML list of {id, group, version, resource}.
*/}}
{{- define "kube-resource-updater.hpa.enabledAdapters" -}}
{{- $table := include "kube-resource-updater.hpa.adapters" . | fromYaml -}}
{{- $out := list -}}
{{- range (include "kube-resource-updater.hpa.adapterIds" . | fromYamlArray) -}}
{{- $spec := get $table . -}}
{{- if $spec -}}
{{- $out = append $out (merge (dict "id" .) $spec) -}}
{{- end -}}
{{- end -}}
{{- $out | toYaml -}}
{{- end }}
