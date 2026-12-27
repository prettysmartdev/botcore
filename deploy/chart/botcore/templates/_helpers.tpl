{{/*
The name of everything in the release. The operator makes more names from that of a
Botcore, so it has 43 characters at most.
*/}}
{{- define "botcore.fullname" -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 43 | trimSuffix "-" -}}
{{- else if contains $name .Release.Name -}}
{{- .Release.Name | trunc 43 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 43 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* The labels that select pods. Called with (list $ "server"). */}}
{{- define "botcore.selector" -}}
{{- $root := index . 0 -}}
app.kubernetes.io/name: botcore
app.kubernetes.io/instance: {{ include "botcore.fullname" $root }}
app.kubernetes.io/component: {{ index . 1 }}
{{- end -}}

{{/* The labels of a resource. Called with (list $ "server"). */}}
{{- define "botcore.labels" -}}
{{- $root := index . 0 -}}
{{ include "botcore.selector" . }}
app.kubernetes.io/part-of: botcore
app.kubernetes.io/version: {{ default $root.Chart.AppVersion $root.Values.image.tag | trunc 63 | regexFind "[A-Za-z0-9](.*[A-Za-z0-9])?" | quote }}
app.kubernetes.io/managed-by: {{ $root.Release.Service }}
helm.sh/chart: {{ printf "%s-%s" $root.Chart.Name $root.Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end -}}

{{/* Called with (list $image $defaultTag). */}}
{{- define "botcore.imageOf" -}}
{{- $image := index . 0 -}}
{{- printf "%s:%s" $image.repository (default (index . 1) $image.tag) -}}
{{- with $image.digest }}@{{ . }}{{ end -}}
{{- end -}}

{{- define "botcore.image" -}}
{{- include "botcore.imageOf" (list .Values.image .Chart.AppVersion) -}}
{{- end -}}

{{- define "botcore.bus" -}}
{{- if .Values.bus -}}
{{- .Values.bus -}}
{{- else if and .Values.pooler.enabled (eq .Values.pooler.mode "transaction") -}}
poll
{{- else -}}
postgres
{{- end -}}
{{- end -}}

{{- define "botcore.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "botcore.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/* The Secret with botcore's certificate, or nothing. */}}
{{- define "botcore.tlsSecret" -}}
{{- if .Values.certificate.enabled -}}
{{- printf "%s-tls" (include "botcore.fullname" .) -}}
{{- else -}}
{{- .Values.tls.existingSecret -}}
{{- end -}}
{{- end -}}

{{- define "botcore.minReadySeconds" -}}
{{- $l := .Values.lifecycle -}}
{{- if kindIs "invalid" $l.minReadySeconds -}}
{{- add $l.drainDelaySeconds $l.stopTimeoutSeconds $l.preStopSleepSeconds -}}
{{- else -}}
{{- int $l.minReadySeconds -}}
{{- end -}}
{{- end -}}

{{- define "botcore.gracePeriodSeconds" -}}
{{- $l := .Values.lifecycle -}}
{{- if kindIs "invalid" $l.terminationGracePeriodSeconds -}}
{{- add $l.drainDelaySeconds $l.stopTimeoutSeconds $l.preStopSleepSeconds 5 -}}
{{- else -}}
{{- int $l.terminationGracePeriodSeconds -}}
{{- end -}}
{{- end -}}

{{- define "botcore.maxReplicas" -}}
{{- if .Values.autoscaling.enabled -}}{{ int .Values.autoscaling.maxReplicas }}{{- else -}}{{ int .Values.replicas }}{{- end -}}
{{- end -}}

{{/*
The connections that one pod has at most: its pool, those of live readers and one more
for them, and two for the bus. aspec/devops/operations.md says the same.
*/}}
{{- define "botcore.connectionsPerPod" -}}
{{- $pool := int .Values.database.poolSize -}}
{{- $catchUps := max (div $pool 2) 2 -}}
{{- if not (kindIs "invalid" .Values.database.catchUps) }}{{ $catchUps = int .Values.database.catchUps }}{{ end -}}
{{- add $pool $catchUps 1 (ternary 2 0 (eq (include "botcore.bus" .) "postgres")) -}}
{{- end -}}

{{/*
The pods that can have connections at once. During a rolling update there are maxSurge
new ones besides those that are wanted, and as many that are still stopping:
minReadySeconds keeps the next ones from being stopped before those are gone.
*/}}
{{- define "botcore.maxPods" -}}
{{- $l := .Values.lifecycle -}}
{{- add (include "botcore.maxReplicas" .) $l.maxSurge $l.maxSurge $l.maxUnavailable -}}
{{- end -}}

{{- define "botcore.podSecurityContext" -}}
runAsNonRoot: true
runAsUser: 65532
runAsGroup: 65532
fsGroup: 65532
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "botcore.securityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end -}}

{{/*
The variables that say how to get at the database. Called with (list $ $key).
*/}}
{{- define "botcore.databaseEnv" -}}
{{- $v := (index . 0).Values -}}
- name: BOTCORE_DATABASE_URL
  valueFrom:
    secretKeyRef:
      name: {{ $v.database.existingSecret.name }}
      key: {{ index . 1 }}
{{- with $v.database.schema }}
- name: PGOPTIONS
  value: {{ printf "-c search_path=%s" . | quote }}
{{- end }}
{{- if $v.database.caSecret.name }}
- name: PGSSLROOTCERT
  value: /etc/botcore/database-ca/ca.crt
{{- end }}
{{- end -}}

{{/*
More variables, which come from several values. In operator mode they are the field env
of the Botcore.
*/}}
{{- define "botcore.moreEnv" -}}
{{- $v := .Values -}}
- name: BOTCORE_METRICS_TENANT_LABELS
  value: {{ $v.metrics.tenantLabels | quote }}
{{- range $name, $value := $v.settings }}
- name: {{ $name }}
  {{- /* Helm reads every number as one with a fraction. */}}
  value: {{ (and (kindIs "float64" $value) (eq (floor $value) $value)) | ternary (int64 $value) $value | quote }}
{{- end }}
{{- if $v.telemetry.endpoint }}
{{- if not $v.telemetry.traces }}
- name: OTEL_TRACES_EXPORTER
  value: none
{{- end }}
{{- if not $v.telemetry.metrics }}
- name: OTEL_METRICS_EXPORTER
  value: none
{{- end }}
{{- if not (kindIs "invalid" $v.telemetry.sampleRatio) }}
- name: OTEL_TRACES_SAMPLER
  value: parentbased_traceidratio
- name: OTEL_TRACES_SAMPLER_ARG
  value: {{ $v.telemetry.sampleRatio | quote }}
{{- end }}
{{- with $v.telemetry.resourceAttributes }}
{{- $pairs := list }}
{{- range $name, $value := . }}{{ $pairs = append $pairs (printf "%s=%s" $name (urlquery $value | replace "+" "%20")) }}{{ end }}
- name: OTEL_RESOURCE_ATTRIBUTES
  value: {{ join "," $pairs | quote }}
{{- end }}
{{- end }}
{{- with $v.extraEnv }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/* Where the DNS is, as a rule of a NetworkPolicy. */}}
{{- define "botcore.dnsEgress" -}}
- ports:
    - port: 53
      protocol: UDP
    - port: 53
      protocol: TCP
{{- end -}}

{{/* Where Postgres is. The pooler has its port in a value of its own. */}}
{{- define "botcore.databaseEgress" -}}
{{- $ports := list -}}
{{- range .Values.networkPolicy.databasePorts }}{{ $ports = append $ports (int .) }}{{ end -}}
{{- if .Values.pooler.enabled }}{{ $ports = append $ports (int .Values.pooler.port) }}{{ end -}}
- ports:
    {{- range uniq $ports }}
    - port: {{ . }}
      protocol: TCP
    {{- end }}
  {{- with .Values.networkPolicy.database }}
  to:
    {{- toYaml . | nindent 4 }}
  {{- end }}
{{- end -}}

{{/* Whether pods of this release run, as far as the cluster says. Else nothing. */}}
{{- define "botcore.migrateArgs" -}}
{{- $only := true -}}
{{- if eq .Values.migration.mode "always" -}}
{{- $only = false -}}
{{- else if eq .Values.migration.mode "auto" -}}
{{- $there := lookup "apps/v1" "Deployment" .Release.Namespace (include "botcore.fullname" .) -}}
{{- if $there -}}
{{- $only = false -}}
{{- range (lookup "v1" "Pod" .Release.Namespace "").items -}}
{{- $l := default dict .metadata.labels -}}
{{- if and (eq (get $l "app.kubernetes.io/name") "botcore") (eq (get $l "app.kubernetes.io/instance") (include "botcore.fullname" $)) (eq (get $l "app.kubernetes.io/component") "server") (not (has (default "" .status.phase) (list "Succeeded" "Failed"))) -}}
{{- $only = true -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if $only }}["migrate", "--only-new", "--wait", "60s", "--output", "/dev/termination-log"]{{ else }}["migrate", "--wait", "60s", "--output", "/dev/termination-log"]{{ end -}}
{{- end -}}

{{- define "botcore.databaseVolume" -}}
{{- with .Values.database.caSecret -}}
{{- if .name -}}
- name: database-ca
  secret:
    secretName: {{ .name }}
    items:
      - key: {{ .key }}
        path: ca.crt
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Which nodes the pods may be on. */}}
{{- define "botcore.placement" -}}
{{- with .Values.priorityClassName }}
priorityClassName: {{ . }}
{{- end }}
{{- with .Values.nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.affinity }}
affinity:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}
