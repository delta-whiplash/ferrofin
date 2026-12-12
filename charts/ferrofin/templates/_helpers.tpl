{{/* Chart name, overridable. */}}
{{- define "ferrofin.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Fully-qualified app name. */}}
{{- define "ferrofin.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "ferrofin.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "ferrofin.labels" -}}
helm.sh/chart: {{ include "ferrofin.chart" . }}
{{ include "ferrofin.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "ferrofin.selectorLabels" -}}
app.kubernetes.io/name: {{ include "ferrofin.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/* Name of the service account to use. */}}
{{- define "ferrofin.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "ferrofin.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
The database the app runs on: `sqlite` (single process) or `postgres` (HA).
*/}}
{{- define "ferrofin.databaseType" -}}
{{- .Values.database.type | default "sqlite" -}}
{{- end -}}

{{/*
Fails the render for a combination that cannot work.
*/}}
{{- define "ferrofin.validate" -}}
{{- $db := include "ferrofin.databaseType" . -}}
{{- if and (ne $db "sqlite") (ne $db "postgres") -}}
{{- fail (printf "database.type must be sqlite or postgres, not %q" $db) -}}
{{- end -}}
{{- if and (gt (int .Values.replicaCount) 1) (ne $db "postgres") -}}
{{- fail "replicaCount > 1 requires database.type: postgres: SQLite is single-process and two pods must never write one database file (HA-17)" -}}
{{- end -}}
{{- if and (gt (int .Values.replicaCount) 1) (ne .Values.strategy.type "RollingUpdate") -}}
{{- fail "replicaCount > 1 requires strategy.type: RollingUpdate" -}}
{{- end -}}
{{- if and (gt (int .Values.replicaCount) 1) (not .Values.persistence.transcode.enabled) (not .Values.persistence.transcode.existingClaim) -}}
{{- fail "replicaCount > 1 requires the shared transcode volume (persistence.transcode)" -}}
{{- end -}}
{{- if and (gt (int .Values.replicaCount) 1) .Values.persistence.config.enabled (not .Values.persistence.config.existingClaim) (ne .Values.persistence.config.accessMode "ReadWriteMany") -}}
{{- fail "replicaCount > 1 requires persistence.config.accessMode: ReadWriteMany (every pod mounts the data volume)" -}}
{{- end -}}
{{- if eq $db "postgres" -}}
{{- if not (or .Values.database.postgres.existingSecret .Values.database.postgres.url) -}}
{{- fail "database.type: postgres requires database.postgres.existingSecret (or url)" -}}
{{- end -}}
{{- end -}}
{{- end -}}
