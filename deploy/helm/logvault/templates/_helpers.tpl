{{- define "logvault.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "logvault.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name (include "logvault.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "logvault.labels" -}}
app.kubernetes.io/name: {{ include "logvault.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end -}}

{{- define "logvault.s3Endpoint" -}}
{{- if .Values.archive.s3.endpoint -}}
{{- .Values.archive.s3.endpoint -}}
{{- else if .Values.minio.enabled -}}
{{- printf "http://%s-minio:9000" (include "logvault.fullname" .) -}}
{{- else if eq .Values.archive.s3.authMode "oidc" -}}
{{- /* Empty endpoint selects the AWS S3 endpoint through the SDK default resolver. */ -}}
{{- "" -}}
{{- else -}}
{{- fail "set archive.s3.endpoint when minio.enabled=false" -}}
{{- end -}}
{{- end -}}

