{{/*
Expand the name of the chart.
*/}}
{{- define "main.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "main.fullname" -}}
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
Create chart name and version as used by the chart label.
*/}}
{{- define "main.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "main.labels" -}}
helm.sh/chart: {{ include "main.chart" . }}
{{ include "main.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "main.selectorLabels" -}}
app.kubernetes.io/name: {{ include "main.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "main.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "main.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Name of the secret holding the ATLAS_CONFIG_DIR env files
(common.env, local.env, secrets.env).
*/}}
{{- define "main.envsSecretName" -}}
{{- default (printf "%s-envs" (include "main.fullname" .)) .Values.config.existingSecret }}
{{- end }}

{{/*
Name of the secret holding the host certificate.
*/}}
{{- define "main.certsSecretName" -}}
{{- default (printf "%s-bigmon-atlas-certs" .Values.global.secret) .Values.certs.existingSecret }}
{{- end }}

{{/*
Celery broker URL for the in-cluster RabbitMQ. Requires an explicit password
(or an existing secret): a freshly generated random password could not be
referenced consistently by both the Secret and this URL on first install.
*/}}
{{- define "main.rabbitmqBrokerUrl" -}}
{{- if not .Values.rabbitmq.enabled }}
{{- fail "main.rabbitmqBrokerUrl used while rabbitmq.enabled is false" }}
{{- end }}
{{- if and (not .Values.rabbitmq.auth.password) (not .Values.rabbitmq.auth.existingSecret) }}
{{- fail "rabbitmq.enabled requires rabbitmq.auth.password or rabbitmq.auth.existingSecret" }}
{{- end }}
{{- printf "amqp://%s:%s@%s-rabbitmq:5672//" .Values.rabbitmq.auth.username (.Values.rabbitmq.auth.password | urlquery) (include "main.fullname" .) }}
{{- end }}

{{/*
OIDC redirect URI (mod_auth_openidc). Must be registered in the CERN
Application Portal for the OIDC client. Defaults to https://<hostName>/...
on the SSO login path.
*/}}
{{- define "main.oidcRedirectURI" -}}
{{- if .Values.oidc.redirectURI }}
{{- .Values.oidc.redirectURI }}
{{- else }}
{{- printf "https://%s%sredirect_uri" .Values.hostName .Values.oidc.loginPath }}
{{- end }}
{{- end }}
