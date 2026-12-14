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


{{- define "main.image" -}}
{{- printf "%s:%s" .Values.image.repository (required "Set main.image.tag to a published commit SHA" .Values.image.tag) -}}
{{- end }}

{{- define "main.runtimeMounts" -}}
- name: envs
  mountPath: /data/config
  readOnly: true
- name: clients
  mountPath: /run/prodsys/clients
  readOnly: true
- name: ca
  mountPath: /run/prodsys/ca
  readOnly: true
{{- if .Values.oracle.existingSecret }}
- name: oracle
  mountPath: /run/prodsys/oracle
  readOnly: true
{{- end }}
{{- if .Values.cvmfs.enabled }}
{{- range .Values.cvmfs.repositories }}
- name: cvmfs-{{ .name }}
  mountPath: /cvmfs/{{ .repository }}
  readOnly: true
{{- end }}
{{- end }}
{{- end }}

{{- define "main.runtimeVolumes" -}}
- name: envs
  secret:
    secretName: {{ required "Set main.config.existingSecret" .Values.config.existingSecret }}
- name: clients
  secret:
    secretName: {{ required "Set main.clientsSecret" .Values.clientsSecret }}
    items:
    {{- range list "proxy.pem" "analysis-proxy.pem" "client.pem" "client-key.pem" }}
      - key: {{ . }}
        path: {{ . }}
    {{- end }}
- name: ca
  secret:
    secretName: {{ .Values.clientsSecret }}
    items:
      - key: ca.pem
        path: ca.pem
{{- if .Values.oracle.existingSecret }}
- name: oracle
  secret:
    secretName: {{ .Values.oracle.existingSecret }}
{{- end }}
{{- if .Values.cvmfs.enabled }}
{{- range .Values.cvmfs.repositories }}
- name: cvmfs-{{ .name }}
  persistentVolumeClaim:
    claimName: {{ include "main.fullname" $ }}-cvmfs-{{ .name }}
    readOnly: true
{{- end }}
{{- end }}
{{- end }}

{{- define "main.runtimeEnv" -}}
- name: ATLAS_CONFIG_DIR
  value: /data/config
{{- if .Values.oracle.existingSecret }}
- name: PRODSYS_ORACLE_CONFIG_DIR
  value: /run/prodsys/oracle
{{- end }}
{{- with .Values.env }}
{{ toYaml . }}
{{- end }}
{{- end }}
