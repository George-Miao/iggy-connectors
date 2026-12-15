{{/*
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
*/}}
{{- define "iggy-connectors.name" -}}
  {{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "iggy-connectors.fullname" -}}
  {{- if .Values.fullnameOverride -}}
    {{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
  {{- else -}}
    {{- $name := include "iggy-connectors.name" . -}}
    {{- if hasSuffix $name .Release.Name -}}
      {{- .Release.Name | trunc 63 | trimSuffix "-" -}}
    {{- else -}}
      {{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
    {{- end -}}
  {{- end -}}
{{- end -}}

{{- define "iggy-connectors.serviceAccountName" -}}
  {{- if .Values.serviceAccount.create -}}
    {{- default (include "iggy-connectors.fullname" .) .Values.serviceAccount.name -}}
  {{- else -}}
    {{- default "" .Values.serviceAccount.name -}}
  {{- end -}}
{{- end -}}

{{- define "iggy-connectors.selectorLabels" -}}
app.kubernetes.io/name: {{ include "iggy-connectors.name" . | quote }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

{{- define "iggy-connectors.labels" -}}
{{ include "iggy-connectors.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
  {{- with .Values.additionalLabels }}
{{ toYaml . }}
  {{- end }}
{{- end -}}

{{- define "iggy-connectors.healthProbeCommand" -}}
- /bin/bash
- -ec
- |
  exec 3<>/dev/tcp/127.0.0.1/8081
  printf 'GET /health HTTP/1.0\r\nHost: 127.0.0.1\r\n\r\n' >&3
  read -r -t {{ . }} protocol status reason <&3
  test "$status" = 200
{{- end -}}

{{- define "iggy-connectors.validate" -}}
  {{- if not .Values.iggy.existingSecret.name -}}
    {{- fail "Set iggy.existingSecret.name to a Secret with broker credentials" -}}
  {{- end -}}
  {{- if eq (not .Values.connectors.files) (not .Values.connectors.existingSecret) -}}
    {{- fail "Provide exactly one of connectors.files or connectors.existingSecret" -}}
  {{- end -}}
  {{- $labels := list "app.kubernetes.io/name" "app.kubernetes.io/instance" "app.kubernetes.io/managed-by" "app.kubernetes.io/version" "helm.sh/chart" -}}
  {{- range $extras := list .Values.additionalLabels .Values.podLabels -}}
    {{- range $key, $_ := $extras -}}
      {{- if has $key $labels -}}
        {{- fail (printf "Duplicate or chart-managed label %q" $key) -}}
      {{- end -}}
      {{- $labels = append $labels $key -}}
    {{- end -}}
  {{- end -}}
  {{- range $name, $content := .Values.connectors.files -}}
    {{- if or (not (regexMatch "^[a-zA-Z0-9_-][a-zA-Z0-9_.-]*[.]toml$" $name)) (gt (len $name) 253) (eq (lower $name) "cargo.toml") -}}
      {{- fail (printf "Invalid connector filename %q. Use a visible .toml filename" $name) -}}
    {{- end -}}
    {{- if not (trim $content) -}}
      {{- fail (printf "%s is empty" $name) -}}
    {{- end -}}
  {{- end -}}
  {{- $reserved := list "CONFIG_PATH" "ENV_PATH" "CONNECTORS_CONFIG_TYPE" "CONNECTORS_CONFIG_DIR" "STATE_PATH" "IGGY_ADDRESS" "IGGY_USERNAME" "IGGY_PASSWORD" "IGGY_TOKEN" "HTTP_ADDRESS" "HTTP_ENABLED" "HTTP_TLS_ENABLED" -}}
  {{- $seen := dict -}}
  {{- range .Values.env -}}
    {{- if hasKey $seen .name -}}
      {{- fail (printf "Duplicate environment variable %s" .name) -}}
    {{- end -}}
    {{- if and (hasPrefix "IGGY_CONNECTORS_" .name) (has (trimPrefix "IGGY_CONNECTORS_" .name) $reserved) -}}
      {{- fail (printf "%s is reserved for the chart configuration or health probes" .name) -}}
    {{- end -}}
    {{- $_ := set $seen .name (.value | default "") -}}
  {{- end -}}
  {{- if eq (get $seen "IGGY_CONNECTORS_STATE_STORAGE") "http" -}}
    {{- if or .Values.state.existingClaim .Values.state.ephemeral -}}
      {{- fail "Leave state.existingClaim empty and state.ephemeral false for HTTP checkpoints" -}}
    {{- end -}}
  {{- else if eq (not .Values.state.existingClaim) (not .Values.state.ephemeral) -}}
    {{- fail "Choose exactly one of state.existingClaim or state.ephemeral=true for file checkpoints" -}}
  {{- end -}}
  {{- $reservedVolumes := dict "connectors" true "state" true "tmp" true -}}
  {{- $seenVolumes := dict -}}
  {{- range .Values.extraVolumes -}}
    {{- if or (hasKey $reservedVolumes .name) (hasKey $seenVolumes .name) -}}
      {{- fail (printf "Duplicate or chart-managed volume name %q" .name) -}}
    {{- end -}}
    {{- $_ := set $seenVolumes .name true -}}
  {{- end -}}
  {{- $reservedPaths := dict "/connectors" true "/app/local_state" true "/tmp" true -}}
  {{- range .Values.extraVolumeMounts -}}
    {{- if not (hasKey $seenVolumes .name) -}}
      {{- fail (printf "Mount %q must refer to a volume in extraVolumes" .name) -}}
    {{- end -}}
    {{- $path := clean .mountPath -}}
    {{- if or (not (isAbs $path)) (eq $path "/") (hasKey $reservedPaths $path) (hasPrefix "/connectors/" $path) (hasPrefix "/app/local_state/" $path) -}}
      {{- fail (printf "Invalid, duplicate or chart-managed mount path %q" .mountPath) -}}
    {{- end -}}
    {{- $_ := set $reservedPaths $path true -}}
  {{- end -}}
{{- end -}}
