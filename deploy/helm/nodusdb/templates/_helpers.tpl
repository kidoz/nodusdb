{{- define "nodusdb.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "nodusdb.fullname" -}}
{{- printf "%s-%s" .Release.Name (include "nodusdb.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "nodusdb.labels" -}}
app.kubernetes.io/name: {{ include "nodusdb.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{- define "nodusdb.selectorLabels" -}}
app.kubernetes.io/name: {{ include "nodusdb.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "nodusdb.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{- define "nodusdb.tlsServerName" -}}
{{- default (printf "%s.%s.svc" (include "nodusdb.fullname" .) .Release.Namespace) .Values.tls.serverName -}}
{{- end -}}

{{- define "nodusdb.probe" -}}
{{- $root := .root -}}
{{- if and $root.Values.tls.enabled $root.Values.tls.requireClientAuth }}
exec:
  command:
    - curl
    - --silent
    - --show-error
    - --fail
    - --output
    - /dev/null
    - --noproxy
    - "*"
    - --connect-to
    - {{ printf "%s:%v:127.0.0.1:%v" (include "nodusdb.tlsServerName" $root) $root.Values.service.httpPort $root.Values.service.httpPort | quote }}
    - --cacert
    - /etc/nodus/probe/ca.crt
    - --cert
    - /etc/nodus/probe/tls.crt
    - --key
    - /etc/nodus/probe/tls.key
    - {{ printf "https://%s:%v/%s" (include "nodusdb.tlsServerName" $root) $root.Values.service.httpPort .path | quote }}
{{- else }}
httpGet:
  scheme: {{ ternary "HTTPS" "HTTP" $root.Values.tls.enabled }}
  path: /{{ .path }}
  port: http
{{- end }}
{{- end -}}
