{{/* The labels of each object of the release. */}}
{{- define "aiml.labels" -}}
app.kubernetes.io/name: u6g-aiml
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end }}

{{/* The labels that select the release's pod. */}}
{{- define "aiml.selector" -}}
app.kubernetes.io/name: u6g-aiml
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/* The port of an address <host>:<port>. */}}
{{- define "aiml.port" -}}
{{- $parts := splitList ":" . -}}
{{- if or (lt (len $parts) 2) (not (regexMatch "^[0-9]+$" (last $parts))) -}}
{{- fail (printf "the address %q names no port" .) -}}
{{- end -}}
{{- last $parts -}}
{{- end }}

{{/* The configuration's file in the pod. */}}
{{- define "aiml.configFile" -}}
/etc/u6g/aiml.yaml
{{- end }}

{{/* The directory of the key set the process writes, config.keySetOut, an emptyDir of the pod. */}}
{{- define "aiml.keyDirectory" -}}
{{- dir .Values.config.keySetOut -}}
{{- end }}

{{/*
What the values' schema cannot check: the key set is written into a directory of its own below the root, no
mount covers the configuration's file, /tmp or that directory, the feature service names its readers, as
an ingress rule without peers would let everyone in, and a PostgreSQL store names the rules that reach it.
*/}}
{{- define "aiml.checks" -}}
{{- if and .Values.config.features (not .Values.networkPolicy.featureClients) -}}
{{- fail "networkPolicy.featureClients: config.features serves the feature service, and its readers are named" -}}
{{- end -}}
{{- if and (eq .Values.config.store.kind "postgres") (not .Values.networkPolicy.egress.store) -}}
{{- fail "networkPolicy.egress.store: config.store keeps the registry on the domain's PostgreSQL, and the rules that reach it are named" -}}
{{- end -}}
{{- $keys := include "aiml.keyDirectory" . -}}
{{- if or (not (isAbs .Values.config.keySetOut)) (eq $keys "/") (eq $keys "/tmp") (hasPrefix "/tmp/" $keys) -}}
{{- fail (printf "config.keySetOut is %q: the key set is written into a directory of its own, an absolute path below / and apart from /tmp" .Values.config.keySetOut) -}}
{{- end -}}
{{- $file := include "aiml.configFile" . -}}
{{- range .Values.mounts -}}
{{- $mount := .path -}}
{{- range (list $file "/tmp" $keys) -}}
{{- if or (eq $mount .) (hasPrefix (printf "%s/" $mount) .) (hasPrefix (printf "%s/" .) $mount) -}}
{{- fail (printf "mounts: the mount at %s covers %s, which the pod keeps for the configuration, /tmp or the key set" $mount .) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end }}
