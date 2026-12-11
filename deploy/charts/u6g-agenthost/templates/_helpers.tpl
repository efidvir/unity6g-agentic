{{/* The labels of each object of the release. */}}
{{- define "agenthost.labels" -}}
app.kubernetes.io/name: u6g-agenthost
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end }}

{{/* The labels that select the release's pod. */}}
{{- define "agenthost.selector" -}}
app.kubernetes.io/name: u6g-agenthost
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/* The port of an address <host>:<port>. */}}
{{- define "agenthost.port" -}}
{{- $parts := splitList ":" . -}}
{{- if or (lt (len $parts) 2) (not (regexMatch "^[0-9]+$" (last $parts))) -}}
{{- fail (printf "the address %q names no port" .) -}}
{{- end -}}
{{- last $parts -}}
{{- end }}

{{/*
The name of the AuthorityService's Service: the first label of the address the runtimes reach it at,
config.site.authority, <service>.<namespace>.svc:<port>.
*/}}
{{- define "agenthost.serviceName" -}}
{{- $host := index (splitList ":" .Values.config.site.authority) 0 -}}
{{- index (splitList "." $host) 0 -}}
{{- end }}

{{/* The configuration's file in the pod. */}}
{{- define "agenthost.configFile" -}}
/etc/u6g/agenthost.yaml
{{- end }}

{{/*
What the values' schema cannot check: the address the runtimes reach the AuthorityService at is a Service of
the release's namespace on the port the service listens on, the operator's liveness URL is one Kopf serves
over http, and no mount covers the configuration's file or /tmp.
*/}}
{{- define "agenthost.checks" -}}
{{- $port := include "agenthost.port" .Values.config.authority.listen -}}
{{- $name := include "agenthost.serviceName" . -}}
{{- $short := printf "%s.%s.svc:%s" $name .Release.Namespace $port -}}
{{- $long := printf "%s.%s.svc.cluster.local:%s" $name .Release.Namespace $port -}}
{{- if or (not (regexMatch "^[a-z]([-a-z0-9]{0,61}[a-z0-9])?$" $name)) (not (has .Values.config.site.authority (list $short $long))) -}}
{{- fail (printf "config.site.authority is %q: the runtimes reach the AuthorityService at <service>.%s.svc:%s, a Service of the release's namespace on the port of config.authority.listen" .Values.config.site.authority .Release.Namespace $port) -}}
{{- end -}}
{{- $liveness := urlParse .Values.config.operator.liveness -}}
{{- if or (ne $liveness.scheme "http") (eq $liveness.path "") -}}
{{- fail (printf "config.operator.liveness is %q: the probe asks Kopf at http://<host>:<port>/<path>" .Values.config.operator.liveness) -}}
{{- end -}}
{{- $file := include "agenthost.configFile" . -}}
{{- range .Values.mounts -}}
{{- if or (eq .path $file) (eq .path "/tmp") (hasPrefix (printf "%s/" .path) $file) (hasPrefix "/tmp/" .path) -}}
{{- fail (printf "mounts: %s at %s covers the configuration's file %s or /tmp" .name .path $file) -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
What the values' schema cannot check of the network policy: descriptors pulled from an OCI registry need the
egress rules that reach it.
*/}}
{{- define "agenthost.policyChecks" -}}
{{- if and (eq .Values.config.systems.descriptors.kind "registry") (empty .Values.networkPolicy.egress.descriptors) -}}
{{- fail (printf "networkPolicy.egress.descriptors is empty: the agent host pulls the admitted descriptors from %s, which the policy lets it reach by the rules named there" .Values.config.systems.descriptors.url) -}}
{{- end -}}
{{- end }}
