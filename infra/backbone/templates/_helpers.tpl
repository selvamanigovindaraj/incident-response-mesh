{{- define "mesh-backbone.labels" -}}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/part-of: incident-response-mesh
{{- end -}}

{{- define "mesh-backbone.postgresSecretName" -}}
{{- if .Values.postgres.existingSecret -}}
{{ .Values.postgres.existingSecret }}
{{- else -}}
postgres-credentials
{{- end -}}
{{- end -}}
