{{/*
What values.schema.json can't say, because it takes more than one value. Each message
says what is wrong and what to change.
*/}}
{{- define "botcore.validate" -}}
{{- $v := .Values -}}
{{- if not $v.database.existingSecret.name -}}
{{- fail "database.existingSecret.name is missing: make a Secret with the URL of a Postgres database, and name it here" -}}
{{- end -}}
{{- if not $v.installationKey.existingSecret.name -}}
{{- fail (printf "installationKey.existingSecret.name is missing: make the key of this installation and a Secret with it, and name that here. \"botcore init\" makes both. In a script, run \"botcore key create --output FILE\" and then \"kubectl -n %s create secret generic botcore-installation-key --from-file=key=FILE\"" .Release.Namespace) -}}
{{- end -}}
{{- if and $v.autoscaling.enabled (gt (int $v.autoscaling.minReplicas) (int $v.autoscaling.maxReplicas)) -}}
{{- fail (printf "autoscaling.minReplicas (%d) is greater than autoscaling.maxReplicas (%d)" (int $v.autoscaling.minReplicas) (int $v.autoscaling.maxReplicas)) -}}
{{- end -}}
{{- if and $v.autoscaling.enabled (kindIs "invalid" $v.autoscaling.targetCPU) (not $v.autoscaling.metrics) -}}
{{- fail "there is nothing to scale by: set autoscaling.targetCPU or autoscaling.metrics" -}}
{{- end -}}
{{- if and (eq (int $v.lifecycle.maxSurge) 0) (eq (int $v.lifecycle.maxUnavailable) 0) -}}
{{- fail "lifecycle.maxSurge and lifecycle.maxUnavailable are both 0, so no pod could ever be replaced" -}}
{{- end -}}
{{- $needs := add $v.lifecycle.drainDelaySeconds $v.lifecycle.stopTimeoutSeconds $v.lifecycle.preStopSleepSeconds -}}
{{- if lt (int (include "botcore.gracePeriodSeconds" .)) (int $needs) -}}
{{- fail (printf "lifecycle.terminationGracePeriodSeconds is %s, but a pod may take %d seconds to stop. It would be killed in the middle: leave it out, or make it longer" (include "botcore.gracePeriodSeconds" .) $needs) -}}
{{- end -}}
{{- if and $v.certificate.enabled $v.tls.existingSecret -}}
{{- fail "certificate.enabled makes a Secret of its own: leave tls.existingSecret empty, or don't enable it" -}}
{{- end -}}
{{- if and $v.certificate.enabled (not $v.certificate.issuerRef.name) -}}
{{- fail "certificate.enabled needs certificate.issuerRef.name, an Issuer or a ClusterIssuer of cert-manager" -}}
{{- end -}}
{{- if and $v.httpRoute.enabled (not $v.httpRoute.parentRefs) -}}
{{- fail "httpRoute.enabled needs httpRoute.parentRefs, the Gateways that the route belongs to" -}}
{{- end -}}
{{- if and $v.ingress.enabled (not $v.ingress.hosts) -}}
{{- fail "ingress.enabled needs ingress.hosts" -}}
{{- end -}}
{{- if $v.pooler.enabled -}}
{{- if not $v.pooler.host -}}
{{- fail "pooler.enabled needs pooler.host, the address of Postgres" -}}
{{- end -}}
{{- if $v.database.schema -}}
{{- fail "database.schema can't be used with the pooler, because not every PgBouncer passes it on, and botcore would then look for its tables elsewhere. Give the installation a role of its own, and set the schema on that in Postgres: ALTER ROLE … IN DATABASE … SET search_path = …" -}}
{{- end -}}
{{- if and (eq $v.pooler.mode "transaction") (eq (include "botcore.bus" .) "postgres") -}}
{{- fail "the bus \"postgres\" needs a session of its own in Postgres, which a pooler in the mode \"transaction\" doesn't give. Set bus to nats or leave it out, or set pooler.mode to session" -}}
{{- end -}}
{{- end -}}
{{- if $v.operator.enabled -}}
{{- $l := $v.lifecycle -}}
{{- if or (ne (int $l.maxSurge) 1) (ne (int $l.maxUnavailable) 0) (ne (int $l.preStopSleepSeconds) 0) (not (kindIs "invalid" $l.minReadySeconds)) (not (kindIs "invalid" $l.terminationGracePeriodSeconds)) -}}
{{- fail "with the operator, only drainDelaySeconds and stopTimeoutSeconds of lifecycle can be changed: it works out the others itself. Leave them out, or set operator.enabled to false" -}}
{{- end -}}
{{- if and $v.serviceAccount.create $v.serviceAccount.name -}}
{{- fail "with the operator, a ServiceAccount that it makes has the name of the installation: leave serviceAccount.name empty, or set serviceAccount.create to false for one that is there already" -}}
{{- end -}}
{{- end -}}
{{- /* What the values set, in the plain Deployment or through the operator. */ -}}
{{- $names := list -}}
{{- if $v.telemetry.endpoint }}{{ $names = append $names "OTEL_EXPORTER_OTLP_ENDPOINT" }}{{ end -}}
{{- if and $v.telemetry.endpoint $v.telemetry.headersSecret.name }}{{ $names = append $names "OTEL_EXPORTER_OTLP_HEADERS" }}{{ end -}}
{{- range include "botcore.moreEnv" . | fromYamlArray -}}
{{- if has .name $names -}}
{{- fail (printf "extraEnv has %s, which is set already: by settings, by telemetry or by extraEnv itself. Set it in one place" .name) -}}
{{- end -}}
{{- $names = append $names .name -}}
{{- end -}}
{{- range $name, $value := $v.podLabels -}}
{{- if has $name (list "app.kubernetes.io/name" "app.kubernetes.io/instance" "app.kubernetes.io/component" "app.kubernetes.io/part-of") -}}
{{- fail (printf "podLabels has %s, by which the pods are found: the chart sets it itself" $name) -}}
{{- end -}}
{{- end -}}
{{- $watched := $v.operator.watchNamespaces -}}
{{- if and $v.operator.enabled $v.operator.install $watched (not (has "*" $watched)) (not (has .Release.Namespace $watched)) -}}
{{- fail (printf "operator.watchNamespaces doesn't have %s, the namespace of this release, so the operator would never look at the Botcore that the chart makes there. Add it, or set operator.install to false if the operator of another release watches it" .Release.Namespace) -}}
{{- end -}}
{{- include "botcore.validateConnections" . -}}
{{- end -}}

{{- define "botcore.validateConnections" -}}
{{- $v := .Values -}}
{{- $most := int $v.database.maxConnections -}}
{{- $left := int $v.database.reservedConnections -}}
{{- $each := int (include "botcore.connectionsPerPod" .) -}}
{{- $pods := int (include "botcore.maxPods" .) -}}
{{- $clients := mul $pods $each -}}
{{- if $v.pooler.enabled -}}
{{- /* One more pod of the pooler during a rolling update, and one that is stopping. */ -}}
{{- $poolers := add $v.pooler.replicas 2 -}}
{{- $needs := add (mul $poolers $v.pooler.poolSize) 2 $left -}}
{{- if gt $needs $most -}}
{{- fail (printf "Postgres could run out of connections: %d pods of the pooler (pooler.replicas is %d, and there are 2 more during a rolling update) with %d each (pooler.poolSize), 2 for migrations and the command line, and %d that are reserved (database.reservedConnections) are %d, but database.maxConnections is %d. Lower the first two or raise the last" $poolers (int $v.pooler.replicas) (int $v.pooler.poolSize) $left $needs $most) -}}
{{- end -}}
{{- if gt $clients (int $v.pooler.maxClientConnections) -}}
{{- fail (printf "one pod of the pooler couldn't take all connections of botcore if it were alone: %d pods with %d each are %d, but pooler.maxClientConnections is %d" $pods $each $clients (int $v.pooler.maxClientConnections)) -}}
{{- end -}}
{{- if and (eq $v.pooler.mode "session") (gt $clients (int $v.pooler.poolSize)) -}}
{{- fail (printf "in the mode \"session\" each connection of botcore keeps one to Postgres, and all of them can be at one pod of the pooler: %d pods with %d each are %d, but pooler.poolSize is %d" $pods $each $clients (int $v.pooler.poolSize)) -}}
{{- end -}}
{{- else -}}
{{- $needs := add $clients 2 $left -}}
{{- if gt $needs $most -}}
{{- fail (printf "Postgres could run out of connections: %d pods (%s replicas at most, and %d more during a rolling update) with %d connections each (database.poolSize is %d) are %d. With 2 for migrations and the command line, and %d that are reserved (database.reservedConnections), that is %d, but database.maxConnections is %d. Lower the number of pods or the size of the pool, raise max_connections in Postgres and here, or put a pooler in front" $pods (include "botcore.maxReplicas" .) (sub $pods (int (include "botcore.maxReplicas" .))) $each (int $v.database.poolSize) $clients $left $needs $most) -}}
{{- end -}}
{{- end -}}
{{- end -}}
