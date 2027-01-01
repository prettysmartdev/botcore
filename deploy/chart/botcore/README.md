# botcore on Kubernetes

This chart installs botcore, and by default its operator, which looks after botcore,
its tokens and its runners. You bring Postgres. [The guide](../../../docs/kubernetes.md)
goes through an installation step by step, with upgrades, gateways and the pooler.

It needs Kubernetes 1.30 or newer, and Helm 3 or 4. **Nothing is released yet:** until then, install it
[from a clone](../../../docs/kubernetes.md#before-the-first-release).

```sh
kubectl create namespace botcore
botcore init # makes the installation key, and the Secret botcore-installation-key with it
kubectl -n botcore create secret generic botcore-database \
  --from-literal=url='postgres://botcore:PASSWORD@db.example.com/botcore?sslmode=verify-full'
helm install botcore oci://ghcr.io/prettysmartdev/charts/botcore --version VERSION \
  -n botcore --set installationKey.existingSecret.name=botcore-installation-key \
  --set database.existingSecret.name=botcore-database
```

The installation key and the URL of the database are never values, because values can be
read by everybody who may read the release. In a script, `botcore init` is these two:

```sh
botcore key create --output FILE
kubectl -n botcore create secret generic botcore-installation-key --from-file=key=FILE
```

Only the pods of botcore get the key, as a file that they can only read. The Job for the
migration and the pooler don't.

| Example | For |
|---|---|
| [`values-managed.yaml`](examples/values-managed.yaml) | A managed Postgres |
| [`postgres.yaml`](examples/postgres.yaml), [`values-in-cluster.yaml`](examples/values-in-cluster.yaml) | A small Postgres in the cluster, for trying botcore out |
| [`values-pooler.yaml`](examples/values-pooler.yaml) | PgBouncer in front of Postgres |
| [`runnerpool.yaml`](examples/runnerpool.yaml) | Runners and tokens with the operator |
| [`runner.yaml`](examples/runner.yaml) | Runners without the operator |

## With the operator, or without

With `operator.enabled`, which is the default, the chart makes one `Botcore` from the values,
and the operator makes the tables, the Deployment and the rest from that. It stops the
old version before it changes the tables, and starts the new one after. Tokens and runners are
resources too: `BotcoreToken` and `RunnerPool`.

Without it, the chart makes all of botcore's resources itself. You make the tokens with the
command line and run the runners as you like, and you stop botcore yourself for an upgrade
that changes its tables. A Job of the chart then changes them.

The chart brings the definitions of the three resources in `crds/`. Helm installs these
once. It never changes or removes them, so apply the new ones before each upgrade:

```sh
helm show crds oci://ghcr.io/prettysmartdev/charts/botcore --version VERSION |
  kubectl apply --server-side --force-conflicts -f -
```

## Connections to Postgres

A pod has at most

```
database.poolSize + catchUps + 1, and 2 more with the bus "postgres"
```

connections, which is 8 + 4 + 1 = 13 by default. During a rolling update there are two pods more
than `maxReplicas`: a new one, and one that stops. So the chart needs

```
(maxReplicas + 2) × 13 + 2 + reservedConnections ≤ maxConnections
```

(4 + 2) × 13 + 2 + 5 = 85 of 100 by default. It refuses other values with a message that
has the numbers.

## Values

| Value | Default | What it is |
|---|---|---|
| `nameOverride` | `""` | In place of the chart's name in the names of the resources. |
| `fullnameOverride` | `""` | In place of the whole name, which is `<release>-botcore`, or the release's if that has `botcore` in it. 43 characters at most. |
| `image.repository` | `"ghcr.io/prettysmartdev/botcore"` | |
| `image.tag` | `""` | Empty is the version that the chart was released with. |
| `image.digest` | `""` | `sha256:…`. If it is given, it decides which image runs. |
| `image.pullPolicy` | `"IfNotPresent"` | `Always`, `IfNotPresent` or `Never`. |
| `image.pullSecrets` | `[]` | Names of Secrets. |
| `replicas` | `2` | How many pods, while `autoscaling.enabled` is false. |
| `autoscaling.enabled` | `true` | A HorizontalPodAutoscaler. CPU needs the metrics server; without it, the number stays between the two below. |
| `autoscaling.minReplicas` | `2` | |
| `autoscaling.maxReplicas` | `4` | Bounded by the connections, see below. |
| `autoscaling.targetCPU` | `70` | Percent of `resources.requests.cpu`. `null` leaves CPU out. |
| `autoscaling.metrics` | `[]` | More metrics, as in `spec.metrics`. |
| `autoscaling.behavior` | `{}` | As in `spec.behavior`. |
| `installationKey.existingSecret.name` | `""` | **Required.** The Secret with the key of this installation. |
| `installationKey.existingSecret.key` | `"key"` | |
| `database.existingSecret.name` | `""` | **Required.** The Secret with the URL. |
| `database.existingSecret.key` | `"url"` | |
| `database.caSecret.name` | `""` | A Secret with the certificate authority of the database. |
| `database.caSecret.key` | `"ca.crt"` | |
| `database.schema` | `""` | The Postgres schema for the tables. It has to exist. Empty is what the role and the URL say. |
| `database.poolSize` | `8` | Connections that each pod's pool may have. |
| `database.catchUps` | `null` | Connections for live readers that are behind. `null` is half of `poolSize`. |
| `database.maxConnections` | `100` | `max_connections` of Postgres, or botcore's part of it. |
| `database.reservedConnections` | `5` | What is left of them for others. |
| `bus` | `""` | `nats`, `postgres` or `poll`. Empty is `nats`, with which the pods connect to each other at port 6222. With the others, live text from another pod comes about a second later. |
| `pooler.enabled` | `false` | PgBouncer in front of Postgres. |
| `pooler.image.repository` | `"edoburu/pgbouncer"` | |
| `pooler.image.tag` | `"v1.26.2-p0"` | |
| `pooler.image.digest` | `"sha256:001ba8507c02529935f25116d7ca678b95a1112c7b1d8b682f6d986b8c76f28c"` | Decides which image runs. |
| `pooler.image.pullPolicy` | `"IfNotPresent"` | |
| `pooler.replicas` | `2` | |
| `pooler.mode` | `"transaction"` | `transaction`, or `session`, which saves no connections. |
| `pooler.host` | `""` | The address of Postgres. Required with the pooler. |
| `pooler.port` | `5432` | |
| `pooler.serverTLS` | `"verify-full"` | `server_tls_sslmode` of PgBouncer, towards Postgres. |
| `pooler.urlKey` | `"poolerUrl"` | Key in the database's Secret: the URL with the pooler as its host. |
| `pooler.userlistKey` | `"userlist.txt"` | Key in the same Secret: PgBouncer's `auth_file`. |
| `pooler.poolSize` | `20` | Connections to Postgres of each pod of the pooler. |
| `pooler.maxClientConnections` | `1000` | Connections from botcore that each takes. |
| `pooler.resources.requests.cpu` | `"100m"` | |
| `pooler.resources.requests.memory` | `"32Mi"` | |
| `pooler.resources.limits.memory` | `"128Mi"` | |
| `migration.enabled` | `true` | A Job that runs `botcore migrate` before each install and upgrade. Only without the operator, which has its own. |
| `migration.mode` | `"auto"` | When it may change tables that are there. `auto`: if the chart sees that no pod of the release runs. `onlyNew`: never. `always`. |
| `migration.backoffLimit` | `3` | Failed tries before the Job gives up. |
| `migration.activeDeadlineSeconds` | `1800` | When the Job is stopped, also with the operator. The versions of the tables that it has finished stay, and the next one goes on from there. |
| `migration.ttlSecondsAfterFinished` | `86400` | When a failed Job is removed. |
| `settings` | `{}` | Other settings of `botcore serve`, by the names of their variables, such as `BOTCORE_LEASE_TTL`. |
| `extraEnv` | `[]` | More variables, as in a pod. One that another value sets is refused. |
| `tls.existingSecret` | `""` | A Secret of the type `kubernetes.io/tls`, for TLS from botcore itself. |
| `certificate.enabled` | `false` | A `Certificate` for cert-manager, which makes that Secret. |
| `certificate.issuerRef.name` | `""` | Required with it. |
| `certificate.issuerRef.kind` | `"Issuer"` | `Issuer` or `ClusterIssuer`. |
| `certificate.issuerRef.group` | `"cert-manager.io"` | |
| `certificate.dnsNames` | `[]` | Besides the names in the cluster. |
| `certificate.duration` | `"2160h"` | |
| `certificate.renewBefore` | `"720h"` | |
| `certificate.privateKey.algorithm` | `"ECDSA"` | Or `RSA`. |
| `certificate.privateKey.size` | `384` | Or `521`, and for RSA `3072`, `4096` or `8192`. |
| `service.type` | `"ClusterIP"` | `ClusterIP`, `NodePort` or `LoadBalancer`. |
| `service.port` | `8080` | |
| `service.annotations` | `{}` | |
| `httpRoute.enabled` | `false` | An `HTTPRoute` for the Gateway API. |
| `httpRoute.annotations` | `{}` | |
| `httpRoute.parentRefs` | `[]` | The Gateways. Required with it. |
| `httpRoute.hostnames` | `[]` | |
| `httpRoute.timeouts.request` | `"0s"` | `0s` is no limit, which streams need. |
| `httpRoute.timeouts.backendRequest` | `"0s"` | The same. |
| `ingress.enabled` | `false` | An `Ingress`. |
| `ingress.className` | `""` | |
| `ingress.annotations` | `{}` | What the controller needs for HTTP/2 to botcore, for example. |
| `ingress.hosts` | `[]` | Required with it. |
| `ingress.tlsSecret` | `""` | The certificate for these hosts. |
| `lifecycle.drainDelaySeconds` | `10` | How long a pod that is told to stop still takes calls, while it isn't ready any more. |
| `lifecycle.stopTimeoutSeconds` | `15` | How long it may take to stop after that. |
| `lifecycle.preStopSleepSeconds` | `0` | A sleep before. Not needed. Only without the operator, like the next four. |
| `lifecycle.terminationGracePeriodSeconds` | `null` | `null` is the sum of the three and 5 more. |
| `lifecycle.minReadySeconds` | `null` | `null` is what a pod takes to stop at most, so that one at a time stops. |
| `lifecycle.maxSurge` | `1` | |
| `lifecycle.maxUnavailable` | `0` | |
| `resources.requests.cpu` | `"250m"` | |
| `resources.requests.memory` | `"256Mi"` | |
| `resources.limits.memory` | `"512Mi"` | There is no limit for CPU, because one would only slow the pod down while the node has time left. |
| `podDisruptionBudget.enabled` | `true` | |
| `podDisruptionBudget.maxUnavailable` | `1` | A number or percent. |
| `networkPolicy.enabled` | `true` | |
| `networkPolicy.clients` | `[]` | Who may call botcore, as in `spec.ingress[].from`. Empty is everybody. |
| `networkPolicy.monitoring` | `[{"namespaceSelector":{"matchLabels":{"kubernetes.io/metadata.name":"monitoring"}}}]` | Who may read the metrics and the health, which need no token. |
| `networkPolicy.database` | `[]` | Where Postgres is, as in `spec.egress[].to`. Empty is any address at the ports below. |
| `networkPolicy.databasePorts` | `[5432]` | With the pooler, `pooler.port` is one of them by itself. |
| `networkPolicy.extraEgress` | `[]` | More that botcore may reach, as in `spec.egress`. |
| `networkPolicy.runners.enabled` | `true` | A policy for runners that you run without the operator, see `examples/runner.yaml`. |
| `networkPolicy.runners.extraEgress` | `[]` | What they reach besides botcore and the DNS. |
| `metrics.tenantLabels` | `true` | `false` for more than some hundred tenants. |
| `metrics.podMonitor.enabled` | `false` | Needs the Prometheus Operator. |
| `metrics.podMonitor.labels` | `{}` | What your Prometheus selects by. |
| `metrics.podMonitor.interval` | `"30s"` | |
| `metrics.prometheusRule.enabled` | `false` | botcore's alerts. Needs the Prometheus Operator. |
| `metrics.prometheusRule.labels` | `{}` | |
| `metrics.prometheusRule.disabled` | `[]` | Names of alerts to leave out. |
| `metrics.dashboard.enabled` | `false` | A ConfigMap with botcore's dashboard, for Grafana's sidecar. |
| `metrics.dashboard.labels.grafana_dashboard` | `"1"` | |
| `metrics.dashboard.annotations` | `{}` | |
| `telemetry.endpoint` | `""` | A collector for OTLP over HTTP. Empty sends nothing. |
| `telemetry.headersSecret.name` | `""` | A Secret with its headers. |
| `telemetry.headersSecret.key` | `"headers"` | |
| `telemetry.traces` | `true` | |
| `telemetry.metrics` | `true` | |
| `telemetry.sampleRatio` | `null` | The share of the turns that is traced. `null` is all. |
| `telemetry.resourceAttributes` | `{}` | |
| `serviceAccount.create` | `true` | |
| `serviceAccount.name` | `""` | One that is there already, with `create` false. The pods get no token of it. |
| `serviceAccount.annotations` | `{}` | |
| `podLabels` | `{}` | |
| `podAnnotations` | `{}` | |
| `priorityClassName` | `""` | |
| `nodeSelector` | `{}` | |
| `tolerations` | `[]` | |
| `affinity` | `{}` | |
| `topologySpreadConstraints` | `null` | `null` spreads the pods over nodes and zones as far as it can. |
| `operator.enabled` | `true` | Whether the chart makes a `Botcore` for the operator. `false` makes botcore from plain resources. |
| `operator.install` | `true` | `false` if another release's operator watches the namespace. |
| `operator.image.repository` | `"ghcr.io/prettysmartdev/botcore-operator"` | |
| `operator.image.tag` | `""` | Empty is the version that the chart was released with. |
| `operator.image.digest` | `""` | |
| `operator.image.pullPolicy` | `"IfNotPresent"` | |
| `operator.replicas` | `1` | One of them works at a time. |
| `operator.watchNamespaces` | `[]` | Empty is the release's, which has to be one of them. `["*"]` is all, with a ClusterRole. |
| `operator.metrics` | `false` | Its own metrics, at port 8443 with TLS. Takes a ClusterRole. |
| `operator.resources.requests.cpu` | `"50m"` | |
| `operator.resources.requests.memory` | `"64Mi"` | |
| `operator.resources.limits.memory` | `"256Mi"` | |
