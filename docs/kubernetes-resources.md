<!-- Made by make generate from the comments in operator/api. Don't edit it. -->

# Resources of the operator

Every field of `Botcore`, `BotcoreToken` and `RunnerPool`, all in `botcore.prettysmart.dev/v1alpha1`. [The operator](kubernetes.md#the-operator) says how to use them. `kubectl explain botcore.spec` shows the same.

## Botcore

Botcore is one installation of botcore: its instances, how to reach them, and
the tables that they work on.

Before instances of another image start, the operator asks the database what it
has. If the tables are right, the instances are replaced one after the other. If
they have to change, all instances stop, the migration runs, and the new ones
start. An image that is older than the tables is refused, and nothing changes.

Short name: `bc`.

### Botcore spec

| Field | Type | Default | |
|---|---|---|---|
| `autoscaling` | object |  | Autoscaling has a HorizontalPodAutoscaler choose the number of instances. |
| `autoscaling.behavior` | HorizontalPodAutoscalerBehavior |  | Behavior is that of the HorizontalPodAutoscaler. |
| `autoscaling.maxReplicas` | integer, required |  | MaxReplicas is the most instances. |
| `autoscaling.metrics` | list of MetricSpec |  | Metrics are more to go by, as in a HorizontalPodAutoscaler. Those of botcore need an adapter in the cluster. |
| `autoscaling.minReplicas` | integer | `2` | MinReplicas is the fewest instances. |
| `autoscaling.targetCPUUtilizationPercentage` | integer | `70` | TargetCPUUtilizationPercentage of what the instances request. 0 turns it off, and then Metrics must have something. |
| `bus` | `nats`, `postgres`, `poll` | `nats` | Bus is how the instances tell each other of news. With nats they connect to each other at port 6222. Only that brings live text from another instance at once, and with postgres and poll it comes about a second later. postgres takes two connections more for each instance and can't work behind a pooler in transaction mode. |
| `database` | object, required |  | Database says where the threads are. |
| `database.caSecret` | object |  | CASecret names the key of a Secret with the certificate of an authority of your own, for a URL with sslmode=verify-full or verify-ca. The key is ca.crt by default. |
| `database.caSecret.key` | text |  | Key in the Secret. What it is by default is said where the reference is. |
| `database.caSecret.name` | text, required |  | Name of the Secret. |
| `database.catchUps` | integer |  | CatchUps is how many live readers that are behind may read the database at once at an instance. The default is half of poolSize, and at least 2. |
| `database.directURLSecret` | object |  | DirectURLSecret says that the URL in urlSecret goes through a pooler, and names the key with one that doesn't, for the migrations and the tokens. |
| `database.directURLSecret.key` | text |  | Key in the Secret. What it is by default is said where the reference is. |
| `database.directURLSecret.name` | text, required |  | Name of the Secret. |
| `database.maxConnections` | integer | `100` | MaxConnections is how many connections Postgres allows. The operator makes no more instances than fit, those that come and go during a rolling update included. 0 means that nothing is checked, which is for a pooler with a bound of its own. |
| `database.poolSize` | integer | `8` | PoolSize is how many connections an instance has for calls. |
| `database.reservedConnections` | integer | `5` | ReservedConnections are those of maxConnections that others need. |
| `database.schema` | text |  | Schema of Postgres that has the tables, if the URL has no search_path. It has to be there. |
| `database.urlSecret` | object, required |  | URLSecret names the key of a Secret that has the URL, such as postgres://user:password@host/botcore. The key is url by default. When the URL changes, even by a password only, all instances stop before those with the new one start. |
| `database.urlSecret.key` | text |  | Key in the Secret. What it is by default is said where the reference is. |
| `database.urlSecret.name` | text, required |  | Name of the Secret. |
| `env` | list of objects |  | Env has more settings, such as BOTCORE_LEASE_TTL. Those that the operator sets from other fields are refused. A secret belongs into a Secret, with valueFrom. |
| `env[].name` | text, required |  | Name of the variable. |
| `env[].value` | text |  | Value of the variable. |
| `env[].valueFrom` | object |  | ValueFrom takes the value from somewhere else. |
| `env[].valueFrom.configMapKeyRef` | ConfigMapKeySelector |  | ConfigMapKeyRef is a key of a ConfigMap in the same namespace. |
| `env[].valueFrom.secretKeyRef` | SecretKeySelector |  | SecretKeyRef is a key of a Secret in the same namespace. |
| `image` | text, required |  | Image of botcore, with a tag or a digest. A new one is an upgrade. |
| `imagePullPolicy` | `Always`, `IfNotPresent`, `Never` | `IfNotPresent` | ImagePullPolicy of the instances and of the operator's Jobs. |
| `imagePullSecrets` | list of objects |  | ImagePullSecrets for the image. |
| `imagePullSecrets[].name` | text |  | Name of the referent. This field is effectively required, but due to backwards compatibility is allowed to be empty. Instances of this type with an empty value here are almost certainly wrong. More info: https://kubernetes.io/docs/concepts/overview/working-with-objects/names/#names |
| `installationKeySecret` | object, required |  | InstallationKeySecret names the key of a Secret that has the installation key, which "botcore init" makes. The key is key by default. Every instance gets it as a file, and none starts without it. The operator never makes one. If another one is there, the instances are replaced one after the other, and those with a key that isn't the database's don't start. |
| `installationKeySecret.key` | text |  | Key in the Secret. What it is by default is said where the reference is. |
| `installationKeySecret.name` | text, required |  | Name of the Secret. |
| `migration` | object |  | Migration bounds the Job that changes the tables. |
| `migration.activeDeadlineSeconds` | integer | `1800` | ActiveDeadlineSeconds is how long the Job may take before it is stopped and tried again. No instance runs meanwhile. The versions of the tables that it has finished stay, and of the one that it was at, only the transaction that was going on is undone. So one transaction alone must take less. |
| `networkPolicy` | object |  | NetworkPolicy limits who may connect to the instances. |
| `networkPolicy.clientsFrom` | list of NetworkPolicyPeer |  | ClientsFrom is who may reach the port of the API. An empty list means everybody, because each call needs a token anyway. The runners of a RunnerPool and the operator always may. |
| `networkPolicy.enabled` | boolean | `true` | Enabled says whether there is one. |
| `networkPolicy.opsFrom` | list of NetworkPolicyPeer |  | OpsFrom is who may reach the port with the health and the metrics, which needs no token. An empty list means everybody. The operator and the kubelet always may. |
| `podDisruptionBudget` | object |  | PodDisruptionBudget keeps a drain of nodes from stopping too many instances. |
| `podDisruptionBudget.enabled` | boolean | `true` | Enabled says whether there is one. |
| `podDisruptionBudget.maxUnavailable` | number or text |  | MaxUnavailable is how many instances may be down at once for a reason that can wait, as a number or in percent. The default is 1. |
| `pods` | object |  | Pods has what else the pods of the instances get. |
| `pods.affinity` | Affinity |  | Affinity of the pods. |
| `pods.annotations` | map of texts |  | Annotations for the pods. |
| `pods.labels` | map of texts |  | Labels for the pods, besides those of the operator, which win. |
| `pods.nodeSelector` | map of texts |  | NodeSelector says which nodes the pods may run on. |
| `pods.priorityClassName` | text |  | PriorityClassName of the pods. |
| `pods.tolerations` | list of Toleration |  | Tolerations of the pods. |
| `pods.topologySpreadConstraints` | list of TopologySpreadConstraint |  | TopologySpreadConstraints replace the default, which spreads the pods over nodes and zones where that is possible. An empty list turns the default off. |
| `replicas` | integer |  | Replicas is how many instances there are, 2 by default. Not with autoscaling. |
| `resources` | ResourceRequirements |  | Resources of an instance. The default is to ask for 250m of CPU and 256Mi of memory, with a limit of 512Mi. |
| `service` | object |  | Service is how others in the cluster reach the instances. |
| `service.annotations` | map of texts |  | Annotations for the Service. |
| `service.port` | integer | `8080` | Port of the Service for clients and runners. |
| `service.type` | `ClusterIP`, `NodePort`, `LoadBalancer` | `ClusterIP` | Type of the Service. |
| `serviceAccount` | object |  | ServiceAccount of the instances and the operator's Jobs. |
| `serviceAccount.annotations` | map of texts |  | Annotations for the account that the operator makes, such as one that gives it a role of the cloud. |
| `serviceAccount.name` | text |  | Name of an account that is there already. Without it the operator makes one with the name of the workload. |
| `stop` | object |  | Stop says how an instance ends. |
| `stop.drainDelaySeconds` | integer | `10` | DrainDelaySeconds is how long an instance goes on answering after it was told to stop, while it says that it isn't ready, so that everybody who sends it calls finds out. |
| `stop.timeoutSeconds` | integer | `15` | TimeoutSeconds is how long the stop may take after that. |
| `suspend` | boolean |  | Suspend stops all instances and keeps the operator away from the database, for work on it such as a restore. When it is false again, the operator looks at the tables as if the image were new, and starts the instances. |
| `telemetry` | object |  | Telemetry says where traces and metrics are sent. |
| `telemetry.endpoint` | text, required |  | Endpoint is the collector's address for OTLP over HTTP, such as http://collector.monitoring:4318. |
| `telemetry.headersSecret` | object |  | HeadersSecret names the key of a Secret with the value of OTEL_EXPORTER_OTLP_HEADERS, such as "authorization=Bearer ...". |
| `telemetry.headersSecret.key` | text |  | Key in the Secret. What it is by default is said where the reference is. |
| `telemetry.headersSecret.name` | text, required |  | Name of the Secret. |
| `tls` | object |  | TLS has botcore itself serve TLS. |
| `tls.caSecret` | object |  | CASecret names the key of a Secret with the certificate that the runners of a RunnerPool check botcore's with. Without it they use the key ca.crt of SecretName if it is there, and what the system trusts if not. |
| `tls.caSecret.key` | text |  | Key in the Secret. What it is by default is said where the reference is. |
| `tls.caSecret.name` | text, required |  | Name of the Secret. |
| `tls.secretName` | text, required |  | SecretName is a Secret of the type kubernetes.io/tls, such as cert-manager makes. A renewed certificate is used without a restart. |

### Botcore status

| Field | Type | Default | |
|---|---|---|---|
| `conditions` | list of Condition |  | Conditions are Ready, Migrated, Progressing and Degraded. |
| `image` | text |  | Image that the instances have, or had when they were stopped. |
| `instances` | text |  | Instances is the ready ones of those that are wanted, such as 2/3. |
| `lastError` | text |  | LastError is the last thing that went wrong. It stays until something else does, or until the step that it was about has worked. |
| `observedGeneration` | integer |  | ObservedGeneration is the generation of the resource that this is about. |
| `outdated` | list of texts |  | Outdated are pods of an earlier image that should have ended. Either the tables have to change and can't while these are there, or they have changed, and botcore keeps these unready. |
| `phase` | text |  | Phase is the step that the operator is at: Checking, Stopping, Migrating, Rolling, Running, Refused, Suspended or Failed. |
| `readyReplicas` | integer |  | ReadyReplicas is how many of them are ready. |
| `replicas` | integer |  | Replicas is how many instances there are. |
| `schemaVersion` | integer |  | SchemaVersion is the version of the tables when the operator last asked. |
| `storeGeneration` | text |  | StoreGeneration is another number after each time that the database was restored or failed over. It is a text because it is larger than the numbers of JSON can be. The last digits can be rounded. |
| `url` | text |  | URL of botcore in the cluster. |
| `version` | text |  | Version of botcore in that image. |

## BotcoreToken

BotcoreToken is a token of an installation. The operator makes it, writes it into a
Secret and stores only its SHA-256 with botcore. It rotates the token when it is
asked to, and revokes it when the resource is deleted.

Short name: `bct`.

### BotcoreToken spec

| Field | Type | Default | |
|---|---|---|---|
| `botcore` | object, required |  | Botcore is the installation, in the same namespace. |
| `botcore.name` | text, required |  | Name of the resource. |
| `kind` | `service`, `runner`, `admin`, required |  | Kind is service for an app, runner for a runner and admin for everything. |
| `overlap` | text | `10m` | Overlap is how long the old token goes on working after the Secret has the new one, so that whoever uses it can load it. With 0s it is revoked at once. That of a RunnerPool also works for as long as a pod is there that may have it. |
| `rotation` | text |  | Rotation is any text. When it changes, the token is replaced by a new one. A date says best why. |
| `runtimes` | list of texts |  | Runtimes are those that a runner token may serve. |
| `scope` | text |  | Scope is what a service token may see at most, as tiers with slashes between them, such as acme/eng. The first is the tenant. |
| `secretName` | text |  | SecretName is the Secret that the operator makes, by default with the name of this resource. It has the keys token and url. The operator doesn't touch one that somebody else has made. |
| `spawns` | list of texts |  | Spawns are more runtimes on which the turns of a runner token may start children. |
| `tenants` | list of texts |  | Tenants are those whose threads a runner token may have. |
| `verbs` | list of texts |  | Verbs are what a service token may do there. |

### BotcoreToken status

| Field | Type | Default | |
|---|---|---|---|
| `active` | object |  | Active is the token in the Secret. |
| `active.grant` | text, required |  | Grant is a checksum of what the token may do. |
| `active.id` | text, required |  | ID of the token, which is no secret. "botcore token list" shows it. |
| `active.rotation` | text |  | Rotation is the one in the spec that the token was made for. |
| `active.runtimeIDs` | list of texts |  | RuntimeIDs are the runtime_id that botcore's metrics have for the runtimes of a runner token. botcore's database makes them, and botcore says them when it stores the token. The pools are scaled by them. |
| `active.sha256` | text, required |  | SHA256 of the token, in hexadecimal, as botcore stores it. |
| `active.since` | text, required |  | Since is when it was made or, for the active one, when it came into the Secret. |
| `active.storeGeneration` | text |  | StoreGeneration is that of the database that is known to have the token. When it changes, the operator stores the same token again, because a restored database may not have it. |
| `conditions` | list of Condition |  | Conditions are Ready, Progressing and Degraded. |
| `installation` | object |  | Installation is what the last Job for this token ran with, so that the token can be revoked although the Botcore is gone. |
| `installation.caSecret` | object |  | CASecret is the authority of the database's certificate. |
| `installation.caSecret.key` | text |  | Key in the Secret. What it is by default is said where the reference is. |
| `installation.caSecret.name` | text, required |  | Name of the Secret. |
| `installation.image` | text, required |  | Image of botcore. |
| `installation.imagePullPolicy` | text |  | ImagePullPolicy of the image. |
| `installation.imagePullSecrets` | list of objects |  | ImagePullSecrets for the image. |
| `installation.imagePullSecrets[].name` | text |  | Name of the referent. This field is effectively required, but due to backwards compatibility is allowed to be empty. Instances of this type with an empty value here are almost certainly wrong. More info: https://kubernetes.io/docs/concepts/overview/working-with-objects/names/#names |
| `installation.schema` | text |  | Schema of Postgres. |
| `installation.serviceAccountName` | text |  | ServiceAccountName that the Job runs as. |
| `installation.urlSecret` | object, required |  | URLSecret is where the database URL is. |
| `installation.urlSecret.key` | text |  | Key in the Secret. What it is by default is said where the reference is. |
| `installation.urlSecret.name` | text, required |  | Name of the Secret. |
| `observedGeneration` | integer |  | ObservedGeneration is the generation of the resource that this is about. |
| `pending` | object |  | Pending is a token that is being stored and is in no Secret yet. |
| `pending.grant` | text, required |  | Grant is a checksum of what the token may do. |
| `pending.id` | text, required |  | ID of the token, which is no secret. "botcore token list" shows it. |
| `pending.rotation` | text |  | Rotation is the one in the spec that the token was made for. |
| `pending.runtimeIDs` | list of texts |  | RuntimeIDs are the runtime_id that botcore's metrics have for the runtimes of a runner token. botcore's database makes them, and botcore says them when it stores the token. The pools are scaled by them. |
| `pending.sha256` | text, required |  | SHA256 of the token, in hexadecimal, as botcore stores it. |
| `pending.since` | text, required |  | Since is when it was made or, for the active one, when it came into the Secret. |
| `pending.storeGeneration` | text |  | StoreGeneration is that of the database that is known to have the token. When it changes, the operator stores the same token again, because a restored database may not have it. |
| `retiring` | list of objects |  | Retiring are tokens that are to be revoked, and when. Those that were in the Secret are in the order in which they came there. |
| `retiring[].id` | text, required |  | ID of the token. |
| `retiring[].revokeAt` | text, required |  | RevokeAt is when. |
| `retiring[].since` | text |  | Since is when it came into the Secret. Without it, it never was there. |
| `secretName` | text |  | SecretName is the Secret with the token. |

## RunnerPool

RunnerPool is a number of runners with the same image. The operator makes their
token, tells them where botcore is, and scales them.

Short name: `rp`.

### RunnerPool spec

| Field | Type | Default | |
|---|---|---|---|
| `args` | list of texts |  | Args for it. |
| `botcore` | object, required |  | Botcore is the installation that they work for, in the same namespace. |
| `botcore.name` | text, required |  | Name of the resource. |
| `command` | list of texts |  | Command replaces the entry point of the image. |
| `env` | list of objects |  | Env has more variables, such as keys of models from a Secret. |
| `env[].name` | text, required |  | Name of the variable. |
| `env[].value` | text |  | Value of the variable. |
| `env[].valueFrom` | object |  | ValueFrom takes the value from somewhere else. |
| `env[].valueFrom.configMapKeyRef` | ConfigMapKeySelector |  | ConfigMapKeyRef is a key of a ConfigMap in the same namespace. |
| `env[].valueFrom.secretKeyRef` | SecretKeySelector |  | SecretKeyRef is a key of a Secret in the same namespace. |
| `gracePeriodSeconds` | integer | `60` | GracePeriodSeconds is how long a pod has to finish or give back its turns after it was told to stop, and before it is killed. The operator can't see the runner's own limits, which are in its code: this must be at least FinishTimeout (0 by default) and PauseTimeout (30 by default) together, and 5 more. |
| `image` | text, required |  | Image of the runner. It gets BOTCORE_URL, BOTCORE_TOKEN, BOTCORE_RUNNER_SLOTS and BOTCORE_RUNNER_GRACE_SECONDS in its environment, and has to use them. |
| `imagePullPolicy` | `Always`, `IfNotPresent`, `Never` | `IfNotPresent` | ImagePullPolicy of the image. |
| `imagePullSecrets` | list of objects |  | ImagePullSecrets for the image. |
| `imagePullSecrets[].name` | text |  | Name of the referent. This field is effectively required, but due to backwards compatibility is allowed to be empty. Instances of this type with an empty value here are almost certainly wrong. More info: https://kubernetes.io/docs/concepts/overview/working-with-objects/names/#names |
| `livenessProbe` | Probe |  | LivenessProbe says when a pod has to be started again. It shouldn't go by whether the runner reaches botcore: a restart doesn't bring that back, and breaks its turns off. |
| `minReadySeconds` | integer | `10` | MinReadySeconds is how long a new pod has to be ready before an old one is stopped, so that an image that ends right after its start doesn't replace one that works. |
| `networkPolicy` | object |  | NetworkPolicy limits what the pods may connect to. Nobody may connect to them. |
| `networkPolicy.egress` | list of NetworkPolicyEgressRule |  | Egress is what the pods may connect to besides botcore and DNS, such as the models that they call. One empty rule, {}, allows everything. |
| `networkPolicy.enabled` | boolean | `true` | Enabled says whether there is one. |
| `pods` | object |  | Pods has what else the pods get. |
| `pods.affinity` | Affinity |  | Affinity of the pods. |
| `pods.annotations` | map of texts |  | Annotations for the pods. |
| `pods.labels` | map of texts |  | Labels for the pods, besides those of the operator, which win. |
| `pods.nodeSelector` | map of texts |  | NodeSelector says which nodes the pods may run on. |
| `pods.priorityClassName` | text |  | PriorityClassName of the pods. |
| `pods.tolerations` | list of Toleration |  | Tolerations of the pods. |
| `pods.topologySpreadConstraints` | list of TopologySpreadConstraint |  | TopologySpreadConstraints replace the default, which spreads the pods over nodes and zones where that is possible. An empty list turns the default off. |
| `readinessProbe` | Probe |  | ReadinessProbe says when a pod works. Without it, a pod is ready as soon as it runs. A new pod has to be ready before an old one is stopped. |
| `resources` | ResourceRequirements |  | Resources of a pod. |
| `runAsUser` | integer |  | RunAsUser is the user id of the pods, which must not be 0. It is needed if the image names no user, or one by name. |
| `runtimes` | list of texts, required |  | Runtimes that the runners serve. Their token allows these and no others, and the pool is scaled by what is queued for them. |
| `scaling` | object |  | Scaling says how many pods there are. |
| `scaling.keda` | object |  | KEDA has what a ScaledObject needs. |
| `scaling.keda.authenticationRef` | object |  | AuthenticationRef names a TriggerAuthentication for it. |
| `scaling.keda.authenticationRef.name` | text, required |  | Name of the resource. |
| `scaling.keda.prometheusURL` | text, required |  | PrometheusURL is the address of the Prometheus that has botcore's metrics. |
| `scaling.max` | integer | `10` | Max is the most pods. |
| `scaling.maxWaitSeconds` | integer | `60` | MaxWaitSeconds is for turns that wait although there should be enough pods: there is one pod more for each time that the oldest has waited this long, up to twice as many as the number of turns needs. 0 turns that off. For the mode Operator. |
| `scaling.min` | integer | `1` | Min is the fewest pods. With 0, there is none while nothing is queued. |
| `scaling.mode` | `Operator`, `KEDA`, `HPA`, `None` | `Operator` | Mode says who chooses the number: Operator, KEDA, HPA or None. |
| `scaling.scaleDownAfterSeconds` | integer | `300` | ScaleDownAfterSeconds is how long fewer pods have to be enough before there are fewer. For the modes Operator, KEDA and HPA. |
| `serviceAccount` | object |  | ServiceAccount of the pods. |
| `serviceAccount.annotations` | map of texts |  | Annotations for the account that the operator makes, such as one that gives it a role of the cloud. |
| `serviceAccount.name` | text |  | Name of an account that is there already. Without it the operator makes one with the name of the workload. |
| `slots` | integer | `10` | Slots is how many threads one pod holds at once at most. |
| `spawns` | list of texts |  | Spawns are more runtimes on which their turns may start children. |
| `tenants` | list of texts, required |  | Tenants whose threads the runners may have. |

### RunnerPool status

| Field | Type | Default | |
|---|---|---|---|
| `conditions` | list of Condition |  | Conditions are Ready, Scaling, Progressing and Degraded. |
| `observedGeneration` | integer |  | ObservedGeneration is the generation of the resource that this is about. |
| `oldestQueued` | text |  | OldestQueued is how long the oldest of them had waited, such as 12s. |
| `pods` | text |  | Pods is the ready ones of those that are wanted, such as 2/3. |
| `queuedTurns` | integer |  | QueuedTurns is how many turns of the runtimes waited for a runner when the operator last asked. Pools that share a runtime all have the same turns here. |
| `readyReplicas` | integer |  | ReadyReplicas is how many of them are ready. |
| `replicas` | integer |  | Replicas is how many pods there are. |
| `scaleDownSince` | text |  | ScaleDownSince is since when fewer pods would have been enough. |
| `scaleDownTo` | integer |  | ScaleDownTo is the most pods that were needed at any moment since then. |
| `tokenID` | text |  | TokenID is the id of the token that new pods get. |
