# botcore on Kubernetes

The [Helm chart](../deploy/chart/botcore/README.md) installs botcore in one of two ways:

- **With the operator**, which is the default. You describe installations, tokens and runners as
  [resources](#the-operator), and the operator does the steps of an upgrade in the right order.
  [All their fields](kubernetes-resources.md) have a page of their own.
- **Without it**, with `operator.enabled=false`. The chart makes plain resources, and you do some steps
  by hand.

Coding agents in microVMs, on nodes with KVM, have [a chart and a guide of their own](kubernetes-agent-hosts.md).

You need Kubernetes 1.30 or newer, Helm 3 or 4, and a Postgres. The chart brings none, but has
[a small one](../deploy/chart/botcore/examples/postgres.yaml) for trying botcore out.

> Nothing is released yet. The commands with `oci://ghcr.io/…` work from the first release on. Until then, go through
> [Before the first release](#before-the-first-release), which goes from a clone to a first reply.

## Before the first release

The chart and the images aren't at ghcr.io yet, so build the images in a clone of this repository and install the chart
from there. You need Docker, Go 1.27, `make`, `jq`, Helm and `kubectl`. All commands run in the clone.

This takes about 10 minutes. botcore, its operator and the small Postgres ask for 0.8 CPUs and 832 MiB of memory together,
and use about 150 MiB while nothing happens.

### 1. The images

The chart of a clone has the version `0.0.0-dev` and looks for images with that tag. So build them with it:

```sh
make botcore                                     # bin/botcore, for "botcore init"
make image operator-image VERSION=v0.0.0-dev
```

A runner is a program of your own. For a start, take the one of [Write a runner](runners.md), which repeats what it is told:

```sh
mkdir -p bin/echo-runner
(cd example && CGO_ENABLED=0 GOOS=linux go build -o ../bin/echo-runner/runner ./cmd/minimal)
printf 'FROM scratch\nCOPY runner /runner\nUSER 65532:65532\nENTRYPOINT ["/runner"]\n' |
  docker build -t echo-runner:dev -f - bin/echo-runner
```

An agent that calls a model over HTTPS also needs the certificates of the public authorities, which `scratch` doesn't have.
`FROM gcr.io/distroless/static-debian12:nonroot` has them.

### 2. Hand them to the cluster

**k3s on this machine** has its own store of images:

```sh
docker save ghcr.io/prettysmartdev/botcore:0.0.0-dev ghcr.io/prettysmartdev/botcore-operator:0.0.0-dev echo-runner:dev |
  sudo k3s ctr images import -
mkdir -p ~/.kube && sudo k3s kubectl config view --raw > ~/.kube/k3s.yaml && chmod 600 ~/.kube/k3s.yaml
export KUBECONFIG=~/.kube/k3s.yaml
```

If a disk is more than 85% full, Kubernetes deletes images that no pod uses. These can't be pulled again, and a pod that needs
one stays in `ImagePullBackOff`. Make room and import them again.

**kind**: `kind load docker-image` with the three names.

**A cluster elsewhere** pulls from a registry. Name the images after yours, and push them:

```sh
export REGISTRY=registry.example.com/you
make image operator-image VERSION=v0.0.0-dev IMAGE=$REGISTRY/botcore
docker tag echo-runner:dev $REGISTRY/echo-runner:dev
for i in botcore:0.0.0-dev botcore-operator:0.0.0-dev echo-runner:dev; do docker push $REGISTRY/$i; done
```

They are for the processor of the machine that builds them. From a Mac with Apple's processor to a cluster on x86-64, put
`DOCKER_DEFAULT_PLATFORM=linux/amd64` before `make` and `docker build`, and `GOARCH=amd64` before `go build`. If the registry
needs a login, make a Secret with `kubectl -n botcore create secret docker-registry regcred …`, once there is the namespace. A
`RunnerPool` names it with `imagePullSecrets: [{name: regcred}]`.

### 3. Install

```sh
kubectl create namespace botcore
bin/botcore init        # answer "c" for the namespace, and then "botcore"
kubectl -n botcore apply -f deploy/chart/botcore/examples/postgres.yaml
helm install botcore deploy/chart/botcore -n botcore -f deploy/chart/botcore/examples/values-in-cluster.yaml
```

For a database of your own, leave `postgres.yaml` and the last line's `-f` out, make the Secret `botcore-database` as
[below](#install), and name both Secrets with `--set` as there. For images from your registry, add

```sh
  --set image.repository=$REGISTRY/botcore --set operator.image.repository=$REGISTRY/botcore-operator \
  --set 'image.pullSecrets={regcred}'     # only if the registry needs a login
```

Then wait:

```sh
kubectl -n botcore wait --for=condition=Ready botcore/botcore --timeout=3m
kubectl -n botcore get botcore,pods
```

If that doesn't come, `kubectl -n botcore get botcore` without a status means that the operator itself doesn't run: look at
`kubectl -n botcore get pods`. Else `kubectl -n botcore describe botcore botcore` says under "Conditions" what is missing.

### 4. A runner, a token and a first reply

```sh
sed 's|registry.example.com/echo-runner:1.0.0|echo-runner:dev|' deploy/chart/botcore/examples/runnerpool.yaml |
  kubectl -n botcore apply -f -                  # with a registry: $REGISTRY/echo-runner:dev
kubectl -n botcore wait --for=condition=Ready runnerpool/echo botcoretoken/echo-service --timeout=2m
kubectl -n botcore port-forward svc/botcore 8080:8080     # stays open. Go on in another terminal
```

```sh
TOKEN=$(kubectl -n botcore get secret echo-service -o jsonpath='{.data.token}' | base64 -d)
call() { curl -s -H "Authorization: Bearer $TOKEN" -H 'Botcore-Protocol-Version: 2' -H 'Content-Type: application/json' "http://127.0.0.1:8080/botcore.v1.ClientService/$1" -d "$2"; }

THREAD=$(call CreateThread '{"scope":["acme"],"runtime":"echo"}' | jq -r .threadId)
call Submit "{\"threadId\":\"$THREAD\",\"key\":\"first\",\"input\":[{\"role\":\"user\",\"text\":\"hello\"}]}"
call ListEvents "{\"threadId\":\"$THREAD\"}" | jq -r '.events[]? | "\(.type) \(.data // "" | @base64d)"'
```

```
turn.started {"input": [{"role": "user", "text": "hello"}], "attempt": 1}
step.text {"text": "You said: hello", "offset": 0, "attempt": 1}
turn.ended {"status": "done"}
```

If that isn't all there yet, run the last command again. The runner of the starter that `botcore new` writes runs in the same way, with
`args: [runner]` in the `RunnerPool`.

`kubectl port-forward` holds on to one pod, and ends when that pod does. A program that has to go on while pods are
replaced belongs into the cluster, where it uses `http://botcore.botcore.svc:8080`, or behind [a gateway](#gateways-and-streams).

### 5. After a change

Kubernetes starts no pod anew for an image with the same name. So give each build a version of its own, hand the images over as
in step 2, and upgrade:

```sh
make image operator-image VERSION=v0.0.0-dev.2
kubectl apply --server-side --force-conflicts -f deploy/chart/botcore/crds/
helm upgrade botcore deploy/chart/botcore -n botcore --reuse-values \
  --set image.tag=0.0.0-dev.2 --set operator.image.tag=0.0.0-dev.2
```

[What the operator then does](#with-the-operator) depends on whether the tables have changed.

### 6. Remove it all

```sh
kubectl -n botcore delete runnerpool,botcoretoken --all
helm uninstall botcore -n botcore
kubectl delete namespace botcore                 # the Secrets, and the small Postgres with its data
kubectl delete crd botcores.botcore.prettysmart.dev botcoretokens.botcore.prettysmart.dev runnerpools.botcore.prettysmart.dev
```

If the operator has never run, for example because its image wasn't there, `helm uninstall` waits for 5 minutes and fails. Then use
`helm uninstall botcore -n botcore --no-hooks`.

Don't delete the namespace first. It then stays in `Terminating`, because the operator is gone before it has revoked the
tokens. If that has happened, let the tokens go:

```sh
kubectl -n botcore get botcoretoken -o name |
  xargs -I{} kubectl -n botcore patch {} --type merge -p '{"metadata":{"finalizers":null}}'
```

## Install

Make a namespace, and then the installation key:

```sh
kubectl create namespace botcore
botcore init
```

`botcore init` makes the key and shows it once. **Save it in a password manager or an encrypted vault.** Then it
offers to make the Secret `botcore-installation-key` with your own `kubectl`: answer with the namespace `botcore`.
If you don't want that, or may not make Secrets, it writes the key to a file and prints the command that makes the
Secret from it. In a script, these two do the same:

```sh
botcore key create --output FILE
kubectl -n botcore create secret generic botcore-installation-key --from-file=key=FILE
```

Every instance gets the key as a file that it can only read, and none starts without it. The database never has
it. If you lose it, no thread, message or token is lost. But you then need a new one, and
[replacing it](#another-installation-key) stops all instances, changes the identifiers in metrics and traces and
ends the page tokens that are in use.

Then make a Secret with the URL of the database:

```sh
kubectl -n botcore create secret generic botcore-database \
  --from-literal=url='postgres://botcore:PASSWORD@db.example.com/botcore?sslmode=verify-full'
```

Or, to try it out, the Postgres of the examples, which has that Secret with it:

```sh
kubectl -n botcore apply -f deploy/chart/botcore/examples/postgres.yaml
```

In the user, the password and the name of the database, write `@` as `%40` and `/` as `%2F`. A URL with
more than one `@` is refused, but for those in its options.

Then install the chart:

```sh
helm install botcore oci://ghcr.io/prettysmartdev/charts/botcore --version VERSION \
  -n botcore --set installationKey.existingSecret.name=botcore-installation-key \
  --set database.existingSecret.name=botcore-database
```

Without the name of the key's Secret, the chart fails and says how to make it.

The namespace can have the label `pod-security.kubernetes.io/enforce=restricted`. Every pod of the
chart keeps to that.

Give the pods as many connections as Postgres has for them: `database.maxConnections` is
`max_connections` of Postgres, 100 by default. The chart refuses values with which botcore could
need more, and says the numbers. [Its README](../deploy/chart/botcore/README.md#connections-to-postgres)
has the sum.

## The first tokens and runners

With the operator, both are resources, a [`BotcoreToken`](#tokens) and a [`RunnerPool`](#runners).
[`runnerpool.yaml`](../deploy/chart/botcore/examples/runnerpool.yaml) is an example with a pool of
runners and a token for a service:

```sh
kubectl -n botcore apply -f runnerpool.yaml
kubectl -n botcore get runnerpool,botcoretoken
```

Without it, make the tokens with the command line in a pod of botcore. Each is shown once:

```sh
kubectl -n botcore exec deploy/botcore -c botcore -- /botcore token create service --scope acme --verbs read,write,decide
kubectl -n botcore exec deploy/botcore -c botcore -- /botcore token create runner --runtime echo --tenant acme
```

Put the second into a Secret, and run your runners as in
[`runner.yaml`](../deploy/chart/botcore/examples/runner.yaml). Its labels put them under the chart's
NetworkPolicy for runners.

Services in the cluster reach botcore at `http://botcore.botcore.svc:8080`, or with `https` if botcore
has a certificate.

## Upgrade

Look at the notes of the release first. They say whether it changes botcore's tables.

### With the operator

Helm installs the definitions of the resources once and never changes them. So bring them up to date
first, and then the rest:

```sh
helm show crds oci://ghcr.io/prettysmartdev/charts/botcore --version VERSION |
  kubectl apply --server-side --force-conflicts -f -
helm upgrade botcore oci://ghcr.io/prettysmartdev/charts/botcore --version VERSION -n botcore -f values.yaml
```

`helm upgrade` returns before the operator is done. `kubectl -n botcore get botcore` shows how far it is.
The new version of the operator then asks the database, with the new image of botcore, what tables it has:

- **The tables are right.** The instances are replaced one after the other, and there is no downtime.
- **They have to be migrated.** All instances stop. Once no pod is left, the migration runs, and then the new instances start. Until then nothing answers.
- **They are newer than the image.** The upgrade is refused with the condition `Degraded`, the reason `DowngradeRefused` and an Event. Nothing is changed, and the old instances go on. If the URL of the database has changed too, they have stopped before the operator could know that, and none runs.
- **The database can't be reached.** Nothing is changed until it can.
- **The cluster wouldn't take what is to be made**, for example because a request for memory is over its limit, or because of a quota. The operator asks for that before it changes or stops anything, whether the tables have to change or not. What runs stays as it is, down to the Service and the address that the runners of a `RunnerPool` have, and the condition has the reason `ObjectRefused` and what the cluster said. A cluster can also refuse the pods alone, which nobody knows before they are made: then `Degraded` has what Kubernetes says.

If a migration fails, it is tried again until it works, and no instance runs meanwhile. That is on purpose: a correct database comes before a short downtime. If you put the old image back before anything was changed, the old instances start again, once no pod is left that was told to stop.

A migration that takes longer than `migration.activeDeadlineSeconds`, 30 minutes by default, is stopped and tried again. The condition is `Degraded` meanwhile, with the reason `MigrationFailed`. botcore changes the tables version by version: those that were finished stay, and the next try goes on with the one after them. Of that one, only the transaction that was going on is undone. A version can have several, and the earlier ones stay too. So a single transaction that needs more time than that never gets done until you raise the number. With millions of threads, look at the notes of the release first for how long its migration takes. The other Jobs of the operator only take a moment, and are stopped after 10 minutes.

[What a downtime does to turns that run](#turns-that-run-in-a-downtime) is the same as without the operator.

An old instance that can't be stopped, such as one on a node that was lost, holds the migration up. The condition says `InstanceSurvives` and which pod it is. Look at its node. The operator never deletes such a pod by force, because it could still run. If the pod should have ended before the upgrade, nothing is stopped and the old version goes on. If its node is lost only then, all instances have stopped already, and none runs, not with the old image either, until the pod is gone. Once you are sure that the node is off, delete its Node object, or the pod with `kubectl delete pod --grace-period=0 --force`.

When the URL of the database changes, all instances stop, and only then does the operator ask the database and start new ones. The operator can't tell a new password from another database, and instances of two databases must never work beside each other. So a new password costs a short downtime: the old instances have to end, two Jobs run, and the new ones start. Choose the moment for it, and keep the old password valid until the new instances run. An instance on a node that was lost holds this up too, and then none runs until its pod is gone, so look for one before. With a URL that is wrong, nothing runs until it is right again: the condition says `CheckFailed`. With one of a database whose tables are too new for the image, it says `DowngradeRefused`, and nothing runs either. The same goes for `database.schema`, for the URL that goes past a pooler, and for the name of a Secret.

A new certificate of the database's authority replaces the instances one after the other. What else changes in a Secret, such as its annotations, changes nothing here. If the Secret or its key is gone, what runs goes on. If only another one of them is gone, for example that of the certificate, a new URL still stops all instances.

A container reads the URL when it starts, and the operator can only compare the Secret with what it last gave the instances. So change the URL only while the operator runs, and give it time to stop the instances before you change it again. If the URL changes while the operator is away, or changes and changes back before it has looked, an instance that starts in between works on the other database beside the rest. If you can't be sure of that, set `suspend: true` first, wait until no instance runs, change the URL and set it to `false` again.

`suspend: true` stops all instances and keeps the operator away from the database. Set it before you restore a database or move it, and set it back when the database and its URL are as they should be. [Then look at the tokens](#after-a-restore).

A changed installation key replaces the instances one after the other too. A new instance whose key isn't the one that the database knows ends before it serves anything, so with a wrong key the update stops at its first pod and the old instances go on. Put the right key back, or [replace it for good](#another-installation-key). If the Secret is gone or has no key that can be used, nothing is changed and what runs goes on, but a pod that has to start again can't.

### Without the operator

If the tables stay as they are, `helm upgrade` is all. It replaces the pods one after the other, and
there are never fewer that are ready.

If they change, botcore has to be stopped first. That is a downtime: nothing is lost, but nothing is
answered or run until the new version is there.

```sh
kubectl -n botcore scale deploy/botcore --replicas=0
kubectl -n botcore wait --for=delete pod --timeout=2m \
  -l app.kubernetes.io/instance=botcore,app.kubernetes.io/component=server
helm upgrade botcore oci://ghcr.io/prettysmartdev/charts/botcore --version VERSION -n botcore -f values.yaml --timeout 30m
kubectl -n botcore scale deploy/botcore --replicas=2
```

Before it changes anything else, `helm upgrade` runs `botcore migrate` in a Job and waits for it. The last
line is for a Deployment with autoscaling, whose number of pods Helm leaves alone.

If you forget to stop the pods, the Job changes nothing and fails, `helm upgrade` fails with it, and the
old version goes on. `kubectl -n botcore logs job/botcore-migrate` says why. A migration that was
interrupted goes on where it was with the next `helm upgrade`.

The chart asks the cluster whether pods of the release are running. Tools that only render it, such as
Argo CD, can't. There the Job only ever makes the tables of an empty database. For an upgrade that changes
them, stop botcore, set `migration.mode` to `always` for this one time, and set it back afterwards.

### Back to an older version

An older botcore refuses tables that are newer than it. `botcore migrate` never makes them older. So go back
only if the upgrade left the tables alone, or restore a backup from before it.

- **With the operator,** `helm rollback` puts the old image back. If the tables are still right for it, the
  instances are replaced one after the other. If not, the downgrade is refused as above, and the instances that
  run go on.
- **Without it,** `helm rollback` runs no Job, so nothing asks before. If the tables are too new, the old version's
  pods never get ready, and the pods that run stay. Then go forward again, with `helm upgrade` to the newer version.

Helm never changes the definitions of the resources, also not back. The newer ones do for an older operator.

### Another installation key

If the key is lost, or somebody has seen it who shouldn't, give the installation a new one. That is a downtime. No
thread, message or token is lost, but the identifiers in metrics and traces change, and page tokens that are in use
stop working.

1. Stop all instances and wait until none runs: with the operator, `kubectl -n botcore patch botcore
   botcore --type merge -p '{"spec":{"suspend":true}}'`. Without it, scale the Deployment to 0 as
   [above](#without-the-operator).
2. Make a new key with `botcore key create --output FILE`, and save it as you did the first one.
3. Run `botcore key replace` with that file in `BOTCORE_INSTALLATION_KEY_FILE` and the URL of the database in
   `BOTCORE_DATABASE_URL`, from where the database can be reached. It refuses while an instance is alive. For a
   Postgres in the cluster, such as the one of the examples, open a way to it first, and put `127.0.0.1:5432` in
   place of its host into the URL:

   ```sh
   kubectl -n botcore port-forward svc/botcore-postgres 5432:5432   # in another terminal
   export BOTCORE_DATABASE_URL="$(kubectl -n botcore get secret botcore-database -o jsonpath='{.data.url}' |
     base64 -d | sed 's/@botcore-postgres:5432/@127.0.0.1:5432/')"
   BOTCORE_INSTALLATION_KEY_FILE=FILE botcore key replace
   ```

4. Put the key into the Secret:

   ```sh
   kubectl -n botcore create secret generic botcore-installation-key --from-file=key=FILE \
     --dry-run=client -o yaml | kubectl replace -f -
   ```

5. Start the instances again, with `"suspend":false` or with the number that there was, and delete the file.

The operator then works out anew what botcore's metrics call the runtimes of each `RunnerPool`.

### Turns that run in a downtime

The calls of apps fail until botcore is back. **Give each submit a key.** One that has a key can be repeated until
it is accepted, and its turn runs once. An app can't always tell whether a submit that failed was stored, so one
that is sent again without a key can make a second turn, and the agent does its work twice. The key is any text
of yours that is the same for the same input, such as the id of the message in your app: `Key` in Go, and `key`
in TypeScript and in JSON.

Runners go on with the turns that they have, and store the results once botcore is back. But if a runner
can't reach botcore for 20 seconds, it stops its turns. That is two thirds of `BOTCORE_LEASE_TTL`. Another
runner then goes on with them, but a turn fails if its runtime can't replay, or if it was in the middle of a
step with the effect `once`.

If that matters to you, stop your runners first, with `replicas: 0`, or with `scaling: {mode: None, min: 0}`
for a `RunnerPool`. Give them the time to finish: a turn that is handed back goes on elsewhere only if its
runtime can replay, and else fails as well. That time is `FinishTimeout` in the runner's code, and the grace
period of the pod has to have room for it. Start them again after the upgrade. Turns that are submitted until botcore stops wait for them.

## Uninstall

```sh
helm uninstall botcore -n botcore
```

With the operator, a Job first deletes the `Botcore` with its tokens and pools, and waits for that. If the
operator doesn't run at that moment, the Job fails and Helm stops. Get the operator to run again, or
remove the finalizers of the tokens by hand; they then stay valid in the database.

The Job waits for less than 5 minutes, and Helm by default no longer than that. If the runners of a pool
may take longer to end, delete the pools first, and wait until they are gone.

The Job is a hook of Helm's, `pre-delete`. Tools that render the chart and apply it
themselves don't all run it: with Argo CD, that depends on the version. If yours doesn't, delete the resources
[in the right order](#to-remove-it) before you delete the application.

What stays:

- The database, and every Secret and resource that you made yourself.
- The three definitions, because deleting them deletes every `Botcore` in the cluster:
  `kubectl get crd | grep botcore.prettysmart.dev`.
- With the operator, its Lease `botcore-operator.botcore.prettysmart.dev`, which holds nothing.
- After a failed upgrade, the Job `botcore-migrate` for a day, so that you can read its log.

### Install again on the same database

With the operator, the installation goes on with the database that it finds, and migrates it if the version is
newer. Without the operator, the Job of an install only makes the tables of an empty database, because the chart
can't see what else uses one that isn't empty. So if you install a version with newer tables than those that are
there, the Job fails, and says that they have to be migrated. Make sure that nothing else works with the
database, and install with `--set migration.mode=always` this one time.

### Switch between the two ways

The Deployment has the same name with the operator and without it, and neither takes over the other's. So
uninstall, and install again the other way with the same Secret. That is a downtime, and the database keeps everything.

- **From the chart alone to the operator:** the tokens that you made go on working. Make `BotcoreToken`s and
  `RunnerPool`s at your own pace.
- **From the operator to the chart alone:** the uninstall ends the pools and revokes the tokens of all
  `BotcoreToken`s. Make new tokens by hand after the install, and give them to your services and runners. Tokens
  that you made with the command line stay.

Some values are only for one of the two, such as most of `lifecycle`. The chart says so if one doesn't fit.

## Gateways and streams

Runners and live readers keep streams open for hours. So a gateway has to:

- pass on what comes at once, without collecting it.
- set no limit on how long a call takes.
- leave a stream alone on which nothing comes for a while. A reader of a quiet tenant is such a stream.

It should also speak HTTP/2 to botcore, without TLS (h2c) if botcore has no certificate. Everything works over
HTTP/1.1 too, but with HTTP/2 the streams of many readers and runners share a few connections. The port of the
Service says so with `appProtocol`, which gateways for the Gateway API follow.

When a gateway ends a stream at a limit, the SDK connects again and goes on where it was. A reader misses nothing and
sees nothing twice, but each time it takes a moment, so no limit is better.
[Operations](../aspec/devops/operations.md#behind-a-proxy) has more.

Runners that are in the cluster should go to the Service directly.

### Gateway API

```yaml
httpRoute:
  enabled: true
  parentRefs:
    - name: botcore
  hostnames: [botcore.example.com]
```

The chart makes the route, and turns its limits on time off. The Gateway is yours.
[`gateway-envoy.yaml`](../deploy/chart/botcore/examples/gateway-envoy.yaml) has one for Envoy Gateway, where the
route is enough: it also keeps quiet streams.

### Ingress

For Traefik, which only speaks HTTP/2 to botcore without TLS if it is told to:

```yaml
ingress:
  enabled: true
  className: traefik
  hosts: [botcore.example.com]
  tlsSecret: botcore-example-com
service:
  annotations:
    traefik.ingress.kubernetes.io/service.serversscheme: h2c # https if botcore has a certificate
```

Another controller has other annotations for the same: HTTP/2 to the backend, no buffering, and no limits on
time.

### TLS from botcore itself

botcore can have a certificate of its own, from a Secret of the type `kubernetes.io/tls`:

```yaml
tls:
  existingSecret: botcore-tls
```

or from cert-manager, with a `Certificate` that the chart makes:

```yaml
certificate:
  enabled: true
  issuerRef:
    name: internal
```

A renewed certificate is used without a restart. The kubelet can take a minute or two to bring it into the
pod.

## The pooler

PgBouncer lets more pods share the connections of Postgres.
[`values-pooler.yaml`](../deploy/chart/botcore/examples/values-pooler.yaml) shows the Secret and the values.
It runs in the mode `transaction`. The instances tell each other of news without the database, so the
pooler changes nothing about that. Only `bus: postgres` can't work in this mode, and the chart refuses it.
[Operations](../aspec/devops/operations.md#behind-a-pooler) has the modes, and what works in which.

You need it only if the sum above doesn't fit into `max_connections`, and that can't be raised.

## Metrics, alerts and traces

```yaml
metrics:
  podMonitor:
    enabled: true
  prometheusRule:
    enabled: true
  dashboard:
    enabled: true
telemetry:
  endpoint: http://otel-collector.monitoring:4318
```

The first two need the Prometheus Operator. Prometheus often picks them by a label, which
`metrics.podMonitor.labels` and `metrics.prometheusRule.labels` add. The metrics need no token, so the
NetworkPolicy lets only the namespace `monitoring` at them: `networkPolicy.monitoring` changes that.

Without the Prometheus Operator, scrape the port `ops` of the pods at `/metrics`.

## Scaling

The autoscaler goes by CPU, for which the cluster needs the metrics server. With an adapter that brings
metrics of Prometheus to the autoscaler, it can go by botcore's own as well:

```yaml
autoscaling:
  metrics:
    - type: Pods
      pods:
        metric:
          name: botcore_calls_per_second # rate(botcore_calls_total[1m]), a rule of the adapter
        target:
          type: AverageValue
          averageValue: "200"
```

### Sizing

The defaults are 250m of CPU and 256Mi of memory with a limit of 512Mi. This is what one pod with them did:

| Threads that are busy | Turns per second | CPU of the pod | Memory at most | Connections at most |
|---|---|---|---|---|
| 0 | 0 | | 14 MiB | 10 |
| 10 | 10 | 0.35 cores | 25 MiB | 11 |
| 25 | 24 | 0.60 cores | 32 MiB | 13 |
| 50 | 47 | 0.92 cores | 38 MiB | 13 |
| 100 | 75 | 1.16 cores | 46 MiB | 13 |

A turn took a second on average, with two steps and eight pieces of text, and three readers followed all of
them. The pod could have 15 connections with the default `poolSize`, two of them for the bus
`postgres` that it ran with. With `nats`, the default, it has two fewer. With 200 busy threads it did 55 turns per
second, and some submits failed as `unavailable`, because writes had all the connections that they may use.

These numbers are from a test cluster on one machine with 4 cores, which also ran Postgres, the
runners and the clients. It was 89% busy at 100 threads, so that row is as much the limit of the machine
as of the pod. They say what a pod needs for a load like this one, and not what botcore can do on machines
of its own, with a database elsewhere, with thousands of readers, with long texts or over days. Measure
your own load before you rely on a number.

So the 250m are for a pod with few turns, up to about 7 per second here. One that has more takes more, if the
node has it to spare. If you know that yours will have, request it: 1 core for about 50 turns per second.

There is no limit for CPU. botcore would be slowed down at one even when the node has time left, and a
runner whose lease isn't renewed in time looks lost. The limit for memory protects the node.

## Network policies

The chart limits who may connect to what, if the cluster's network enforces NetworkPolicies:

| Pods | Who reaches them | What they reach |
|---|---|---|
| botcore | Everybody at the API, or `networkPolicy.clients`. `networkPolicy.monitoring` at the port for metrics and health. The other instances of the same installation at port 6222 | The other instances, Postgres, the DNS, the collector for telemetry |
| The Job for the migration | Nobody | Postgres and the DNS |
| The pooler | botcore | Postgres and the DNS |
| The operator | Nobody, or `networkPolicy.monitoring` at its metrics | Everything, because the address of the cluster's API differs everywhere |
| Runners with the labels of the example | Nobody | botcore, the DNS and `networkPolicy.runners.extraEgress` |

A NetworkPolicy knows pods and addresses, and no names. So for a Postgres outside of the cluster the chart
allows port 5432 at any address, unless `networkPolicy.database` has its addresses. If these can change, use
the firewall of the database as well.

Where policies are enforced, the network needs a moment to learn the address of a new pod, and refuses its
connections until then. So the migration waits for the database, and a new pod of botcore does for up to 30
seconds (`botcore serve --wait 30s`). After that it starts again. In manifests of
your own, the variable `BOTCORE_WAIT=30s` does the same. The chart always sets the flag, which wins, so it
refuses the variable in `settings`. A
setting that is wrong, such as a password or a certificate of Postgres that the URL doesn't accept, isn't waited
for: the log says it at once.

**Keep the policy on port 6222, the one for the other instances.** The instances let nobody in there who doesn't
have the installation key. But whoever has the key and reaches the port can join them.

## Several installations

- In several namespaces: install the chart in each. Each has its own operator, which looks after its
  namespace. Or one for all: `operator.watchNamespaces: ["*"]` in the first, and `operator.install=false`
  in the others.
- In one database: give each a Postgres schema of its own, which has to exist, with `database.schema`.
  `database.maxConnections` is then the part of the connections that each may have.

## The operator

The operator installs botcore, migrates its database, makes tokens and runs runners. You describe them as three resources:

| Resource | What it is |
|---|---|
| `Botcore` | One installation: its instances, how to reach them, and its database |
| `BotcoreToken` | A token, which the operator writes into a Secret, rotates and revokes |
| `RunnerPool` | Runners with one image, with their own token, that are scaled by what is queued |

[All fields](kubernetes-resources.md) has the whole list. Everything that the operator does you can also do yourself, see
[By hand](#by-hand).

### Installations

The chart makes this resource from its values. Without the chart, you write it yourself, with the installation key
and the URL of the database in Secrets as [above](#install):

```yaml
apiVersion: botcore.prettysmart.dev/v1alpha1
kind: Botcore
metadata:
  name: botcore
spec:
  image: ghcr.io/prettysmartdev/botcore:1.2.3
  replicas: 2
  installationKeySecret: {name: botcore-installation-key}   # from "botcore init"
  database:
    urlSecret: {name: botcore-db}
```

```sh
kubectl get botcore,botcoretoken,runnerpool
kubectl describe botcore botcore   # the conditions, and the Events of what happened
```

The operator makes a Deployment, a Service, a ServiceAccount, a PodDisruptionBudget, a NetworkPolicy and, with `autoscaling`, a HorizontalPodAutoscaler, all with the name of the resource. The Secret `NAME-fingerprint` has a random key, with which the operator sees whether the database's URL or the installation key has changed, without writing down either. They go with it when it is deleted. The database stays. If there is something with that name already that the operator hasn't made, it leaves it alone and says so.

To upgrade, change `spec.image`. [What happens then](#with-the-operator) depends on the tables.

#### Its connections

Each instance has `poolSize` connections, up to `catchUps` and one more for live readers: 13 with the defaults. The bus `postgres` takes two more. The operator starts no more instances than fit into `maxConnections`, less `reservedConnections`, two for itself and those of two more instances, which there can be during an update. With the defaults that is 5. If you ask for more, it runs as many as fit, and the condition `Degraded` with the reason `ConnectionBound` has the numbers.

#### Its conditions

| Condition | True means |
|---|---|
| `Ready` | At least one instance answers |
| `Migrated` | The tables are what the running image needs |
| `Progressing` | Something is going on. The reason says what |
| `Degraded` | Something is wrong. The reason and the message say what |

Reasons of `Degraded`: `SecretMissing`, `InstallationKeyInvalid`, `CheckFailed`, `DowngradeRefused`, `OldLayout`, `InstanceSurvives`, `MigrationFailed`, `TooFewConnections`, `ConnectionBound`, `TablesNewer`, `NameTaken`, `ObjectRefused`. The last two come at a `BotcoreToken` and a `RunnerPool` as well. `SecretMissing` and `InstallationKeyInvalid` say which Secret and which key of it, and never what is in it. If a pod doesn't get ready, because its image isn't there, no node has room for it or its program ends, `Degraded` is true with the reason of what goes on, such as `WaitingForInstances` or `Starting`, and the message says which pod it is and why. While a pool or its token is refused, its pods stay as they were and are still scaled.

Events: `RollingUpdate`, `Stopping`, `MigrationStarted`, `Migrated`, `GenerationRaised`, `UpgradeRefused`, and one with the reason of `Degraded` whenever that begins.

### Tokens

```yaml
apiVersion: botcore.prettysmart.dev/v1alpha1
kind: BotcoreToken
metadata:
  name: shop
spec:
  botcore: {name: botcore}
  kind: service        # or runner, or admin
  scope: acme/shop
  verbs: [read, write]
```

The Secret `shop` then has two keys: `token`, and `url`, where botcore is in the cluster. The database gets only the SHA-256 of the token.

- **To rotate it,** write something else into `spec.rotation`, such as the date. The Secret gets a new token, and the old one works for `spec.overlap` more, 10 minutes by default. Programs that read the token at their start have to be restarted in that time.
- **The runners of a `RunnerPool`** are replaced by the operator. Their old token works for as long as a pod is there that may have it, also while that pod ends. A pod reads the Secret when it starts, so one that was made before a rotation may have the token from before it or any later one. All of those stay. So if the new pods never get ready, for example because of a wrong image, the old ones go on, and so does the old token, without a limit. The condition of the `BotcoreToken` says which token and which pods those are. To end it at once, run `botcore token revoke ID`.
- **If you change what it may do,** it is rotated too.
- **If you delete the Secret, or change the token in it,** the operator makes a new one, because nobody else has the old one. The old one is revoked after the overlap.
- **If you delete the resource,** its tokens are revoked, and only then does it go. With a `RunnerPool` that is deleted, that happens after its pods have ended, which can take `gracePeriodSeconds`. The condition then says `WaitingForPods`. If you delete only the `BotcoreToken` of a pool, it is revoked at once, and the pool gets another one.
- **After a restore of the database,** the operator stores the token again if the backup is from before it. If the database has it as revoked, it makes a new one. [Revoke again](#after-a-restore) what was revoked since the backup.

**The Secret exists only in the namespace of the `BotcoreToken`, which is that of its `Botcore`.** A pod can't read a Secret of another namespace. So a program in another one needs a copy, which the operator doesn't know: after each rotation you copy it again, and restart the program before `spec.overlap` is over. Agent hosts are such a program, and [their guide](kubernetes-agent-hosts.md#the-runner-token) has the commands.

Whoever may read Secrets in the namespace can read the token.

#### After a restore

A restored database has its tokens as they were at the time of the backup. One that was revoked later is valid again. That goes for tokens of the command line, for those of `BotcoreToken`s that were deleted since, and for those that a rotation had replaced. The operator stores what is missing, but it doesn't know of tokens that it no longer looks after. So revoke them again, as a step of every restore:

1. If the old database still answers, store what `botcore token list` says before you restore. It has all tokens with their ids, also the revoked ones. Better, keep such a list outside of the database all the time. The Event `Revoked` of the operator has the id too.
2. After the restore, before `suspend` goes back to false, compare that list with what `botcore token list` says now. The command line only needs the database's URL, and no instance.
3. Run `botcore token revoke ID` for each one that shouldn't work.

If you have no such list, revoke every token that you don't know. The ids that a `BotcoreToken` uses are in its status.

A move to another database is no different for the old one: whatever tokens it has at that time go on working there. That goes for those in the Secrets, which the operator stores in the new database too, and for those that a rotation has just replaced: the operator revokes them only in the database that the installation uses when their time has come. If the old database stays, and somebody could start botcore on it again, look at `botcore token list` there before you do, and revoke what shouldn't work.

#### A token that can't be revoked

If the database can't be reached, a deleted `BotcoreToken` stays, and the operator goes on trying. After 10 minutes it tries every 5 minutes, and the condition has the reason `RevokeFailed`. If the database is gone for good, let the resource go:

```sh
kubectl annotate botcoretoken shop botcore.prettysmart.dev/force-delete=true
```

If the database is still there, the token then works on. Revoke it yourself with `botcore token revoke ID`. The Event `NotRevoked` has the ids. The same goes for a namespace that is deleted: nothing can run there any more, so nothing is revoked. Delete the `BotcoreToken`s first if the database stays.

### Runners

```yaml
apiVersion: botcore.prettysmart.dev/v1alpha1
kind: RunnerPool
metadata:
  name: support
spec:
  botcore: {name: botcore}
  image: registry.example.com/support-runner:7
  runtimes: [support]
  tenants: [acme]
  slots: 10
  env:
    - name: MODEL_KEY
      valueFrom: {secretKeyRef: {name: model, key: key}}
  networkPolicy:
    egress:
      - ports: [{port: 443, protocol: TCP}]   # the model
  scaling: {min: 0, max: 20}
```

The image gets these variables, and your program has to use them:

| Variable | |
|---|---|
| `BOTCORE_URL`, `BOTCORE_TOKEN` | Where botcore is, and the pool's own token |
| `BOTCORE_RUNNER_SLOTS` | `slots`: how many threads the pod may hold at once |
| `BOTCORE_RUNNER_GRACE_SECONDS` | `gracePeriodSeconds`: when the pod is killed after it was told to stop |

The Deployment, the ServiceAccount, the NetworkPolicy and the `BotcoreToken` of a pool are called `NAME-runner`.

The SDKs read none of them by themselves. How long a runner goes on after it was told to stop is in its code: `FinishTimeout` (0 by default) for turns that run, and then `PauseTimeout` (30 seconds by default) to hand back what is left. In TypeScript they are `finishTimeout` and `pauseTimeout`. The operator can't see them, so `gracePeriodSeconds` has to be at least their sum and 5 more: the default of 60 has room for a `FinishTimeout` of 25 seconds. If it is shorter, the pod is killed in the middle, and its turns wait until their leases run out.

When a pool changes, a new pod has to be ready for `minReadySeconds`, 10 by default, before an old one is stopped. Without a `readinessProbe`, a pod is ready as soon as it runs, so an image that ends right after its start doesn't replace the old pods, and one that runs without working does. If your runner can say that it works, give the pool a `readinessProbe`. There is a `livenessProbe` too. It shouldn't go by whether the runner reaches botcore: a restart doesn't help there, and breaks off its turns. Both are as in a pod, and the kubelet can ask them although the NetworkPolicy lets nobody else in.

With TLS at botcore, the pods also get `SSL_CERT_DIR` and `NODE_EXTRA_CA_CERTS`, so that Go and Node trust the authority in `ca.crt`. A pool that sets one of the two itself keeps its own.

Nobody can connect to the pods, and they can connect to botcore and the DNS only, and to what `networkPolicy.egress` has. `egress: [{}]` allows everything.

#### Scaling

| Mode | Who sets the number of pods |
|---|---|
| `Operator` | The operator, by what waits and runs for the pool's runtimes. It needs nothing else in the cluster |
| `KEDA` | KEDA, with a ScaledObject that the operator makes. It reads the same numbers from your Prometheus |
| `HPA` | A HorizontalPodAutoscaler that the operator makes. It needs an adapter for external metrics |
| `None` | You: there are always `min` pods |

In the mode `Operator`:

- The number is what waits and runs, divided by `slots` and rounded up, between `min` and `max`.
- If a turn waits longer than `maxWaitSeconds` all the same, there are more, up to twice as many.
- More pods come at once. Fewer come only after fewer have been enough for `scaleDownAfterSeconds`.
- With `min: 0` there is no pod while nothing waits or runs. The operator looks every 5 seconds, and botcore counts every 15. So the first turn waits up to 20 seconds, and for as long as the pod takes to start.
- If botcore can't be asked, or its metrics don't have one of the pool's runtimes, the number stays, and the condition `Scaling` is false with the reason `NumbersMissing`.
- If two pools serve the same runtime, each counts all turns of it, because nobody can tell which of the two a turn will go to. There can be more pods than needed, never too few. Give the pools different runtimes if that costs too much.

A pod that goes takes no new turns. It finishes what it has within its `FinishTimeout`, and hands back the rest. Another runner goes on with that if the runtime can replay. That is no attempt the first 10 times since the turn last parked, whether it had begun on the pod or not. After that each time counts. If the runtime can't replay, the turn fails, so give such a runtime a `FinishTimeout` as long as its turns.

In the mode `HPA`, the adapter has to make the metric `botcore_runtime_turns_wanted` with the label `runtime_id`:

```
max by (runtime_id) (botcore_runtime_turns_ready) + max by (runtime_id) (botcore_runtime_turns_running)
```

The metrics have an identifier in place of a runtime's name. The operator works out those of a pool's runtimes from their names and the installation key, and keeps them in the status of the `BotcoreToken` `NAME-runner`. They follow the key when it changes. So it has no token of its own, and a runtime needs no thread before its pool can be scaled. Until the token of the pool is stored, also in another database after a change or a restore, and while the installation key can't be read, the condition `Scaling` is false with the reason `NumbersMissing`.

### The program

It runs as a Deployment, with one pod or more. Only one of them works at a time: the others wait for its Lease.

| Flag | Default | |
|---|---|---|
| `--watch-namespaces` | all | The namespaces to work in, with commas between them. With it, the operator needs its rights only there. The chart sets it from `operator.watchNamespaces`, by default to its own namespace |
| `--leader-elect` | `true` | Turn it off only for a single process on your own machine |
| `--metrics-bind-address` | `127.0.0.1:8080` | The operator's own metrics. On any address but a loopback one they have TLS, and whoever reads them needs a token of the cluster that may `get` `/metrics` |
| `--health-probe-bind-address` | `:8081` | `/healthz` and `/readyz` |

It needs `POD_NAMESPACE`, its own namespace. [`operator/config/rbac/role.yaml`](../operator/config/rbac/role.yaml) has the rights that it needs, besides those for its Lease and for Events in its own namespace. It can read all Secrets of the namespaces that it works in, because Kubernetes can't limit that to those that it makes. So anyone who can run a program as the operator can read them too.

Two operators must not work in the same namespace, unless they share a Lease.

While the operator is away, everything that it has made goes on. Nothing is scaled, rotated or upgraded.

#### To remove it

The operator has to be there to revoke tokens. Delete the resources first, and the operator last:

```sh
kubectl delete runnerpool,botcoretoken --all
kubectl delete botcore --all
```

`botcore-operator remove --namespace NS --name NAME` does the same for one installation, with the pools and tokens that refer to it, and waits until all is gone. The Helm chart runs that before an [uninstall](#uninstall).

### By hand

| The operator | You |
|---|---|
| Asks what the tables are | `botcore migrate --check` ends with 0 (up to date), 3 (migrate), 4 (newer) or 5 (can't be reached) |
| Upgrades with the same tables | Change the image of the Deployment |
| Upgrades with a migration | Scale the Deployment to 0, wait until no pod is left, run `botcore migrate`, change the image, and scale it back. An autoscaler does nothing while the number is 0 |
| Makes a token | `botcore token create service --scope acme/shop --verbs read,write`, and put it into a Secret |
| Rotates a token | Create another one, change the Secret, restart what uses it, and `botcore token revoke` the old one |
| Runs a pool | A Deployment with the token in `BOTCORE_TOKEN`, and a HorizontalPodAutoscaler or a ScaledObject on the metrics above |
