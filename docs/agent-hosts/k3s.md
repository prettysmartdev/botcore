# Agent hosts on k3s

From an empty machine to a turn that ran in a microVM, on one node. [The guide](../kubernetes-agent-hosts.md) explains the parts, and says [what of this was tested](../kubernetes-agent-hosts.md#tested). **This is experimental**, and the chart isn't released: everything here is built from a checkout.

You need:

- An x86-64 machine with Linux and KVM, 4 CPUs, 8 GB of memory and 40 GB of free disk. A virtual machine needs nested virtualization.
- `sudo`, Docker, Helm, `kubectl`, `make`, `curl`, `jq`, Git, and a checkout of this repository.
- A repository on GitHub that the agent may work on, and a token that may read and write its contents and nothing else.
- A key for a model. This page has Claude Code with a key of Anthropic's API. The turn at the end costs what a small task costs.

## 1. The ports

k3s listens on all addresses of the machine: on 6443 for the API server, on 10250 for the kubelet, and on 8472 (UDP) for the network between nodes. It can't keep them to the loopback, because the cluster's own pods reach the API server at the machine's address.

**On a machine with a public address, anybody can reach these ports unless a firewall is in the way**, over IPv6 as over IPv4. Both ask for a certificate or a token, and that is then all there is between the internet and a machine with a privileged pod. A machine in a private network, or behind a router that passes nothing on, needs no more than it has.

Where the firewall is, is yours to choose:

- **In your cloud.** Allow only SSH to the machine. Nothing changes on the machine itself.
- **On the machine.** These rules drop what arrives for k3s at the interface of the default route, and leave everything else as it is. They were tried on this page's machine, with Debian 13:

  ```sh
  IFACE=$(ip route show default | awk '{print $5; exit}')
  for t in iptables ip6tables; do
    sudo $t -t raw -I PREROUTING -i "$IFACE" -p tcp -m multiport --dports 6443,10250 -j DROP
    sudo $t -t raw -I PREROUTING -i "$IFACE" -p udp --dport 8472 -j DROP
  done
  ```

  They are gone when the machine starts again, unless you store them with what your distribution has for that. The same lines with `-D` in place of `-I` take them out. With more than one node, the nodes need these ports among each other: drop only what comes from outside of their network.

To check, try from another machine when k3s runs. All should fail or time out:

```sh
nc -vz -w 5 ADDRESS 6443
nc -vz -w 5 ADDRESS 10250
```

## 2. Look at KVM

```sh
ls -l /dev/kvm
stat -c %g /dev/kvm
```

Keep the number for later: it is `kvm.gid`. If there is no `/dev/kvm`, switch virtualization on in the firmware, or nested virtualization at your provider, and load the module `kvm_intel` or `kvm_amd`.

## 3. Install k3s

The version is the one that was tested:

```sh
curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION='v1.33.13+k3s2' sh -s - \
  --disable traefik --disable servicelb --disable metrics-server

mkdir -p ~/.kube
sudo k3s kubectl config view --raw > ~/.kube/k3s.yaml
chmod 600 ~/.kube/k3s.yaml
export KUBECONFIG=~/.kube/k3s.yaml
kubectl wait --for=condition=Ready node --all --timeout=2m
```

This is the moment to check the ports of step 1.

## 4. The node and the namespace

```sh
NODE=$(kubectl get node -o jsonpath='{.items[0].metadata.name}')
kubectl label node "$NODE" pool=agent-hosts
kubectl create namespace agent-hosts
kubectl label namespace agent-hosts pod-security.kubernetes.io/enforce=privileged
```

With more than one node, also run `kubectl taint node "$NODE" pool=agent-hosts:NoSchedule`, so that nothing else runs there. With one node, leave it out: botcore has to run somewhere.

## 5. Build the images

In the checkout of this repository. k3s has its own store of images, so they are handed over:

```sh
make image IMAGE_TAG=botcore:dev
make agent-host-image AGENT_HOST_IMAGE_TAG=botcore-agent-host:dev
docker save botcore:dev botcore-agent-host:dev | sudo k3s ctr images import -
```

## 6. Install botcore

First make [the installation key](../install.md#the-installation-key), without which botcore doesn't start, and a Secret with it:

```sh
kubectl create namespace botcore
(umask 077 && docker run --rm botcore:dev key create > botcore.key)
kubectl -n botcore create secret generic botcore-installation-key --from-file=key=botcore.key
```

Save what is in the file in a password manager, and delete the file.

Then install botcore with the Postgres of the examples, **which is for a machine of your own only**, and without the operator:

```sh
kubectl -n botcore apply -f deploy/chart/botcore/examples/postgres.yaml
kubectl -n botcore rollout status statefulset/botcore-postgres
helm install botcore deploy/chart/botcore -n botcore \
  -f deploy/chart/botcore/examples/values-in-cluster.yaml \
  --set operator.enabled=false --set image.repository=botcore --set image.tag=dev
kubectl -n botcore rollout status deploy/botcore
```

## 7. A registry

awman pulls agent images from a registry. This one is in the cluster, has no login and forgets its images when its pod ends:

```sh
kubectl create namespace registry
kubectl -n registry create deployment registry --image=registry:2 --port=5000
kubectl -n registry expose deployment registry --port=5000
kubectl -n registry rollout status deploy/registry
```

Its Service has an address in the cluster only. To push from this machine, open a way that nobody else can use, and leave it open in a terminal of its own:

```sh
kubectl -n registry port-forward svc/registry 5000:5000
```

## 8. The agent's image

In a checkout of **your** repository, with awman 0.15.3 [installed](https://github.com/prettysmartdev/awman/releases/tag/v0.15.3):

```sh
awman init --agent claude    # writes Dockerfile.dev and .awman/Dockerfile.claude
git add Dockerfile.dev .awman && git commit -m "Images for awman" && git push
```

The image's name has to be `awman-<repo>-<agent>`, with the last part of the repository's address in lower case. For `https://github.com/acme/shop`:

```sh
docker build -t awman-shop:latest -f Dockerfile.dev .
docker build -t localhost:5000/awman-shop-claude:latest -f .awman/Dockerfile.claude .
docker push localhost:5000/awman-shop-claude:latest
```

## 9. The Secrets

The runner's token for botcore, and what awman needs:

```sh
kubectl -n botcore exec deploy/botcore -c botcore -- /botcore token create runner --runtime coder --tenant demo |
  tr -d '\n' | kubectl -n agent-hosts create secret generic botcore-runner --from-file=token=/dev/stdin

read -rs ANTHROPIC_KEY    # paste the key, and press Enter
read -rs GIT_TOKEN        # the same with the token of GitHub
kubectl -n agent-hosts create secret generic agent-credentials \
  --from-file=anthropic=<(printf %s "$ANTHROPIC_KEY") --from-file=git=<(printf %s "$GIT_TOKEN")
```

## 10. Install the agent host

`agent-hosts.yaml`, with your own values in the places in capitals:

```yaml
image: {repository: botcore-agent-host, tag: dev}
botcore:
  url: http://botcore.botcore.svc:8080
  tokenSecret: {name: botcore-runner, key: token}
runtimes:
  - name: coder
    agent: claude
    repos: ["https://github.com/OWNER/REPOSITORY"]
slots: 1
guest: {vcpus: 1, memory: 2048}
kvm: {gid: NUMBER}                       # from step 2
network:
  allow: [api.anthropic.com]
agentImages:
  registry: registry.registry.svc.cluster.local:5000
  insecure: true
awman:
  config:
    agents: {auth: {mode: passthrough}}
    overlays: ["env(ANTHROPIC_API_KEY)"]
  env:
    - name: ANTHROPIC_API_KEY
      valueFrom: {secretKeyRef: {name: agent-credentials, key: anthropic}}
    - name: GIT_TOKEN
      valueFrom: {secretKeyRef: {name: agent-credentials, key: git}}
    - {name: GIT_CONFIG_COUNT, value: "1"}
    - {name: GIT_CONFIG_KEY_0, value: credential.https://github.com.helper}
    - name: GIT_CONFIG_VALUE_0
      value: '!f() { echo username=x-access-token; echo "password=$GIT_TOKEN"; }; f'
persistence: {size: 20Gi, minFree: 2Gi}
nodeSelector: {pool: agent-hosts}
tolerations:
  - {key: pool, value: agent-hosts, effect: NoSchedule}
networkPolicy:
  botcore:
    - namespaceSelector:
        matchLabels: {kubernetes.io/metadata.name: botcore}
  public:
    except: [ADDRESS/32]                 # if the machine has a public address. Else take these two lines out
  extraEgress:
    - to:
        - namespaceSelector:
            matchLabels: {kubernetes.io/metadata.name: registry}
      ports: [{port: 5000, protocol: TCP}]
```

```sh
helm install agent-hosts deploy/chart/botcore-agent-hosts -n agent-hosts -f agent-hosts.yaml
kubectl -n agent-hosts get pods -w
```

When the pod is `Ready`, `botcore-awman doctor` has found nothing wrong. If it stays in `Init`, look at `kubectl -n agent-hosts describe pod`, and at what `kvm-check` says:

```sh
kubectl -n agent-hosts logs -l app.kubernetes.io/name=botcore-agent-hosts -c kvm-check
```

## 11. Run a turn

A thread gets its repository from a bot. Storing one takes an admin token. Leave this open in another terminal:

```sh
kubectl -n botcore port-forward svc/botcore 8080:8080
```

```sh
TOKEN=$(kubectl -n botcore exec deploy/botcore -c botcore -- /botcore token create admin --name k3s-page)
call() { curl -s -H "Authorization: Bearer $TOKEN" -H 'Botcore-Protocol-Version: 2' -H 'Content-Type: application/json' "http://127.0.0.1:8080/botcore.v1.ClientService/$1" -d "$2"; }

call PutBot '{"name":"shop-coder","runtime":"coder","refs":{"repo":"https://github.com/OWNER/REPOSITORY"}}'
THREAD=$(call CreateThread '{"scope":["demo"],"bot":"shop-coder"}' | jq -r .threadId)
call Submit "{\"threadId\":\"$THREAD\",\"key\":\"first\",\"input\":[{\"role\":\"user\",\"text\":\"Add a file HELLO.md that says hello, and what kernel uname -r shows.\"}]}"
```

The `key` makes the submit safe to repeat: the same one again returns the first turn, and doesn't start a second one.

While the turn runs, the microVM is a process on the machine:

```sh
pgrep -af 'awman machine'
```

The first turn takes longer, because awman fetches the image. What the agent did is in the thread's log:

```sh
call ListEvents "{\"threadId\":\"$THREAD\"}" | jq -r '.events[] | "\(.type) \(.data // "" | @base64d)"'
```

When the turn has ended, its work is on the branch `botcore/<thread>` of your repository. The kernel in `HELLO.md` isn't that of the machine, because the agent ran in a virtual machine of its own.

If nothing happens, look at the two logs:

```sh
kubectl -n agent-hosts logs -l app.kubernetes.io/name=botcore-agent-hosts -c runner
kubectl -n agent-hosts logs -l app.kubernetes.io/name=botcore-agent-hosts -c awman
```

## 12. Remove it all

```sh
/usr/local/bin/k3s-uninstall.sh
```

That deletes the cluster with all its volumes. Then delete the token at GitHub and the key of the model if they were only for this.
