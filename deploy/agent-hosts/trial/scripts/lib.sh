# Shared by the scripts of the trial. Source it.
NS=agent-hosts-trial
POD=${POD:-agent-host}
HERE=$(cd "$(dirname "$0")/.." && pwd)
k() { k3s kubectl -n "$NS" "$@"; }
# Everything the trial asks of awman goes through the runner's container.
ctl() { k exec -i "$POD" -c runner -- trialctl "$@"; }
# Guests seen from the node: each is one `awman machine` process.
guests() { pgrep -af ' machine --name aw' | awk '{print $1, $5}' || true; }
# MANIFEST=31-pod-device-plugin.yaml selects the unprivileged pod for every script.
deploy_pod() { # deploy_pod [manifest] [memory limit of the awman container]
  sed -e "s/KVM_GID/$(stat -c %g /dev/kvm)/" -e "s/AWMAN_MEMORY_LIMIT/${2:-1536Mi}/" \
    "$HERE/manifests/${1:-${MANIFEST:-30-pod.yaml}}" | k apply -f -
  k wait --for=condition=Ready "pod/$POD" --timeout=180s
}
delete_pod() { k delete pod "$POD" --ignore-not-found --wait=true; }
