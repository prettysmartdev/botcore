#!/bin/sh
# Namespace, registry, config and the pod (kvm.mode privileged).
set -eu
. "$(dirname "$0")/lib.sh"
k3s kubectl apply -f "$HERE/manifests/00-namespace.yaml" -f "$HERE/manifests/10-registry.yaml" \
  -f "$HERE/manifests/20-config.yaml"
k rollout status deploy/registry --timeout=120s
deploy_pod "" "${1:-1536Mi}"
k get pod "$POD" -o wide
