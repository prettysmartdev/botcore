#!/bin/sh
# Stops every pod of the trial and keeps the namespace, the config and k3s.
# The registry keeps nothing, so run 00-build.sh again after starting it.
set -eu
. "$(dirname "$0")/lib.sh"
delete_pod
k delete pvc agent-host-state --ignore-not-found --wait=true
k delete ds generic-device-plugin --ignore-not-found --wait=true
k scale deploy/registry --replicas=0
k wait --for=delete pod -l app=registry --timeout=60s || true
k get pods
echo "guests on the node: [$(guests)]"
