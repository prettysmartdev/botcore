#!/bin/sh
# Questions 1 to 3: boot a guest through the socket from the runner's
# container, and probe from inside the guest what it can reach.
# The node's address is replaced in the output.
set -eu
. "$(dirname "$0")/lib.sh"
POD_IP=$(k get pod "$POD" -o jsonpath='{.status.podIP}')
NODE_IP=$(k get pod "$POD" -o jsonpath='{.status.hostIP}')
API_IP=$(k3s kubectl -n default get svc kubernetes -o jsonpath='{.spec.clusterIP}')
DNS_IP=$(k3s kubectl -n kube-system get svc kube-dns -o jsonpath='{.spec.clusterIP}')
REG_POD_IP=$(k get pod -l app=registry -o jsonpath='{.items[0].status.podIP}')
REG_SVC_IP=$(k get svc registry -o jsonpath='{.spec.clusterIP}')
echo "pod $POD_IP, API $API_IP, DNS $DNS_IP, registry pod $REG_POD_IP, registry service $REG_SVC_IP"
echo "network settings: $(k exec "$POD" -c awman -- grep '"network"' /state/awman/config.json)"
SES=$(ctl session /state/work/trial)
CMD=$(sed -e "s/@POD_IP@/$POD_IP/g" -e "s/@NODE_IP@/$NODE_IP/g" -e "s/@NODE@/NODE/g" -e "s/@API_IP@/$API_IP/g" \
  -e "s/@DNS_IP@/$DNS_IP/g" -e "s/@REG_POD_IP@/$REG_POD_IP/g" -e "s/@REG_SVC_IP@/$REG_SVC_IP/g" \
  "$HERE/guest-scripts/net-probe.sh" | ctl run "$SES")
ctl wait "$CMD" 300
ctl out "$CMD" | sed "s/$NODE_IP/NODE/g"
echo "== what the listeners in the runner's container saw"
k logs "$POD" -c runner --since=5m
