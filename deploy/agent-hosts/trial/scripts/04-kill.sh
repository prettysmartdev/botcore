#!/bin/sh
# Question 4: with a guest running, kill the awman process, kill its
# container, stop its container gracefully and delete the pod. After each,
# count the guests left on the node.
set -eu
. "$(dirname "$0")/lib.sh"
cid() { sudo k3s crictl ps -q --name '^awman$' --state Running | head -1; }
rc() { k get pod "$POD" -o jsonpath='{.status.initContainerStatuses[?(@.name=="awman")].restartCount}'; }
# Waits until the awman container has been restarted once more and the pod is Ready again.
ready() { for i in $(seq 1 120); do [ "$(rc)" -gt "$RC" ] && [ "$(k get pod "$POD" --no-headers | awk '{print $2}')" = "2/2" ] && { RC=$(rc); return 0; }; sleep 1; done
  echo "awman did not come back:"; k get pod "$POD" --no-headers; k logs "$POD" -c awman --tail=2; return 1; }
watch() { for i in 1 2 3 4 5 6; do echo "  +$((i-1)).5s guests=[$(guests | tr '\n' ' ')]"; sleep 0.5; done; }
RC=$(rc)
S=$(ctl session /state/work/trial)
C=$(echo 'echo LONG-START; sleep 900' | ctl run "$S"); sleep 6
echo "start: $(ctl cmd "$C" | cut -d' ' -f2-4) guests=[$(guests | tr '\n' ' ')]"

echo "== 1. SIGKILL to the awman process, from the node"
sudo kill -9 "$(pgrep -f '^awman daemon start' | head -1)"; watch; ready
sleep 6; echo "back: $(ctl cmd "$C" | cut -d' ' -f2-4) guests=[$(guests | tr '\n' ' ')] $(k get pod "$POD" --no-headers | awk '{print "restarts=" $4}')"

echo "== 2. SIGKILL to the awman container"
sudo k3s ctr -n k8s.io tasks kill -s SIGKILL "$(cid)"; watch; ready
sleep 6; echo "back: $(ctl cmd "$C" | cut -d' ' -f2-4) guests=[$(guests | tr '\n' ' ')]"

echo "== 3. graceful stop of the awman container (SIGTERM, then SIGKILL after 20 s)"
CID=$(cid); t0=$(date +%s); sudo k3s crictl stop -t 20 "$CID" >/dev/null & STOP=$!
while kill -0 "$STOP" 2>/dev/null; do echo "  +$(( $(date +%s) - t0 ))s guests=[$(guests | tr '\n' ' ')]"; sleep 4; done
echo "  stopped after $(( $(date +%s) - t0 ))s guests=[$(guests | tr '\n' ' ')]"; ready
sleep 6; echo "back: $(ctl cmd "$C" | cut -d' ' -f2-4) guests=[$(guests | tr '\n' ' ')]"

echo "== 4. delete the pod (grace period $(k get pod "$POD" -o jsonpath='{.spec.terminationGracePeriodSeconds}') s)"
t0=$(date +%s); k delete pod "$POD" --wait=false >/dev/null
while k get pod "$POD" >/dev/null 2>&1; do echo "  +$(( $(date +%s) - t0 ))s guests=[$(guests | tr '\n' ' ')]"; sleep 4; done
echo "  pod gone after $(( $(date +%s) - t0 ))s guests=[$(guests | tr '\n' ' ')]"
echo "== left on the node: awman processes [$(pgrep -f '^awman ' | tr '\n' ' ')], /dev/kvm held by [$(sudo sh -c 'ls -l /proc/[0-9]*/fd 2>/dev/null | grep -c /dev/kvm')] descriptors"
