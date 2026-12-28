#!/bin/sh
# Question 6: awman starts again on the volume of the last pod.
set -eu
. "$(dirname "$0")/lib.sh"
delete_pod; k delete pvc agent-host-state --ignore-not-found --wait=true
deploy_pod >/dev/null
S=$(ctl session /state/work/trial)
DONE=$(echo 'echo FIRST-POD-DONE' | ctl run "$S"); ctl wait "$DONE" 60
LONG=$(echo 'echo LONG-START; sleep 600' | ctl run "$S"); sleep 6; ctl cmd "$LONG"
echo "first pod: uid $(k get pod "$POD" -o jsonpath='{.metadata.uid}'), guests [$(guests)]"
k exec "$POD" -c awman -- sh -c 'du -sh /state/awman /state/builtin /state/work 2>/dev/null'
delete_pod; echo "pod deleted, guests [$(guests)]"
t0=$(date +%s); deploy_pod >/dev/null; echo "second pod Ready after $(( $(date +%s) - t0 ))s: uid $(k get pod "$POD" -o jsonpath='{.metadata.uid}')"
k logs "$POD" -c awman | sed 's/\x1b\[[0-9;]*m//g' | cut -c1-200
sleep 6
echo "== the command that had ended:"; ctl cmd "$DONE"; ctl out "$DONE"
echo "== the command that was running:"; ctl cmd "$LONG"
echo "guests [$(guests)]"
echo "== a new session and command on the old volume:"
t0=$(date +%s); S2=$(ctl session /state/work/trial); echo "session ready after $(( $(date +%s) - t0 ))s"
C=$(echo 'echo SECOND-POD-OK' | ctl run "$S2"); ctl wait "$C" 60; ctl out "$C"
ctl cancel "$LONG" | cut -c1-200; sleep 4; echo "after cancel: $(ctl cmd "$LONG"), guests [$(guests)]"
