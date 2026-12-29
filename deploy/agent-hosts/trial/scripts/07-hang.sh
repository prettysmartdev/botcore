#!/bin/sh
# Question 7: does awman notice a guest that hangs? The guest's VMM process is
# stopped with SIGSTOP from the node, which freezes the guest the way a
# failed live migration would.   07-hang.sh [seconds to watch, default 180]
set -eu
. "$(dirname "$0")/lib.sh"
WATCH=${1:-180}
S=$(ctl session /state/work/trial)
C=$(echo 'i=0; while true; do i=$((i+1)); echo "tick $i"; sleep 2; done' | ctl run "$S")
sleep 10
P=$(pgrep -f ' machine --name aw' | head -1)
echo "before: $(ctl cmd "$C")"; echo "last output: $(ctl out "$C" | tail -1)"
sudo kill -STOP "$P"; t0=$(date +%s); echo "VMM $P stopped at $(date +%T)"
while [ $(( $(date +%s) - t0 )) -lt "$WATCH" ]; do
  sleep 15
  echo "+$(( $(date +%s) - t0 ))s state=$(awk '{print $3}' /proc/$P/stat 2>/dev/null || echo gone) last=[$(ctl out "$C" | tail -1)] $(ctl cmd "$C" | cut -d' ' -f2-3)"
done
echo "== anything in awman's log or status about it:"
k logs "$POD" -c awman --since="$((WATCH + 20))s" | sed 's/\x1b\[[0-9;]*m//g' | grep -i -E 'stuck|hang|heartbeat|unresponsive|timeout|lost' | cut -c1-220 || echo "(nothing)"
ctl raw GET "/v1/worker/commands/$C" | tr ',' '\n' | grep -i -E 'stuck|activity|agent_status|state"' || echo "(no such field in the command)"
echo "== cancel while the VMM is still stopped"
t1=$(date +%s); ctl cancel "$C" | cut -c1-160
for i in $(seq 1 12); do sleep 5; s=$(ctl cmd "$C" | cut -d' ' -f2-3); g=$(guests); echo "+$(( $(date +%s) - t1 ))s $s guests=[$g]"; [ -z "$g" ] && break; done
[ -d /proc/$P ] && { echo "VMM still there: continuing and killing it"; sudo kill -CONT "$P"; sleep 3; echo "guests=[$(guests)]"; } || true
