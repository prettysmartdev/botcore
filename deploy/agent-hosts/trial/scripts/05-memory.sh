#!/bin/sh
# Question 5: two guests of 512 MiB at once under a memory limit on the awman
# container.   05-memory.sh LIMIT FILL_MIB    e.g. 1536Mi 400, then 700Mi 400
# Starts from an empty volume, so it deletes the pod and its claim first.
set -eu
. "$(dirname "$0")/lib.sh"
LIMIT=${1:-1536Mi}; MB=${2:-400}
delete_pod; k delete pvc agent-host-state --ignore-not-found --wait=true
deploy_pod "" "$LIMIT" >/dev/null
# Read on the node: a privileged container sees the node's whole cgroup tree, not its own.
cg() { d=/sys/fs/cgroup$(cut -d: -f3 "/proc/$(pgrep -f '^awman daemon start' | head -1)/cgroup" 2>/dev/null) || true
  [ -f "$d/memory.current" ] || { echo "(awman is not running)"; return 0; }
  echo "current=$(( $(cat $d/memory.current) / 1048576 ))Mi peak=$(( $(cat $d/memory.peak) / 1048576 ))Mi max=$(( $(cat $d/memory.max) / 1048576 ))Mi oom.group=$(cat $d/memory.oom.group) $(grep -E '^oom_kill ' $d/memory.events)"; }
vmm() { for p in $(pgrep -f ' machine --name aw' || true); do printf 'vmm %s rss=%sMi ' "$p" "$(( $(awk '/VmRSS/ {print $2}' /proc/$p/status 2>/dev/null || echo 0) / 1024 ))"; done; }
restarts() { k get pod "$POD" -o jsonpath='{range .status.initContainerStatuses[?(@.name=="awman")]}awman restarts={.restartCount} last={.lastState.terminated.reason}{end}{range .status.containerStatuses[*]} runner restarts={.restartCount}{end}'; }
echo "awman alone: $(cg)"
S1=$(ctl session /state/work/trial); S2=$(ctl session /state/work/trial2)
fill() { sed -e "s/@MB@/$MB/" -e "s/@HOLD@/40/" "$HERE/guest-scripts/mem-fill.sh"; }
C1=$(fill | ctl run "$S1"); C2=$(fill | ctl run "$S2")
for i in $(seq 1 16); do
  sleep 3
  echo "+$((i*3))s $(cg) | $(vmm)| $(restarts)"
done
echo "== commands"; ctl cmd "$C1" || true; ctl cmd "$C2" || true
echo "== output 1"; ctl out "$C1" || true
echo "== output 2"; ctl out "$C2" || true
echo "== guests on the node: [$(guests)]"
echo "== kernel log"; sudo dmesg | grep -E 'oom-kill|Out of memory|oom_reaper|Killed process' | tail -8 || true
