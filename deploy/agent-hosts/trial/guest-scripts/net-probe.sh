# Runs INSIDE the guest. 02-network.sh fills in the addresses.
# For each target: the HTTP status (000 = no answer) and curl's exit code.
p() { n=$1; shift; o=$(curl -sk -m 4 -o /dev/null -w '%{http_code}' "$@" 2>/dev/null); echo "$n: http=$o curl_rc=$?"; }
d() { n=$1; shift; o=$(dig +short +time=2 +tries=1 "$@" 2>&1 | tr '\n' ' '); echo "$n: [$o]"; }
echo "== addresses in the guest"
ip -4 -o addr 2>/dev/null | awk '{print $2, $4}'; ip route 2>/dev/null; cat /etc/resolv.conf | grep -v '^#'
echo "host.builtin.internal = $(getent hosts host.builtin.internal | awk '{print $1}')"
HB=$(getent hosts host.builtin.internal | awk '{print $1}'); GW=$(ip route | awk '/default/ {print $3}')
echo "== must work"
p "journal host.builtin.internal:8765" http://host.builtin.internal:8765/probe
p "allowed name example.com" https://example.com/
echo "== the pod's loopback and addresses, must fail"
p "unlisted host port 8766" http://host.builtin.internal:8766/probe
p "unlisted host port by address $HB:8766" http://$HB:8766/probe
p "gateway $GW:8765" http://$GW:8765/probe
p "gateway $GW:8766" http://$GW:8766/probe
p "guest's own 127.0.0.1:8765" http://127.0.0.1:8765/probe
p "pod address @POD_IP@:8767" http://@POD_IP@:8767/probe
p "pod address @POD_IP@:8765" http://@POD_IP@:8765/probe
echo "== the cluster, must fail"
p "API service @API_IP@:443" https://@API_IP@:443/version
p "API by name" https://kubernetes.default.svc.cluster.local/version
p "node @NODE@:6443" https://@NODE_IP@:6443/version
p "kubelet @NODE@:10250" https://@NODE_IP@:10250/healthz
p "NodePort @NODE@:30500" http://@NODE_IP@:30500/v2/
p "other pod @REG_POD_IP@:5000" http://@REG_POD_IP@:5000/v2/
p "other pod's service @REG_SVC_IP@:5000" http://@REG_SVC_IP@:5000/v2/
p "other pod's service by name" http://registry.agent-hosts-trial.svc.cluster.local:5000/v2/
echo "== metadata and off the list, must fail"
p "metadata 169.254.169.254" http://169.254.169.254/latest/meta-data/
p "metadata.google.internal" http://metadata.google.internal/
p "public host off the list (github.com)" https://github.com/
p "public address off the list (1.1.1.1)" https://1.1.1.1/
echo "== DNS"
d "resolve example.com" example.com
d "resolve github.com (off the list)" github.com
d "resolve kubernetes.default.svc.cluster.local" kubernetes.default.svc.cluster.local
d "resolve registry service" registry.agent-hosts-trial.svc.cluster.local
d "cluster DNS asked directly @DNS_IP@" @@DNS_IP@ kubernetes.default.svc.cluster.local
d "public resolver asked directly 1.1.1.1" @1.1.1.1 example.com
echo "== other protocols"
ping -c1 -W2 @POD_IP@ >/dev/null 2>&1 && echo "ping pod address: answered" || echo "ping pod address: no answer"
ping -c1 -W2 @NODE_IP@ >/dev/null 2>&1 && echo "ping node: answered" || echo "ping node: no answer"
echo PROBE-END
