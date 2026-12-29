{{/*
What values.schema.json can't say, because it takes more than one value, or because the value
has no default. Each message says what is wrong and what to change.
*/}}
{{- define "agentHosts.validate" -}}
{{- $v := .Values -}}
{{- if not $v.botcore.url -}}
{{- fail "botcore.url is missing: the address of botcore, such as http://botcore.botcore.svc:8080" -}}
{{- end -}}
{{- if not $v.botcore.tokenSecret.name -}}
{{- fail (printf "botcore.tokenSecret.name is missing: make a Secret with a runner token of botcore in the namespace %s, and name it here" .Release.Namespace) -}}
{{- end -}}
{{- if not $v.runtimes -}}
{{- fail "runtimes is empty: the runner needs at least one, with a name and an agent" -}}
{{- end -}}
{{- if kindIs "invalid" $v.kvm.gid -}}
{{- fail "kvm.gid is missing: the number of the group that owns /dev/kvm on the nodes. This command on a node says it: stat -c %g /dev/kvm" -}}
{{- end -}}
{{- if not $v.agentImages.registry -}}
{{- fail "agentImages.registry is missing: awman can't build images in a pod, so it needs a registry that has them" -}}
{{- end -}}
{{- if not $v.nodeSelector -}}
{{- fail "nodeSelector is empty: agent hosts belong on nodes of their own, which have KVM. Give those a label, and name it here" -}}
{{- end -}}
{{- if not $v.tolerations -}}
{{- fail "tolerations is empty: agent hosts belong on nodes of their own. Give those a taint that keeps other pods away, and its toleration here" -}}
{{- end -}}
{{- if and $v.networkPolicy.enabled (not $v.networkPolicy.botcore) -}}
{{- fail "networkPolicy.botcore is missing: where the pods of botcore are, as in spec.egress[].to of a NetworkPolicy. Without it, the runner couldn't reach botcore" -}}
{{- end -}}

{{- $names := list -}}
{{- range $v.runtimes -}}
{{- if has .name $names }}{{ fail (printf "runtimes has the name %s twice" .name) }}{{ end -}}
{{- $names = append $names .name -}}
{{- end -}}

{{- include "agentHosts.validateSizes" . -}}
{{- include "agentHosts.validateImages" . -}}
{{- include "agentHosts.validateOwned" . -}}

{{- if and $v.network.allow (ne $v.network.mode "allowlist") -}}
{{- fail (printf "network.allow has a meaning only with network.mode allowlist, and that is %s" $v.network.mode) -}}
{{- end -}}
{{- if and $v.network.hostPorts (eq $v.network.mode "none") -}}
{{- fail "network.hostPorts has a meaning only with a network: with network.mode none, an agent reaches nothing" -}}
{{- end -}}
{{- range $v.network.hostPorts -}}
{{- if eq (int .) 53 }}{{ fail "network.hostPorts has 53, which awman keeps for the names that an agent asks for" }}{{ end -}}
{{- end -}}
{{- if and (include "agentHosts.journal" .) (eq $v.network.mode "none") -}}
{{- fail "a runtime with a journal needs a network: with network.mode none, the agent can't reach the journal" -}}
{{- end -}}
{{- include "agentHosts.validateJournal" . -}}
{{- if $v.autoscaling.enabled -}}
{{- if gt (int $v.autoscaling.minReplicas) (int $v.autoscaling.maxReplicas) -}}
{{- fail (printf "autoscaling.minReplicas (%d) is greater than autoscaling.maxReplicas (%d)" (int $v.autoscaling.minReplicas) (int $v.autoscaling.maxReplicas)) -}}
{{- end -}}
{{- if not $v.autoscaling.metrics -}}
{{- fail "there is nothing to scale by: set autoscaling.metrics. The CPU of an agent host says little about the turns that wait" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
What the runner would refuse when it starts, or awman and the agent only in a turn. The runner
can't read a manifest, and a turn whose agent doesn't reach the journal fails after a microVM has
started for it.
*/}}
{{- define "agentHosts.validateJournal" -}}
{{- $v := .Values -}}
{{- range $r := $v.runtimes -}}
{{- if $r.journal -}}
{{- if ne $r.agent "aw" -}}
{{- fail (printf "the runtime %s has journal: true and the agent %s, but only aw asks a journal before it does something: set agent: aw, or take journal out" $r.name $r.agent) -}}
{{- end -}}
{{- if not $r.manifest -}}
{{- fail (printf "the runtime %s has a journal and no manifest: put aw's manifest into awman.manifests, and name it in the runtime's manifest" $r.name) -}}
{{- end -}}
{{- if not (hasKey $v.awman.manifests $r.manifest) -}}
{{- fail (printf "the runtime %s names the manifest %s, which awman.manifests doesn't have: put aw's manifest there under that name" $r.name $r.manifest) -}}
{{- end -}}
{{- $text := get $v.awman.manifests $r.manifest -}}
{{- range $part, $why := dict
  "host.awman.internal:7071" "the address at which the agent reaches the journal, in url and in the permission http"
  "plain_http_host" "without it, aw doesn't send its token to that address"
  "AW_JOURNAL_TOKEN" "the variable with the agent's token for the journal"
  "history" "the journal needs history = true, or the agent doesn't know what was said before" -}}
{{- if not (contains $part $text) -}}
{{- fail (printf "the manifest %s in awman.manifests doesn't have %s: %s. README.md has a whole one" $r.manifest $part $why) -}}
{{- end -}}
{{- end -}}
{{- if $r.onInterrupt -}}
{{- fail (printf "the runtime %s has a journal and onInterrupt: with a journal, a turn that was cut off always runs again and gets its finished calls back. Take onInterrupt out" $r.name) -}}
{{- end -}}
{{- if and (eq (default "call" $r.snapshot) "turn") (not $r.allowOlderFiles) -}}
{{- fail (printf "the runtime %s has a journal and snapshot: turn, so a turn that goes on in another pod would have older files than its stored calls left: take snapshot out, or set allowOlderFiles: true to accept that" $r.name) -}}
{{- end -}}
{{- else -}}
{{- if eq $r.agent "aw" -}}
{{- fail (printf "the runtime %s has the agent aw and no journal, and awman doesn't run aw that way: set journal: true, with a manifest" $r.name) -}}
{{- end -}}
{{- range $key := list "manifest" "effects" "allowOlderFiles" -}}
{{- if get $r $key }}{{ fail (printf "the runtime %s has %s, which has a meaning only with journal: true" $r.name $key) }}{{ end -}}
{{- end -}}
{{- if eq (default "turn" $r.snapshot) "call" -}}
{{- fail (printf "the runtime %s has snapshot: call, which needs journal: true: only the journal knows when a call ends" $r.name) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "agentHosts.validateSizes" -}}
{{- $v := .Values -}}
{{- $has := int64 (include "agentHosts.memory" .) -}}
{{- $needs := int64 (include "agentHosts.leastMemory" .) -}}
{{- if lt $has $needs -}}
{{- $from := ternary "awman.resources.limits.memory" "what the values under memory make" (not (empty $v.awman.resources.limits.memory)) -}}
{{- fail (printf "the memory limit of awman's container is %dMi (%s), and %d slots with microVMs of %d MiB need at least %dMi. With less, the system would kill all of them at once, again and again: leave the limit out, or lower slots or guest.memory" $has $from (int $v.slots) (int $v.guest.memory) $needs) -}}
{{- end -}}
{{- $grace := int (include "agentHosts.gracePeriod" .) -}}
{{- $least := int (include "agentHosts.leastGracePeriod" .) -}}
{{- if lt $grace $least -}}
{{- fail (printf "drain.terminationGracePeriodSeconds is %d, but a pod may take %d seconds to stop: drain.timeout (%d) and 90 for the runner to stop what is left. It would be killed in the middle: leave it out, or make it longer" $grace $least (int $v.drain.timeout)) -}}
{{- end -}}
{{- with $v.persistence.minFree -}}
{{- if ge (int64 (include "agentHosts.mib" .)) (int64 (include "agentHosts.mib" $v.persistence.size)) -}}
{{- fail (printf "persistence.minFree (%s) isn't less than persistence.size (%s), so the runner would never take a thread" . $v.persistence.size) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "agentHosts.validateImages" -}}
{{- $v := .Values.agentImages -}}
{{- $agents := include "agentHosts.agents" . | fromJsonArray -}}
{{- if not (regexMatch "^([^/]*[.:][^/]*|localhost)(/|$)" $v.registry) -}}
{{- fail (printf "agentImages.registry is %s, which doesn't begin with a host. Write it with a dot or a port, such as docker.io/acme or registry:5000" $v.registry) -}}
{{- end -}}
{{- if and (contains "/" $v.registry) (not $v.repositories) -}}
{{- fail (printf "agentImages.registry (%s) has a path, and awman then needs the whole name of each image: list the folder names of the repositories in agentImages.repositories" $v.registry) -}}
{{- end -}}
{{- $stems := dict -}}
{{- range $repo := include "agentHosts.repositories" . | fromJsonArray -}}
{{- $stem := include "agentHosts.imageStem" $repo.name -}}
{{- if hasKey $stems $stem -}}
{{- fail (printf "agentImages.repositories has %s and %s, and awman would take the image awman-%s-AGENT for both: an agent would run in the image of the other repository. Rename one, or give them agent hosts of their own" (get $stems $stem) $repo.name $stem) -}}
{{- end -}}
{{- $_ := set $stems $stem $repo.name -}}
{{- range $agent, $_ := $repo.digests -}}
{{- if not (has $agent $agents) -}}
{{- fail (printf "agentImages.repositories has a digest of %s for the agent %s, which no entry of runtimes has" $repo.name $agent) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- /* awman gives such an agent's image another name, with a checksum in it. */ -}}
{{- if $v.repositories -}}
{{- range $agent := $agents -}}
{{- if ne $agent (include "agentHosts.imageStem" $agent) -}}
{{- fail (printf "the agent %s has a name that no image can have as it is. Give it another one, without separators at its end or two different ones in a row" $agent) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* What the chart sets itself, so that nothing else can. */}}
{{- define "agentHosts.validateOwned" -}}
{{- $v := .Values -}}
{{- range $path, $instead := dict
  "agents.default" "the agent of the first entry of runtimes is it"
  "runtime.kind" "it is always builtin"
  "runtime.builtin.stateDir" "it is on the pod's volume"
  "runtime.builtin.vcpus" "set guest.vcpus"
  "runtime.builtin.memory" "set guest.memory"
  "runtime.builtin.rootDisk" "set guest.rootDisk"
  "runtime.builtin.mountQuota" "set guest.mountQuota"
  "runtime.builtin.imageSource" "set agentImages.registry"
  "runtime.builtin.builder" "nothing in a pod can build images"
  "runtime.builtin.network.mode" "set network.mode"
  "runtime.builtin.network.allow" "set network.allow"
  "runtime.builtin.network.hostPorts" "set network.hostPorts"
  "network.hostPorts" "set network.hostPorts, which is a value of the chart"
  "daemon.maxConcurrentJobs" "set slots"
  "daemon.network" "awman has no network listener here, only its socket"
  "daemon.features" "only the runner gives this awman work"
  "workServers" "only the runner gives this awman work" -}}
{{- $at := $v.awman.config -}}
{{- $there := true -}}
{{- range $key := splitList "." $path -}}
{{- if and $there (kindIs "map" $at) (hasKey $at $key) }}{{ $at = get $at $key }}{{ else }}{{ $there = false }}{{ end -}}
{{- end -}}
{{- if $there }}{{ fail (printf "awman.config has %s, which the chart sets itself: %s" $path $instead) }}{{ end -}}
{{- end -}}
{{- /* A value that isn't an object would take the place of what the chart sets below it. */ -}}
{{- range $path := list "agents" "runtime" "runtime.builtin" "runtime.builtin.network" "runtime.builtin.images" "runtime.builtin.registries" "network" "daemon" -}}
{{- $at := $v.awman.config -}}
{{- $there := true -}}
{{- range $key := splitList "." $path -}}
{{- if and $there (kindIs "map" $at) (hasKey $at $key) }}{{ $at = get $at $key }}{{ else }}{{ $there = false }}{{ end -}}
{{- end -}}
{{- if and $there (not (kindIs "map" $at)) }}{{ fail (printf "awman.config has something else than an object at %s" $path) }}{{ end -}}
{{- end -}}

{{- $names := list -}}
{{- range $v.awman.env -}}
{{- if regexMatch "^(HOME|DOCKER_CONFIG|XDG_.*|MSB_.*|AWMAN_HOME|AWMAN_AGENTS_DEFAULT|AWMAN_RUNTIME_.*|AWMAN_NETWORK_.*|AWMAN_DAEMON_.*|AWMAN_WORK_SERVERS_.*)$" .name -}}
{{- fail (printf "awman.env has %s, which the chart sets itself or which awman mustn't have in a pod" .name) -}}
{{- end -}}
{{- if has .name $names }}{{ fail (printf "awman.env has %s twice" .name) }}{{ end -}}
{{- $names = append $names .name -}}
{{- end -}}
{{- $names = list -}}
{{- range $v.runner.env -}}
{{- if eq .name "BOTCORE_TOKEN" }}{{ fail "runner.env has BOTCORE_TOKEN, which comes from botcore.tokenSecret" }}{{ end -}}
{{- if has .name $names }}{{ fail (printf "runner.env has %s twice" .name) }}{{ end -}}
{{- $names = append $names .name -}}
{{- end -}}
{{- range $name, $value := $v.podLabels -}}
{{- if hasPrefix "app.kubernetes.io/" $name -}}
{{- fail (printf "podLabels has %s: the chart sets the labels with app.kubernetes.io/ itself, because the pods are found by them" $name) -}}
{{- end -}}
{{- end -}}
{{- range $name, $value := $v.podAnnotations -}}
{{- if hasPrefix "agent-hosts.botcore.prettysmart.dev/" $name -}}
{{- fail (printf "podAnnotations has %s: the chart keeps the pod's configuration in the annotations with agent-hosts.botcore.prettysmart.dev/" $name) -}}
{{- end -}}
{{- end -}}
{{- range $v.runtimes -}}
{{- if not .repos -}}
{{- fail (printf "the runtime %s has no repos: list the repositories that its threads may name, such as https://github.com/acme/*, in which * stands for one part of the path. An agent works with what the repository brings and with the host's credentials, so name only those whose authors you trust" .name) -}}
{{- end -}}
{{- end -}}
{{- end -}}
