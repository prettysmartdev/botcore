{{/* Where things are in the pod. awman's socket has a path of 32 characters: a system allows about 100. */}}
{{- define "agentHosts.state" -}}/state{{- end -}}
{{- define "agentHosts.awmanHome" -}}/state/awman{{- end -}}
{{- define "agentHosts.socketDir" -}}/state/awman/data/daemon{{- end -}}

{{/*
The name of everything in the release. A StatefulSet gives its pods a label with its name and
11 characters more, so 43 is well within what is allowed.
*/}}
{{- define "agentHosts.fullname" -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 43 | trimSuffix "-" -}}
{{- else if contains $name .Release.Name -}}
{{- .Release.Name | trunc 43 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 43 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* The labels that select the pods of this release. */}}
{{- define "agentHosts.selector" -}}
app.kubernetes.io/name: botcore-agent-hosts
app.kubernetes.io/instance: {{ include "agentHosts.fullname" . }}
app.kubernetes.io/component: agent-host
{{- end -}}

{{- define "agentHosts.labels" -}}
{{ include "agentHosts.selector" . }}
app.kubernetes.io/part-of: botcore
app.kubernetes.io/version: {{ default .Chart.AppVersion .Values.image.tag | trunc 63 | regexFind "[A-Za-z0-9](.*[A-Za-z0-9])?" | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end -}}

{{- define "agentHosts.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- with .Values.image.digest }}@{{ . }}{{ end -}}
{{- end -}}

{{/* A size such as 5Gi in MiB. The schema lets no other units through. */}}
{{- define "agentHosts.mib" -}}
{{- $n := regexFind "^[0-9]+" . | int64 -}}
{{- if hasSuffix "Ti" . }}{{ mul $n 1048576 }}{{ else if hasSuffix "Gi" . }}{{ mul $n 1024 }}{{ else }}{{ $n }}{{ end -}}
{{- end -}}

{{/* The memory of awman's container in MiB, as the values under memory make it. */}}
{{- define "agentHosts.computedMemory" -}}
{{- $v := .Values -}}
{{- add (mul $v.slots (add $v.guest.memory $v.memory.overheadPerSlot $v.memory.cachePerSlot)) $v.memory.base -}}
{{- end -}}

{{/* The least that could work, without any room for the file cache. */}}
{{- define "agentHosts.leastMemory" -}}
{{- add (mul .Values.slots (add .Values.guest.memory 15)) 100 -}}
{{- end -}}

{{- define "agentHosts.memory" -}}
{{- with .Values.awman.resources.limits.memory }}{{ include "agentHosts.mib" . }}{{ else }}{{ include "agentHosts.computedMemory" . }}{{ end -}}
{{- end -}}

{{/*
What a pod may take to stop at most: the time for running turns, then 80 seconds in which the
runner hands back its threads, cancels what still runs and waits until that is gone, and 10 more.
*/}}
{{- define "agentHosts.leastGracePeriod" -}}
{{- add .Values.drain.timeout 90 -}}
{{- end -}}

{{- define "agentHosts.gracePeriod" -}}
{{- if kindIs "invalid" .Values.drain.terminationGracePeriodSeconds -}}
{{- include "agentHosts.leastGracePeriod" . -}}
{{- else -}}
{{- int .Values.drain.terminationGracePeriodSeconds -}}
{{- end -}}
{{- end -}}

{{/* The agents of the runtimes, each once, as a JSON list. The first is awman's default. */}}
{{- define "agentHosts.agents" -}}
{{- $agents := list -}}
{{- range .Values.runtimes }}{{ $agents = append $agents .agent }}{{ end -}}
{{- $agents | uniq | toJson -}}
{{- end -}}

{{/*
A repository's folder name as awman has it in the names of images: in small letters, with a
hyphen for what no name of an image has, and without a separator at the ends. This is
sanitize_image_name in awman's src/data/image_tags.rs.
*/}}
{{- define "agentHosts.imageStem" -}}
{{- $out := "" -}}
{{- $separator := "" -}}
{{- range regexFindAll "[a-z0-9]+|[^a-z0-9]+" (lower .) -1 -}}
{{- if regexMatch "^[a-z0-9]" . -}}
{{- if $out }}{{ $out = print $out $separator }}{{ end -}}
{{- $out = print $out . -}}
{{- else -}}
{{- $separator = . -}}
{{- if not (regexMatch "^([.]|_|__|-+)$" .) }}{{ $separator = "-" }}{{ end -}}
{{- end -}}
{{- end -}}
{{- default "repo" $out -}}
{{- end -}}

{{/* agentImages.repositories as a JSON list in which each entry has a name and digests. */}}
{{- define "agentHosts.repositories" -}}
{{- $all := list -}}
{{- range .Values.agentImages.repositories -}}
{{- if kindIs "string" . }}{{ $all = append $all (dict "name" . "digests" dict) -}}
{{- else }}{{ $all = append $all (dict "name" .name "digests" (default dict .digests)) }}{{ end -}}
{{- end -}}
{{- $all | toJson -}}
{{- end -}}

{{- define "agentHosts.registryHost" -}}
{{- regexFind "^[^/]+" .Values.agentImages.registry -}}
{{- end -}}

{{/*
awman's sources for single images, by awman's names for them. awman takes only a host for a
registry, so with a path, or with a digest, an image has its whole name here.
*/}}
{{- define "agentHosts.awmanImages" -}}
{{- $registry := .Values.agentImages.registry -}}
{{- $images := dict -}}
{{- $agents := include "agentHosts.agents" . | fromJsonArray -}}
{{- range $repo := include "agentHosts.repositories" . | fromJsonArray -}}
{{- range $agent := $agents -}}
{{- $digest := get $repo.digests $agent -}}
{{- if or $digest (contains "/" $registry) -}}
{{- $name := printf "awman-%s-%s" (include "agentHosts.imageStem" $repo.name) $agent -}}
{{- $reference := ternary (printf "%s/%s@%s" $registry $name $digest) (printf "%s/%s:latest" $registry $name) (not (empty $digest)) -}}
{{- $_ := set $images (printf "%s:latest" $name) (dict "type" "registry" "reference" $reference) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $images | toJson -}}
{{- end -}}

{{/* What awman has to know of the registry. */}}
{{- define "agentHosts.awmanRegistries" -}}
{{- $v := .Values.agentImages -}}
{{- $one := dict -}}
{{- if $v.insecure }}{{ $_ := set $one "insecure" true }}{{ end -}}
{{- if $v.credentialsSecret }}{{ $_ := set $one "auth" (dict "type" "docker-config") }}{{ end -}}
{{- if $one }}{{ dict (include "agentHosts.registryHost" .) $one | toJson }}{{ else }}{}{{ end -}}
{{- end -}}

{{/* Whether a runtime has a journal, or nothing. */}}
{{- define "agentHosts.journal" -}}
{{- range .Values.runtimes }}{{ if .journal }}true{{ end }}{{ end -}}
{{- end -}}

{{/* awman's config.json. "agentHosts.validate" has refused values that would change these. */}}
{{- define "agentHosts.awmanConfig" -}}
{{- $v := .Values -}}
{{- $network := dict "mode" $v.network.mode -}}
{{- if eq $v.network.mode "allowlist" }}{{ $_ := set $network "allow" $v.network.allow }}{{ end -}}
{{- $builtin := dict
  "stateDir" (printf "%s/builtin" (include "agentHosts.state" .))
  "vcpus" (int $v.guest.vcpus)
  "memory" (printf "%dMiB" (int $v.guest.memory))
  "rootDisk" $v.guest.rootDisk
  "mountQuota" $v.guest.mountQuota
  "network" $network -}}
{{- if not (contains "/" $v.agentImages.registry) -}}
{{- $_ := set $builtin "imageSource" (dict "type" "registry" "registry" $v.agentImages.registry) -}}
{{- end -}}
{{- /* The user's own images win over those that the chart makes. */ -}}
{{- $images := include "agentHosts.awmanImages" . | fromJson -}}
{{- range $name, $source := dig "runtime" "builtin" "images" dict $v.awman.config }}{{ $_ := set $images $name $source }}{{ end -}}
{{- with $images }}{{ $_ := set $builtin "images" . }}{{ end -}}
{{- with include "agentHosts.awmanRegistries" . | fromJson }}{{ $_ := set $builtin "registries" . }}{{ end -}}
{{- /* awman gets only the default agent's image when it makes a clone. With its builder it gets
that of another agent when that one starts. From a registry it never builds anything. */ -}}
{{- if gt (len (include "agentHosts.agents" . | fromJsonArray)) 1 }}{{ $_ := set $builtin "builder" (dict "enabled" true) }}{{ end -}}
{{- $config := dict
  "runtime" (dict "kind" "builtin" "builtin" $builtin)
  "daemon" (dict "maxConcurrentJobs" (int $v.slots) "features" (dict "worker" (dict
    "enabled" true "maxConcurrentJobs" (int $v.slots) "pull" (dict "enabled" false)))) -}}
{{- /* The runner serves the journal on the pod's own loopback, at its default port. awman names an
address for it (host_access) only if it has a port in this list. */ -}}
{{- $hostPorts := list -}}
{{- if include "agentHosts.journal" . }}{{ $hostPorts = append $hostPorts 7071 }}{{ end -}}
{{- range $v.network.hostPorts }}{{ $hostPorts = append $hostPorts (int .) }}{{ end -}}
{{- with $hostPorts | uniq }}{{ $_ := set $config "network" (dict "hostPorts" .) }}{{ end -}}
{{- $own := deepCopy $v.awman.config -}}
{{- /* As a whole, so that no part of one source gets into another. */ -}}
{{- if dig "runtime" "builtin" "images" dict $own }}{{ $_ := unset $own.runtime.builtin "images" }}{{ end -}}
{{- mustMergeOverwrite $own $config | toPrettyJson -}}
{{- end -}}

{{/* The runner's botcore-awman.toml. A string in JSON is one in TOML, too. */}}
{{- define "agentHosts.runnerConfig" -}}
{{- $v := .Values -}}
botcore = {{ $v.botcore.url | toJson }}
awman_socket = "/run/awman/api.sock"
max_threads = {{ int $v.slots }}
finish_timeout = "{{ int $v.drain.timeout }}s"
{{- with $v.persistence.minFree }}
disk_path = "/var/lib/awman-space"
disk_min_free = "{{ . }}B"
{{- end }}
{{- range $v.runtimes }}

[[runtime]]
name = {{ .name | toJson }}
agent = {{ .agent | toJson }}
{{- with .model }}
model = {{ . | toJson }}
{{- end }}
{{- with .onInterrupt }}
on_interrupt = {{ . | toJson }}
{{- end }}
{{- with .turnTimeout }}
turn_timeout = {{ . | toJson }}
{{- end }}
{{- with .repos }}
repos = {{ . | toJson }}
{{- end }}
{{- if .journal }}
journal = true
{{- end }}
{{- with .manifest }}
manifest = {{ . | toJson }}
{{- end }}
{{- with .snapshot }}
snapshot = {{ . | toJson }}
{{- end }}
{{- if .allowOlderFiles }}
allow_older_files = true
{{- end }}
{{- with .effects }}

[runtime.effects]
{{- range $tool, $effect := . }}
{{ $tool | toJson }} = {{ $effect | toJson }}
{{- end }}
{{- end }}
{{- end }}
{{- end -}}

{{/* The variables that the chart sets for awman. */}}
{{- define "agentHosts.awmanEnv" -}}
{{- $v := .Values -}}
- name: HOME
  value: {{ include "agentHosts.state" . }}/home
- name: AWMAN_HOME
  value: {{ include "agentHosts.awmanHome" . }}
# As in config.json. A repository's own configuration counts more than that file, and less than
# these: a larger microVM than the pod has memory for would end all of them.
- name: AWMAN_RUNTIME_BUILTIN_VCPUS
  value: {{ int $v.guest.vcpus | quote }}
- name: AWMAN_RUNTIME_BUILTIN_MEMORY
  value: {{ int $v.guest.memory }}MiB
- name: AWMAN_RUNTIME_BUILTIN_ROOT_DISK
  value: {{ $v.guest.rootDisk }}
- name: AWMAN_RUNTIME_BUILTIN_MOUNT_QUOTA
  value: {{ $v.guest.mountQuota }}
# The agent whose image awman gets with each clone.
- name: AWMAN_AGENTS_DEFAULT
  value: {{ index (include "agentHosts.agents" . | fromJsonArray) 0 | quote }}
{{- if $v.agentImages.credentialsSecret }}
- name: DOCKER_CONFIG
  value: /etc/registry-login
{{- end }}
{{- end -}}

{{/* How a container gets /dev/kvm. */}}
{{- define "agentHosts.kvmSecurityContext" -}}
runAsNonRoot: true
{{- if eq .Values.kvm.mode "privileged" }}
privileged: true
{{- else }}
privileged: false
allowPrivilegeEscalation: false
capabilities:
  drop: [ALL]
{{- end }}
{{- end -}}

{{/* Of a container that needs nothing. By itself it meets the level "restricted". */}}
{{- define "agentHosts.restricted" -}}
runAsNonRoot: true
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{/*
The ranges that the NetworkPolicy leaves out of the public addresses, as a JSON object with
the lists v4 and v6: private and reserved ones, and networkPolicy.public.except. The clouds'
metadata address is in 169.254.0.0/16. kvm-check gets the same lists, to see whether the
node's own address is in one of them.
*/}}
{{- define "agentHosts.closed" -}}
{{- $v4 := list "0.0.0.0/8" "10.0.0.0/8" "100.64.0.0/10" "127.0.0.0/8" "169.254.0.0/16" "172.16.0.0/12" "192.168.0.0/16" "198.18.0.0/15" "240.0.0.0/4" -}}
{{- $v6 := list "::1/128" "fc00::/7" "fe80::/10" -}}
{{- range .Values.networkPolicy.public.except -}}
{{- if contains ":" . -}}
{{- $v6 = append $v6 . -}}
{{- else -}}
{{- $v4 = append $v4 . -}}
{{- end -}}
{{- end -}}
{{- dict "v4" $v4 "v6" $v6 | toJson -}}
{{- end -}}

{{/*
The resources of the runner's container. Without a limit of its own, its memory is 256Mi. If a
runtime has a journal, it is 512Mi for two slots or fewer and 128Mi more for each further one: the
journal keeps what the agents send it in memory until it is stored, which grows with their number,
and a runner that is killed for it cuts off every turn of the pod.
*/}}
{{- define "agentHosts.runnerResources" -}}
{{- $r := deepCopy (.Values.runner.resources | default dict) -}}
{{- $limits := get $r "limits" | default dict -}}
{{- if not (get $limits "memory") -}}
{{- $memory := "256Mi" -}}
{{- if include "agentHosts.journal" . }}{{ $memory = printf "%dMi" (add 256 (mul 128 (max 2 (int .Values.slots)))) }}{{ end -}}
{{- $_ := set $limits "memory" $memory -}}
{{- end -}}
{{- $_ := set $r "limits" $limits -}}
{{- toYaml $r -}}
{{- end -}}
