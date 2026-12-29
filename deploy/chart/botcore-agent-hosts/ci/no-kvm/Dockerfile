# Only for tests: the image of the agent hosts, for a cluster without KVM. kvm-check always
# says yes there. The runner and awman are the real ones, but no microVM can start.
#
#	docker build --build-arg IMAGE=ghcr.io/prettysmartdev/botcore-agent-host:dev \
#	  --tag botcore-agent-host:no-kvm deploy/chart/botcore-agent-hosts/ci/no-kvm
ARG IMAGE=ghcr.io/prettysmartdev/botcore-agent-host:dev
FROM $IMAGE
USER 0:0
RUN ln -sf /usr/bin/true /usr/local/bin/kvm-check
USER 1000:1000
