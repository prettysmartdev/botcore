# syntax=docker/dockerfile:1
# The trial's pod image, used by both containers. Ubuntu 22.04 has glibc 2.35,
# the oldest that awman's Linux binary supports.
FROM ubuntu:22.04
ARG AWMAN_VERSION
ARG AWMAN_SHA256
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl git python3 procps iproute2 \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd -g 1000 agenthost && useradd -u 1000 -g 1000 -m -d /home/agenthost agenthost
# BuildKit refuses the download unless it matches the checksum that
# scripts/00-build.sh read from the release's SHA256SUMS.
ADD --checksum=sha256:${AWMAN_SHA256} --chmod=0755 \
    https://github.com/prettysmartdev/awman/releases/download/${AWMAN_VERSION}/awman-linux-amd64 \
    /usr/local/bin/awman
COPY trialctl.py /usr/local/bin/trialctl
COPY listeners.py /opt/trial/listeners.py
RUN chmod 0755 /usr/local/bin/trialctl
USER 1000:1000
