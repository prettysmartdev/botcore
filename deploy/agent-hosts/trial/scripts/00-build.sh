#!/bin/sh
# Builds the trial's two images. Needs Docker on the machine and the registry
# of manifests/10-registry.yaml (NodePort 30500).
set -eu
cd "$(dirname "$0")/.."
AWMAN_VERSION=${AWMAN_VERSION:-v0.15.3}
sum=$(curl -sfL "https://github.com/prettysmartdev/awman/releases/download/$AWMAN_VERSION/SHA256SUMS" |
  awk '$2 == "awman-linux-amd64" {print $1}')
[ -n "$sum" ] || { echo "no published checksum for $AWMAN_VERSION" >&2; exit 1; }
echo "awman $AWMAN_VERSION sha256 $sum"

docker build -t botcore-agent-host-trial:dev \
  --build-arg AWMAN_VERSION="$AWMAN_VERSION" --build-arg AWMAN_SHA256="$sum" image
# k3s has its own containerd, so hand it the image directly.
docker save botcore-agent-host-trial:dev | sudo k3s ctr images import -

# awman looks for awman-<repo folder>-<agent>. The trial has two work
# folders, "trial" and "trial2", so that two sessions can run at once.
docker build -t localhost:30500/awman-trial-scripted:latest guest
docker tag localhost:30500/awman-trial-scripted:latest localhost:30500/awman-trial2-scripted:latest
docker push localhost:30500/awman-trial-scripted:latest
docker push localhost:30500/awman-trial2-scripted:latest
