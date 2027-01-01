#!/bin/sh
# Checks an image of the agent hosts without a cluster and without KVM: that it has what
# the chart runs, that it isn't root, and that it says what it was built from.
#
# Usage: try-image.sh IMAGE AWMAN_VERSION [VERSION COMMIT], which the image then has to be.
# AWMAN_VERSION is local-… for an awman of AWMAN_BINARY, see the Makefile.
set -eu
image=$1 awman=$2 version=${3:-} commit=${4:-}

fail() { echo "try-image: $*" >&2; exit 1; }
# As strict as the runner's container.
strict() {
	docker run --rm --platform linux/amd64 --network none --read-only --cap-drop ALL --security-opt no-new-privileges "$@"
}
label() { docker inspect --format "{{index .Config.Labels \"$1\"}}" "$image"; }

[ "$(docker inspect --format '{{.Config.User}}' "$image")" = 1000:1000 ] || fail "it must run as 1000:1000"
[ "$(strict "$image" id -u):$(strict "$image" id -g)" = 1000:1000 ] || fail "its programs don't run as 1000:1000"

said=$(strict "$image" botcore-awman version)
echo "$said"
if [ -n "$version" ]; then
	echo "$said" | head -n 1 | grep -qF "${version#v}" || fail "botcore-awman isn't $version"
	[ "$(label org.opencontainers.image.version)" = "$version" ] || fail "the label has another version than $version"
	[ "$(label org.opencontainers.image.revision)" = "$commit" ] || fail "the label has another commit than $commit"
fi
[ "$(echo "$said" | sed -n 2p)" = "awman $awman" ] || fail "botcore-awman version doesn't say awman $awman in its second line"
[ "$(label dev.prettysmart.awman.version)" = "$awman" ] || fail "the label has another awman than $awman"
runs=$(strict --env AWMAN_HOME=/tmp/awman --tmpfs /tmp "$image" awman --version) || fail "awman doesn't start"
case $awman in
local-*) # What it says of itself is not what it was built from. The checksum in the name is.
	[ "$(strict "$image" sha256sum /usr/local/bin/awman | cut -c 1-12)" = "${awman#local-}" ] || fail "awman isn't $awman"
	echo "$runs, which isn't a release" ;;
*) [ "$runs" = "awman ${awman#v}" ] || fail "awman isn't $awman" ;;
esac

strict "$image" git --version
strict "$image" sh -c 'test -s /etc/ssl/certs/ca-certificates.crt' || fail "it has no certificate authorities"
found=$(docker run --rm --platform linux/amd64 --network none --user 0:0 "$image" find / -xdev -type f -perm /6000)
[ -z "$found" ] || fail "these programs give their caller another user's rights: $found"

# Without the device, whatever this machine has.
if said=$(strict "$image" kvm-check -gid 1 2>&1); then fail "kvm-check finds a device where there is none: $said"; fi
echo "$said"
echo "$said" | grep -qF 'there is no /dev/kvm' || fail "kvm-check doesn't say that the device is missing"
echo "$image has what the chart needs"
