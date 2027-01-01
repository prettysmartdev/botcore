# The image of the guests with aw, for the chaos demo's thread with a journal. Its context has
# aw.toml, which `chaosdemo manifest` prints. `make chaos-demo-guest` builds it.
FROM alpine:3.20@sha256:d9e853e87e55526f6b2917df91a2115c36dd7c696a35be12163d44e6e2a4b6bc
# aw from its release, with the checksum that awman has for it in its own image of aw.
ARG AW_VERSION=0.3.0
ARG AW_SHA256=32f7afb07d3d2cee43f3e378e7feeee254487ca97f8ab435d36c956223883c1e
RUN set -e; cd /tmp; \
	wget -q -O aw.tar.gz "https://github.com/prettysmartdev/aw/releases/download/v$AW_VERSION/aw-$AW_VERSION-x86_64-unknown-linux-musl.tar.gz"; \
	echo "$AW_SHA256  aw.tar.gz" | sha256sum -c -; \
	tar -xzf aw.tar.gz aw; install -m 0755 aw /usr/local/bin/aw; rm aw aw.tar.gz; \
	adduser -D -u 1000 -h /home/agent agent; \
	mkdir -p /workspace /awman; chown agent:agent /workspace /awman
USER agent
# awman gives aw these two places in the home of the image's user.
ENV HOME=/home/agent AW_CACHE_DIR=/home/agent/.cache/aw AW_DATA_DIR=/home/agent/.local/share/aw
WORKDIR /home/agent
# aw fetches its components here, each with the checksum that the manifest has for it, and
# compiles them. A guest of the demo reaches no registry.
COPY aw.toml /tmp/aw.toml
RUN AW_HOME=/tmp/aw-home AW_STATE_DIR=/tmp/aw-state aw check -m /tmp/aw.toml
