# The guest image of the trial: a shell and a few network tools, nothing else.
# awman's builtin runtime needs /bin/sh, a USER that resolves and ENV HOME.
FROM alpine:3.20
RUN apk add --no-cache curl bind-tools \
 && adduser -D -u 1000 -h /home/agent agent
USER agent
ENV HOME=/home/agent
WORKDIR /home/agent
