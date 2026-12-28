# The image of the guests: a shell, the scripted agent, and what asks for addresses.
FROM alpine:3.20@sha256:d9e853e87e55526f6b2917df91a2115c36dd7c696a35be12163d44e6e2a4b6bc
RUN adduser -D -u 1000 -h /home/agent agent
COPY scripted hostkit /usr/local/bin/
USER agent
ENV HOME=/home/agent
WORKDIR /home/agent
