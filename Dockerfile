# The botcore binary and nothing else. See aspec/uxui/setup.md for how to run it.
# `make image` builds it with the version and the commit.

# The build runs on this machine's own processor and compiles for the other one,
# so nothing is emulated.
# With the digest, a build of an old commit gets the same Go again.
FROM --platform=$BUILDPLATFORM golang:1.26.12@sha256:32e4116251cf38ec753a68834050bf4c973d3fd6678ffc02a0d932d1bcd4b0f3 AS build
WORKDIR /src
COPY proto/go.mod proto/go.sum proto/
COPY sdk/go.mod sdk/go.sum sdk/
COPY server/go.mod server/go.sum server/
# As go.work has them in the repository: the server with the schema and the SDK
# beside it.
RUN go work init ./proto ./sdk ./server && cd server && go mod download
COPY . .
ARG TARGETOS TARGETARCH VERSION COMMIT
RUN make binary GOOS="$TARGETOS" GOARCH="$TARGETARCH" VERSION="$VERSION" COMMIT="$COMMIT" OUT=/out/botcore
# /data is the working directory and belongs to the user that botcore runs as. A
# named volume takes that over. SQLite wants a /tmp for large sorts.
RUN mkdir -p /out/etc /out/data /out/tmp && chmod 1777 /out/tmp && chown 65532:65532 /out/data && \
	echo 'botcore:x:65532:65532::/data:/' > /out/etc/passwd && cp LICENSE /out/

FROM scratch
COPY --from=build /out/ /
# For a Postgres whose certificate a public authority has signed.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
USER 65532:65532
WORKDIR /data
EXPOSE 8080
ENTRYPOINT ["/botcore"]
ARG VERSION COMMIT
LABEL org.opencontainers.image.title="botcore" \
	org.opencontainers.image.description="A persistent runtime for agents" \
	org.opencontainers.image.source="https://github.com/prettysmartdev/botcore" \
	org.opencontainers.image.licenses="Apache-2.0" \
	org.opencontainers.image.version="$VERSION" \
	org.opencontainers.image.revision="$COMMIT"
