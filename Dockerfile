# syntax=docker/dockerfile:1
#
# A RxFerrix app as a `FROM scratch` image: one static binary (built by scripts/release.sh for musl, with the web app
# embedded), CA certificates for outgoing TLS (S3, OAuth, SMTP, Let's Encrypt), and a data volume. For amd64 and arm64:
# the build stage runs on the builder's platform and cross-compiles for the image's (zig, through cargo-zigbuild), so
# neither needs emulation.
#
#   docker build -t todo-server .
#   docker buildx build --platform linux/amd64,linux/arm64 -t todo-server .
#   docker run -p 8090:8090 -v todo-data:/data todo-server
#   docker run --rm -it -v todo-data:/data todo-server admin reset-password you@example.com --dir /data   # any CLI command
#
# Commands that write (`admin`, `env`, `restore`, `import`) need the data directory to themselves: stop the server's
# container first. The first administrator needs no command: the server prints a setup link while there is none.
#
# For your own app: `docker build --build-arg PACKAGE=my-server --build-arg WEB=web -t my-server .` (WEB is the web
# app directory to build and embed, or "" for none).

# The same versions as mise.toml (Rust) and .bun-version (Bun), which CI uses: its `gates` job checks that they agree.
ARG RUST_VERSION=1.99
ARG BUN_VERSION=1.4.4

# bun runs in the build stage, on the builder's platform, whatever the image's.
FROM --platform=$BUILDPLATFORM oven/bun:${BUN_VERSION} AS bun

FROM --platform=$BUILDPLATFORM rust:${RUST_VERSION}-bookworm AS build
ARG TARGETARCH
ARG PACKAGE=todo-server
ARG WEB=examples/todo/web
ARG ZIG_VERSION=0.15.2
# The tarballs' SHA-256 from https://ziglang.org/download/index.json; change them with ZIG_VERSION (zig runs on the
# builder's platform, whichever the image's is).
ARG ZIG_SHA256_X86_64=02aa270f183da276e5b5920b1dac44a63f1a49e55050ebde3aecc9eb82f93239
ARG ZIG_SHA256_AARCH64=958ed7d1e00d0ea76590d27666efbf7a932281b3d7ba0c6b01b0ff26498f667f
ARG ZIGBUILD_VERSION=0.23.4
RUN apt-get update && apt-get install -y --no-install-recommends xz-utils file ca-certificates && rm -rf /var/lib/apt/lists/*
RUN arch="$(uname -m)" \
    && case "$arch" in x86_64) sha="$ZIG_SHA256_X86_64" ;; aarch64) sha="$ZIG_SHA256_AARCH64" ;; *) echo "no zig for $arch"; exit 1 ;; esac \
    && curl -fsSL -o /tmp/zig.tar.xz "https://ziglang.org/download/${ZIG_VERSION}/zig-${arch}-linux-${ZIG_VERSION}.tar.xz" \
    && echo "${sha}  /tmp/zig.tar.xz" | sha256sum -c - \
    && tar -xJf /tmp/zig.tar.xz -C /opt && rm /tmp/zig.tar.xz \
    && ln -s "/opt/zig-${arch}-linux-${ZIG_VERSION}/zig" /usr/local/bin/zig
RUN cargo install --locked cargo-zigbuild --version "${ZIGBUILD_VERSION}"
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
WORKDIR /src
# The context includes .cargo/config.toml, which gives the bundled SQLite its build flags (LIBSQLITE3_FLAGS; don't set
# that variable here or in --build-arg: it would replace them).
COPY . .
# A cache per architecture: both are built at once, and the lock cargo takes on its registry is a file outside of it, so
# in a shared one they would unpack the same crate at the same time, which fails.
RUN --mount=type=cache,id=cargo-registry-$TARGETARCH,target=/usr/local/cargo/registry \
    --mount=type=cache,id=target-$TARGETARCH,target=/src/target \
    case "$TARGETARCH" in amd64) target=x86_64-unknown-linux-musl ;; arm64) target=aarch64-unknown-linux-musl ;; *) echo "unsupported architecture $TARGETARCH"; exit 1 ;; esac \
    && PACKAGE="${PACKAGE}" WEB="${WEB}" TARGET="$target" OUT=/out scripts/release.sh
# The data directory, owned by the unprivileged user the server runs as, and closed to anyone else.
RUN mkdir -p /data && chown 65532:65532 /data && chmod 700 /data

FROM scratch
ARG PACKAGE=todo-server
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/${PACKAGE} /app
COPY --from=build --chown=65532:65532 /data /data
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
# Zero-downtime rollouts (deploy/docker, deploy/k8s): a container started on a volume another container is serving
# takes over from it (and starts normally on its own); the one taken over stays up, serving nothing, until it is
# stopped, so a restart policy doesn't bring it back while it is being replaced.
ENV RXFERRIX_TAKEOVER=auto
ENV RXFERRIX_AFTER_HANDOVER=wait
USER 65532:65532
VOLUME /data
EXPOSE 8090
ENTRYPOINT ["/app"]
# The image has no curl: the binary checks its own health endpoint. A container preparing a takeover isn't listening
# yet, so it reports unhealthy until it serves (the start period covers a long preparation; checked every second until
# then, so a proxy that routes to healthy containers only adds it at once). One that handed over refuses connections.
HEALTHCHECK --interval=2s --start-interval=1s --start-period=30m --timeout=3s --retries=3 CMD ["/app", "health"]
# Behind a proxy that terminates TLS. With --https, publish 80 and 443 instead (the user needs no extra rights: the
# ports inside the container are remapped, e.g. `-p 443:8443 -p 80:8080` with `--https-addr 0.0.0.0:8443
# --http-redirect 0.0.0.0:8080 --public-url https://example.com`). The public URL tells the server which port clients
# reach HTTPS on: without it, the redirect (and with --https, every link) would name 8443. The health check then goes
# through the redirect listener, which answers it over plain HTTP:
# `-e RXFERRIX_HEALTH_URL=http://127.0.0.1:8080/api/health`.
CMD ["serve", "--http", "0.0.0.0:8090", "--dir", "/data"]
