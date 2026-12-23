# syntax=docker/dockerfile:1
#
# {{name}} as a `FROM scratch` image: one static binary (musl, everything linked in, the web app embedded), CA
# certificates for outgoing TLS (S3, OAuth, SMTP, Let's Encrypt), and a data volume.
#
#   docker build -t {{name}} .
#   docker run -p 8090:8090 -v {{name}}-data:/data {{name}}
#   docker run --rm -it -v {{name}}-data:/data {{name}} migrate status --dir /data   # any CLI command
#   docker buildx build --platform linux/amd64,linux/arm64 -t registry.example.com/{{name}} --push .
#
# Before building: commit (or at least keep) Cargo.lock, and for a web app the generated API in web/src/rxferrix
# (`cargo run -- codegen --out web/src/rxferrix`, or any `cargo run -- serve --dev`): the image builds the web app
# but doesn't run the server to generate it. An app created with `--rxferrix-path` depends on that checkout by a path
# outside this directory, which `docker build` can't see: use the published crate for images.
#
# Commands that write (`admin`, `env`, `restore`, `import`) need the data directory to themselves: stop the server's
# container first. The first administrator needs no command: the server prints a setup link while there is none.

ARG RUST_VERSION=1.99
ARG BUN_VERSION=1.4.4

# bun runs in the build stage, on the builder's platform, whatever the image's.
FROM --platform=$BUILDPLATFORM oven/bun:${BUN_VERSION} AS bun

# The build runs on the builder's own platform and cross-compiles for the image's (zig as the C compiler and linker,
# through cargo-zigbuild), so an arm64 image builds as fast as an amd64 one, without emulation.
FROM --platform=$BUILDPLATFORM rust:${RUST_VERSION}-bookworm AS build
ARG TARGETARCH
ARG ZIG_VERSION=0.15.2
# The tarballs' SHA-256 from https://ziglang.org/download/index.json; change them with ZIG_VERSION.
ARG ZIG_SHA256_X86_64=02aa270f183da276e5b5920b1dac44a63f1a49e55050ebde3aecc9eb82f93239
ARG ZIG_SHA256_AARCH64=958ed7d1e00d0ea76590d27666efbf7a932281b3d7ba0c6b01b0ff26498f667f
ARG ZIGBUILD_VERSION=0.23.4
RUN apt-get update && apt-get install -y --no-install-recommends xz-utils ca-certificates && rm -rf /var/lib/apt/lists/*
RUN arch="$(uname -m)" \
    && case "$arch" in x86_64) sha="$ZIG_SHA256_X86_64" ;; aarch64) sha="$ZIG_SHA256_AARCH64" ;; *) echo "no zig for $arch"; exit 1 ;; esac \
    && curl -fsSL -o /tmp/zig.tar.xz "https://ziglang.org/download/${ZIG_VERSION}/zig-${arch}-linux-${ZIG_VERSION}.tar.xz" \
    && echo "${sha}  /tmp/zig.tar.xz" | sha256sum -c - \
    && tar -xJf /tmp/zig.tar.xz -C /opt && rm /tmp/zig.tar.xz \
    && ln -s "/opt/zig-${arch}-linux-${ZIG_VERSION}/zig" /usr/local/bin/zig
RUN cargo install --locked cargo-zigbuild --version "${ZIGBUILD_VERSION}"
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
WORKDIR /src
COPY . .
# The web app, which the binary embeds (src/app.rs).
RUN if [ -f web/package.json ]; then \
      test -f web/src/rxferrix/api.ts || { echo "web/src/rxferrix is missing: run \`cargo run -- codegen --out web/src/rxferrix\` first"; exit 1; }; \
      cd web && if [ -f bun.lock ]; then bun install --frozen-lockfile; else bun install; fi && bun run build; \
    fi
# The context includes .cargo/config.toml, which gives the bundled SQLite its build flags (LIBSQLITE3_FLAGS; don't set
# that variable here or in --build-arg: it would replace them). The CFLAGS are for sqlite-vec, which needs the BSD
# integer types musl only declares with _BSD_SOURCE.
# A cache per architecture: both are built at once, and the lock cargo takes on its registry is a file outside of it, so
# in a shared one they would unpack the same crate at the same time, which fails.
RUN --mount=type=cache,id=cargo-registry-$TARGETARCH,target=/usr/local/cargo/registry \
    --mount=type=cache,id=target-$TARGETARCH,target=/src/target \
    case "$TARGETARCH" in amd64) target=x86_64-unknown-linux-musl ;; arm64) target=aarch64-unknown-linux-musl ;; *) echo "unsupported architecture $TARGETARCH"; exit 1 ;; esac \
    && rustup target add "$target" \
    && export "CFLAGS_$(echo "$target" | tr '-' '_')=-Du_int8_t=uint8_t -Du_int16_t=uint16_t -Du_int64_t=uint64_t" \
    && locked="$(test -f Cargo.lock && echo --locked || true)" \
    && cargo zigbuild $locked --release --target "$target" \
    && mkdir -p /out && cp "target/$target/release/{{name}}" /out/app
# The data directory, owned by the unprivileged user the server runs as, and closed to anyone else.
RUN mkdir -p /data && chown 65532:65532 /data && chmod 700 /data

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/app /app
COPY --from=build --chown=65532:65532 /data /data
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
# Zero-downtime rollouts: a container started on a volume another container is serving takes over from it (and starts
# normally on its own); the one taken over stays up, serving nothing, until it is stopped, so a restart policy doesn't
# bring it back while it is being replaced.
ENV RXFERRIX_TAKEOVER=auto
ENV RXFERRIX_AFTER_HANDOVER=wait
USER 65532:65532
VOLUME /data
EXPOSE 8090
ENTRYPOINT ["/app"]
# The image has no curl: the binary checks its own health endpoint. A container preparing a takeover reports unhealthy
# until it serves.
HEALTHCHECK --interval=2s --start-interval=1s --start-period=30m --timeout=3s --retries=3 CMD ["/app", "health"]
# Behind a proxy that terminates TLS; pass `--public-url https://...` so links and OAuth callbacks name the public URL.
CMD ["serve", "--http", "0.0.0.0:8090", "--dir", "/data"]
