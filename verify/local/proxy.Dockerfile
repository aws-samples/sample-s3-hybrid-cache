# syntax=docker/dockerfile:1
# The proxy image of docs/DOCKER.md, built from this checkout. The one difference: the sources come from the
# named build context "source" (the repository root, set in compose.yaml), so the build context itself is this
# directory and nothing else in the checkout is sent to the builder.

# Use the Rust version pinned in rust-toolchain.toml.
FROM rust:1.98-slim-bookworm AS builder

WORKDIR /build

# --- Dependency layer ---
COPY --from=source Cargo.toml Cargo.lock build.rs ./
RUN mkdir -p src && \
    echo "fn main() {}" > src/main.rs && \
    echo "// dummy" > src/lib.rs
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/build/target,sharing=locked \
    cargo build --release

# --- Source layer ---
COPY --from=source src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/build/target,sharing=locked \
    touch src/main.rs && \
    cargo build --release && \
    cp target/release/s3-proxy /build/s3-proxy && \
    strip /build/s3-proxy

# --- Runtime ---
FROM gcr.io/distroless/cc-debian12:nonroot

COPY --from=builder /build/s3-proxy /usr/bin/s3-proxy

# proxy_only mode: the forward proxy on 3128 and the three monitoring listeners.
EXPOSE 3128 8080 8081 9090

ENTRYPOINT ["/usr/bin/s3-proxy"]
CMD ["-c", "/etc/s3-proxy/config.yaml"]
