# Moan relay — multi-stage Docker build.
# Stage 1: compile the Rust binary. Stage 2: a slim runtime image
# with just the binary (no Rust toolchain, no source).
# The server makes no outbound connections and serves no TLS
# itself (Render terminates TLS), so the runtime needs nothing
# but glibc — plain debian:bookworm-slim is enough.

FROM rust:1-slim-bookworm AS builder
WORKDIR /app
COPY Cargo.toml ./
COPY src ./src
# First build also writes Cargo.lock — commit it afterwards so
# later builds pin the exact dependency versions.
RUN cargo build --release

FROM debian:bookworm-slim
COPY --from=builder /app/target/release/moan-relay-axum /usr/local/bin/moan-relay-axum
# Render injects PORT itself; 10000 is the default when it is absent.
ENV PORT=10000
EXPOSE 10000
CMD ["moan-relay-axum"]
