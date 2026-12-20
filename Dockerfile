# Status: Pending Glama build test (local Docker engine absent on build host; native Rust release build & keyless stdio initialize/tools/list verified)
# syntax=docker/dockerfile:1

FROM rust:1-trixie AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake clang \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# Copy manifests first for dependency layer caching
COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release --locked --bin dacrel-mcp

FROM debian:trixie-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --shell /usr/sbin/nologin dacrel

COPY --from=builder /src/target/release/dacrel-mcp /usr/local/bin/dacrel-mcp

USER dacrel
ENV DACREL_API_URL=https://dacrel.com

# Supply DACREL_API_KEY at runtime for authenticated tool calls.
# initialize, ping, and tools/list work without an API key for automated registry inspection.
ENTRYPOINT ["/usr/local/bin/dacrel-mcp"]
CMD ["stdio"]
