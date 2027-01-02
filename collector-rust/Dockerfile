# Multi-stage lean image for e2-micro (~25 MB final image, ~15 MB runtime RAM)
FROM rust:1.96-slim-bookworm AS builder

# Limit parallel rustc jobs to keep peak compile RAM low on 1 GB e2-micro VMs
ARG CARGO_BUILD_JOBS=1
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src \
    && echo "fn main() {}" > src/main.rs \
    && cargo build --release --locked \
    && rm -rf src target/release/deps/crypto_market_collector* target/release/crypto-market-collector*

COPY src ./src
RUN cargo build --release --locked

FROM gcr.io/distroless/cc-debian12:nonroot

WORKDIR /app
COPY --from=builder /app/target/release/crypto-market-collector /usr/local/bin/crypto-market-collector

ENV RUST_LOG=info \
    INST_ID=BTC-USDT \
    FLUSH_INTERVAL_SECS=900 \
    OUTPUT_DIR=/tmp/market-batches

ENTRYPOINT ["/usr/local/bin/crypto-market-collector"]
