# Multi-stage lean image for e2-micro (~25 MB final image, ~15 MB runtime RAM)
FROM rust:1.85-slim AS builder

WORKDIR /app
COPY Cargo.toml ./
RUN mkdir -p src && echo "fn main() {}" > src/main.rs && cargo build --release && rm -rf src

COPY src ./src
RUN touch src/main.rs && cargo build --release

FROM gcr.io/distroless/cc-debian12:nonroot

WORKDIR /app
COPY --from=builder /app/target/release/crypto-market-collector /usr/local/bin/crypto-market-collector

ENV RUST_LOG=info \
    INST_ID=BTC-USDT \
    FLUSH_INTERVAL_SECS=900 \
    OUTPUT_DIR=/tmp/market-batches

ENTRYPOINT ["/usr/local/bin/crypto-market-collector"]
