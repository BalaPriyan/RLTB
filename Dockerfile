FROM rust:1-slim-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        pkg-config \
        libclang-dev \
        cmake \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY apps/ ./apps/
COPY crates/ ./crates/
COPY resources/ ./resources/

RUN cargo build --release --bin mltb-bot

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        ffmpeg \
        nodejs \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --shell /usr/sbin/nologin mltb

WORKDIR /app
COPY --from=builder /build/target/release/mltb-bot /usr/local/bin/mltb-bot
COPY resources/ ./resources/

RUN mkdir -p /app/data /app/downloads && chown -R mltb:mltb /app
USER mltb

ENV SESSION_FILE=/app/data/bot.session

CMD ["mltb-bot"]
