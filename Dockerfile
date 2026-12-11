# ---- Build stage ----
FROM rust:1-bookworm AS builder

WORKDIR /app

# Dependencies first, so that a source change does not rebuild them
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && touch src/lib.rs \
    && cargo build --release --locked \
    && rm -rf src

COPY src ./src
RUN touch src/main.rs src/lib.rs && cargo build --release --locked

# ---- Runtime stage ----
FROM debian:bookworm-slim

LABEL project=gtfs-rt

WORKDIR /app

COPY --from=builder /app/target/release/idfm-gtfs-rt /usr/local/bin/idfm-gtfs-rt

RUN mkdir -p /app/gtfs-data

EXPOSE 8507

CMD ["idfm-gtfs-rt"]
