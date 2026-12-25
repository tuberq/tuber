FROM rust:1.100-bookworm AS builder
WORKDIR /src
COPY . .
RUN cargo build --release

FROM debian:bookworm-slim
COPY --from=builder /src/target/release/tuber /usr/local/bin/tuber
# Asks the metrics port if there is one, as a standby has no queue to ask.
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
  CMD if [ -n "$TUBER_METRICS_PORT" ]; then tuber status || exit 1; exit 0; fi; \
    case "$TUBER_LISTEN" in unix:*) addr="$TUBER_LISTEN" ;; *) addr="127.0.0.1:${TUBER_PORT:-11300}" ;; esac; \
    tuber stats -a "$addr" >/dev/null 2>&1 || exit 1
ENTRYPOINT ["tuber"]
