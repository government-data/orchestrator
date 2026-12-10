# engine-trino's own image: the job runner (`trino-job-runner`) and the
# rules service (`trino-rules`), on a distroless, non-root base. The
# coordinator runs Trino's image, mirrored. Build context: the
# repository's root:
#   docker build -f modules/engine-trino/Dockerfile -t engine-trino .
FROM rust:1.90-bookworm@sha256:3914072ca0c3b8aad871db9169a651ccfce30cf58303e5d6f2db16d1d8a7e58f AS builder
WORKDIR /app
COPY . .
RUN cargo build --release --locked -p engine-trino-service

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS runtime
COPY --from=builder /app/target/release/trino-job-runner /usr/local/bin/trino-job-runner
COPY --from=builder /app/target/release/trino-rules /usr/local/bin/trino-rules
USER nonroot
