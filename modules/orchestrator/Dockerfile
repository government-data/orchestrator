# The orchestrator's image: the server (`orchestrator`) and the people's
# web it serves under /orchestrator/, on a distroless, non-root base. Build
# context: the repository's root:
#   docker build -f modules/orchestrator/Dockerfile -t orchestrator .
FROM node:22-slim@sha256:bb1bfa8eeb0ecbb463fc52f1b689d147b73f53cc57ab6cf0d22eb27504e27070 AS web
RUN corepack enable
WORKDIR /web
COPY modules/orchestrator/web/package.json modules/orchestrator/web/pnpm-lock.yaml ./
RUN pnpm install --frozen-lockfile
COPY modules/orchestrator/web/ ./
RUN pnpm run build

FROM rust:1.90-bookworm@sha256:3914072ca0c3b8aad871db9169a651ccfce30cf58303e5d6f2db16d1d8a7e58f AS builder
WORKDIR /app
COPY . .
RUN cargo build --release --locked -p orchestrator-server --bin orchestrator

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS runtime
COPY --from=builder /app/target/release/orchestrator /usr/local/bin/orchestrator
# Read from ORCHESTRATOR_WEB_DIR's default.
COPY --from=web /web/dist /usr/share/orchestrator/web
USER nonroot
ENTRYPOINT ["/usr/local/bin/orchestrator"]
