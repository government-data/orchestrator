# The orchestrator's image: the server (`orchestrator`) and the people's
# web it serves under /orchestrator/, on a distroless, non-root base. Build
# context: the repository's root:
#   docker build -f modules/orchestrator/Dockerfile -t orchestrator .
FROM node:22-slim AS web
RUN corepack enable
WORKDIR /web
COPY modules/orchestrator/web/package.json modules/orchestrator/web/pnpm-lock.yaml ./
RUN pnpm install --frozen-lockfile
COPY modules/orchestrator/web/ ./
RUN pnpm run build

FROM rust:1.90-bookworm AS builder
WORKDIR /app
COPY . .
RUN cargo build --release --locked -p orchestrator-server --bin orchestrator

FROM gcr.io/distroless/cc-debian12:nonroot AS runtime
COPY --from=builder /app/target/release/orchestrator /usr/local/bin/orchestrator
# Read from ORCHESTRATOR_WEB_DIR's default.
COPY --from=web /web/dist /usr/share/orchestrator/web
USER nonroot
ENTRYPOINT ["/usr/local/bin/orchestrator"]
