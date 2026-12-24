# orchestrator

The orchestrator of Government Data, as the `orchestrator` module: it fires
schedules, keeps the state of every run and hands runs out to the engine
modules that run them (`engine-trino` first), which pull their work from it.

## Releasing

Each module is released by its own tag, pushed by a person:
`orchestrator-v<version>` or `engine-trino-v<version>`, where the version is
the one in `modules/<module>/module.yaml` at the tagged commit.
`.github/workflows/release.yml` then pushes the module's image to ECR as
`government-data/<module>/<module>:<version>`, builds its package
(`tools/package.sh <module> <version>`) and attaches it to the tag's GitHub
release, with the image's digest and the package's SHA-256. Each module has
its own publish role, named by the repository variable
`AWS_PUBLISH_ROLE_ORCHESTRATOR` or `AWS_PUBLISH_ROLE_ENGINE_TRINO` (from
quality-sdk's `infra/aws` output `module_publish_role_arns`), and
`AWS_REGION`. engine-trino's `proxy` image is not built here: it is
mirrored with quality-sdk's `tools/mirror-image.sh`. Its `trino` image is
Trino 484 with the platform's plugins only (`images/trino/Dockerfile`; no
Kafka and the other connectors upstream ships), which a person builds and
pushes into engine-trino's and query-trino's repositories with one digest:
`tools/push-trino-image.sh <registry> <tag>`.
