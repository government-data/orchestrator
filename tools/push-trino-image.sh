#!/usr/bin/env bash
# The platform's Trino (images/trino: 484 with its plugins only) built once
# and pushed into both engine-trino's and query-trino's ECR repositories:
# the coordinator and the workers run the very same image, by one digest.
# Run by a person with AWS credentials that may push to both repositories
# (as quality-sdk's tools/mirror-image.sh, which this replaces for Trino);
# the digest it prints is what the release's TOML names for both modules'
# `trino` image.
#
#   tools/push-trino-image.sh <registry> <tag>
#
#   <registry>  123456789012.dkr.ecr.us-east-1.amazonaws.com (any other
#               registry is used as it is, without logging in: a local one
#               to try it)
#   <tag>       e.g. 484-1: ECR tags are immutable, so a rebuild takes a
#               new one
#   PLATFORMS   linux/amd64 (default)
#   PREFIX      government-data (the repositories' prefix)
#
# Needs docker with buildx and, for ECR, the AWS CLI (AWS_PROFILE honoured).
set -euo pipefail

registry=${1:?usage: tools/push-trino-image.sh <registry> <tag>}
tag=${2:?usage: tools/push-trino-image.sh <registry> <tag>}
platforms=${PLATFORMS:-linux/amd64}
prefix=${PREFIX:-government-data}
root="$(cd "$(dirname "$0")/.." && pwd)"

config=$(mktemp -d)
trap 'rm -rf "$config"' EXIT
export DOCKER_CONFIG=$config
for dir in "$HOME/.docker/cli-plugins" /usr/local/lib/docker/cli-plugins /usr/libexec/docker/cli-plugins; do
  if [[ -d $dir ]]; then
    mkdir -p "$config/cli-plugins"
    cp -a "$dir"/. "$config/cli-plugins/"
  fi
done
if [[ $registry =~ ^[0-9]{12}\.dkr\.ecr\.([a-z0-9-]+)\.amazonaws\.com$ ]]; then
  region=${BASH_REMATCH[1]}
  aws ecr get-login-password --region "$region" |
    docker login --username AWS --password-stdin "$registry" >/dev/null
fi

engine="$registry/$prefix/engine-trino/trino:$tag"
query="$registry/$prefix/query-trino/trino:$tag"
digest_of() {
  docker buildx imagetools inspect "$1" --format '{{json .Manifest}}' |
    grep -m 1 -o 'sha256:[0-9a-f]\{64\}' || true
}

# One build pushed under both names: the same manifest, so the same digest.
echo "building images/trino for $platforms into $engine and $query"
docker buildx build --platform "$platforms" --provenance=false --sbom=false \
  --tag "$engine" --tag "$query" --push "$root/images/trino"
digest=$(digest_of "$engine")
[[ $digest =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "FAIL: no digest for $engine" >&2; exit 1; }
copied=$(digest_of "$query")
if [[ $copied != "$digest" ]]; then
  echo "FAIL: $query is $copied, not $digest" >&2
  exit 1
fi
echo "PASS: engine-trino/trino and query-trino/trino @$digest"
