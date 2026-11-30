#!/usr/bin/env bash
# A module's package for quality-sdk, made the way the core and lake-rustfs
# make theirs:
#
#   tools/package.sh MODULE VERSION   # VERSION must be modules/MODULE/module.yaml's
#
# writes MODULE-VERSION.tar.gz (in OUT_DIR, default dist/) with, at its root,
# the module's folder (modules/MODULE): module.yaml, compose.yml and the
# files they name or compose.yml mounts. The image's sources stay out: the
# Dockerfile, the module's crates and its web are built into its image, not
# shipped.
#
# The files are taken from the commit (HEAD), never the working tree, so
# nothing local (.env, keys) can come in. Regular files and directories only,
# as quality-sdk's package reader accepts; owner root, the commit's time,
# sorted, gzip without a name or time: the same commit makes the same bytes,
# which the signed index pins by SHA-256.
set -euo pipefail
export LC_ALL=C
root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

module="${1:-}"
version="${2:-}"
if [[ -z "$module" || -z "$version" ]]; then
  echo "usage: tools/package.sh MODULE VERSION" >&2
  exit 2
fi
if [[ ! "$module" =~ ^[a-z0-9]+(-[a-z0-9]+)*$ ]] || ! git cat-file -e "HEAD:modules/$module/module.yaml" 2>/dev/null; then
  echo "no module $module: modules/$module/module.yaml is not in HEAD" >&2
  exit 2
fi
manifest="$(git show "HEAD:modules/$module/module.yaml")"
name="$(sed -n 's/^name: *\([^ #]*\).*$/\1/p' <<<"$manifest")"
want="$(sed -n 's/^version: *\([^ #]*\).*$/\1/p' <<<"$manifest")"
if [[ "$name" != "$module" ]]; then
  echo "modules/$module/module.yaml names $name, not $module" >&2
  exit 2
fi
if [[ "$version" != "$want" ]]; then
  echo "VERSION $version is not modules/$module/module.yaml's ($want)" >&2
  exit 2
fi

out="${OUT_DIR:-dist}"
mkdir -p "$out"
stage="$(mktemp -d)"
trap 'rm -rf -- "${stage:?}"' EXIT
git archive --format=tar "HEAD:modules/$module" | tar -x -C "$stage"
rm -rf -- "${stage:?}/Dockerfile" "${stage:?}/crates" "${stage:?}/web"

# The package's modes, not this machine's umask.
chmod -R u=rwX,go=rX "$stage"

bad="$(find "$stage" ! -type f ! -type d)"
if [[ -n "$bad" ]]; then
  echo "not a file or a directory: ${bad//$stage\//}" >&2
  exit 1
fi

when="$(git log -1 --format=%cI HEAD)"
package="$out/$module-$version.tar.gz"
tar -C "$stage" --sort=name --owner=0 --group=0 --numeric-owner --mtime="$when" \
  --format=gnu -cf - . | gzip -n >"$package.partial"
mv -f "$package.partial" "$package"
echo "$package ($(git rev-parse --short HEAD)):"
tar -tzf "$package" | grep -v '/$' | sed 's|^\./|  |'
