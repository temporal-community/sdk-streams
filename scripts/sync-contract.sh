#!/usr/bin/env bash
# Copies the Stream contract of an sdk-rust Core release, such as `CORE_TAG=core-v0.13.0`. The
# `temporalio-streams` source goes to `crates/streams-redis/src/contract`. The Store protos that
# the release compiles go to `crates/streams-redis/protos`. `crates/streams-redis/CORE_REF` gets
# the tag and its commit. Without `CORE_TAG`, the script checks that the tag still names the
# recorded commit, and copies that commit again. Then `git diff` shows if the copies still match.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
crate=$root/crates/streams-redis
contract=$crate/src/contract
protos=$crate/protos
upstream=https://github.com/temporalio/sdk-rust
# `read` fails at a last line without a newline, but it still sets the fields. The check below
# catches a file without a commit.
tag='' commit=''
read -r tag commit <"$crate/CORE_REF" || true
if [ -n "${CORE_TAG:-}" ]; then
  tag=$CORE_TAG
  ref=refs/tags/$tag
else
  if [[ ! $commit =~ ^[0-9a-f]{40}$ ]]; then
    echo "CORE_REF must have a tag and a 40-hex commit, but its commit is '$commit'" >&2
    exit 1
  fi
  # A moved tag no longer names the copied code. For an annotated tag, the peeled `^{}` line
  # has the commit.
  tagged=$(git ls-remote "$upstream" "refs/tags/$tag^{}" "refs/tags/$tag" | awk '
    NR == 1 { first = $1 }
    $2 ~ /\^\{\}$/ { peeled = $1 }
    END { print (peeled != "" ? peeled : first) }')
  if [ -z "$tagged" ]; then
    echo "sdk-rust has no tag $tag, which CORE_REF names" >&2
    exit 1
  elif [ "$tagged" != "$commit" ]; then
    echo "Tag $tag of sdk-rust names '$tagged', but CORE_REF has $commit" >&2
    exit 1
  fi
  ref=$commit
fi
# The Store messages, the SDK requests, and the files they import. `protoc` ships the
# `google/protobuf` files, so they aren't here.
files=(
  temporal/api/common/v1/message.proto
  temporal/api/enums/v1/common.proto
  temporal/api/enums/v1/event_type.proto
  temporal/api/enums/v1/reset.proto
  temporal/api/enums/v1/stream.proto
  temporal/api/sdk/v1/stream.proto
  temporal/api/stream/v1/message.proto
  temporal/api/streamservice/v1/request_response.proto
)

checkout=$(mktemp -d)
trap 'rm -rf "$checkout"' EXIT
git -C "$checkout" init -q
git -C "$checkout" fetch -q --depth 1 "$upstream" "$ref"
git -C "$checkout" checkout -q FETCH_HEAD
src=$checkout/crates/streams/src
api=$checkout/crates/protos/protos/api_upstream

# The crate is a module here, so its paths start at `crate::contract`. Its protos come from this
# crate's `proto` module. Its doctests use this crate's re-exports. The `crate::` rewrite must
# run first, or it changes the `crate::` paths that the others make.
rewrite() {
  sed -e 's/crate::/crate::contract::/g' \
    -e 's/temporalio_common::protos::/crate::proto::/g' \
    -e 's/temporalio_streams::/temporalio_streams_redis::/g' \
    -e 's/`temporalio-common`/`crate::proto`/g' \
    "$1"
}

# All checks run before any change, so a failure leaves the copies as they are. When a proto
# imports a new file, add it to the list. When the rewrites miss a path, add a rewrite.
listed() {
  local file
  for file in "${files[@]}"; do
    [ "$file" = "$1" ] && return 0
  done
  return 1
}
for file in "${files[@]}"; do
  while read -r import; do
    if ! listed "$import"; then
      echo "$file imports $import, which the list doesn't have" >&2
      exit 1
    fi
  done < <(sed -n 's|^import "\(temporal/[^"]*\)";.*$|\1|p' "$api/$file")
done
while read -r file; do
  if rewrite "$src/$file" | grep -n -E 'temporalio[-_]common|temporalio[-_]streams([^-_]|$)'; then
    echo "$file has a path of sdk-rust that the rewrites don't change" >&2
    exit 1
  fi
done < <(cd "$src" && find . -type f)

find "$contract" -mindepth 1 ! -path "$contract/README.md" -delete
while read -r file; do
  copy=$contract/${file/#.\/lib.rs/./mod.rs}
  mkdir -p "$(dirname "$copy")"
  rewrite "$src/$file" >"$copy"
done < <(cd "$src" && find . -type f)

rm -rf "$protos/temporal"
for file in "${files[@]}"; do
  mkdir -p "$protos/$(dirname "$file")"
  cp "$api/$file" "$protos/$file"
done
echo "$tag $(git -C "$checkout" rev-parse HEAD)" >"$crate/CORE_REF"
