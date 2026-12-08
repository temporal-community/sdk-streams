#!/usr/bin/env bash
# Copies the Stream contract of an sdk-rust Core release, such as `CORE_TAG=core-v0.13.0`: the
# source of its `temporalio-streams` crate into `crates/streams-redis/src/contract`, and the Store
# protos that the release compiles into `crates/streams-redis/protos`. Then
# `crates/streams-redis/CORE_REF` has the tag and its commit. Without `CORE_TAG` the script copies
# the recorded commit again, so that `git diff` shows whether the copies still match it.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
crate=$root/crates/streams-redis
contract=$crate/src/contract
protos=$crate/protos
read -r tag commit <"$crate/CORE_REF"
if [ -n "${CORE_TAG:-}" ]; then
  tag=$CORE_TAG
  ref=refs/tags/$tag
else
  ref=$commit
fi
# The Store messages, the requests of an SDK, and the files that they import. protoc has the
# `google/protobuf` ones.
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
git -C "$checkout" fetch -q --depth 1 https://github.com/temporalio/sdk-rust "$ref"
git -C "$checkout" checkout -q FETCH_HEAD
src=$checkout/crates/streams/src
api=$checkout/crates/protos/protos/api_upstream

# The crate is a module here, so its paths start at `crate::contract`. Its protos are this crate's
# `proto` module, and its doctests use the re-exports of this crate. The first rewrite must come
# before the ones that make a `crate::` path.
rewrite() {
  sed -e 's/crate::/crate::contract::/g' \
    -e 's/temporalio_common::protos::/crate::proto::/g' \
    -e 's/temporalio_streams::/temporalio_streams_redis::/g' \
    -e 's/`temporalio-common`/`crate::proto`/g' \
    "$1"
}

# Each check comes before any change, so that a failure leaves the copies as they are. A file
# that a proto starts to import must join the list, and a path that the rewrites miss needs a
# new rewrite.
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
