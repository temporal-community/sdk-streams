#!/usr/bin/env bash
# Copies the Store protos from temporalio/api at `API_REF`, a full commit SHA or a branch, and
# records the commit in `crates/streams-redis/protos/API_REF`. Without `API_REF` it copies the
# recorded commit again, so that `git diff` shows whether the copies still match it.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
dest=$root/crates/streams-redis/protos
ref=${API_REF:-$(cat "$dest/API_REF")}
# The Store messages and the files that they import. protoc has the `google/protobuf` ones.
files=(
  temporal/api/common/v1/message.proto
  temporal/api/enums/v1/common.proto
  temporal/api/enums/v1/event_type.proto
  temporal/api/enums/v1/reset.proto
  temporal/api/enums/v1/stream.proto
  temporal/api/stream/v1/message.proto
  temporal/api/streamservice/v1/request_response.proto
)

checkout=$(mktemp -d)
trap 'rm -rf "$checkout"' EXIT
git -C "$checkout" init -q
git -C "$checkout" fetch -q --depth 1 https://github.com/temporalio/api "$ref"
git -C "$checkout" checkout -q FETCH_HEAD

# A file that a copy starts to import must join the list. The check comes before any change, so
# that a failure leaves the copies as they are.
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
  done < <(sed -n 's|^import "\(temporal/[^"]*\)";.*$|\1|p' "$checkout/$file")
done

rm -rf "$dest/temporal"
for file in "${files[@]}"; do
  mkdir -p "$dest/$(dirname "$file")"
  cp "$checkout/$file" "$dest/$file"
done
git -C "$checkout" rev-parse HEAD >"$dest/API_REF"
