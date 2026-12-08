#!/usr/bin/env bash
# The unreleased Streams crate needs a local `SDK_RUST_PATH` or a Git source.
# `SDK_RUST_GIT` and `SDK_RUST_REF` select that source. The ref is a Core release tag such as
# `core-v0.13.0`, a full commit SHA, or a branch.
set -euo pipefail

if [ -n "${SDK_RUST_PATH:-}" ]; then
  common="path = \"$SDK_RUST_PATH/crates/common\""
  streams="path = \"$SDK_RUST_PATH/crates/streams\""
else
  git=${SDK_RUST_GIT:-https://github.com/temporalio/sdk-rust}
  ref=${SDK_RUST_REF:-main}
  # Cargo takes a release tag as a `tag`, a commit SHA as a `rev` and a branch name as a `branch`.
  if [[ $ref =~ ^core-v[0-9]+\.[0-9]+\.[0-9]+ ]]; then
    common="git = \"$git\", tag = \"$ref\""
  elif [[ $ref =~ ^[0-9a-f]{40}$ ]]; then
    common="git = \"$git\", rev = \"$ref\""
  else
    common="git = \"$git\", branch = \"$ref\""
  fi
  streams=$common
fi
mkdir -p .cargo
cat >.cargo/config.toml <<TOML
[patch.crates-io]
temporalio-common = { $common }
temporalio-streams = { $streams }
TOML
