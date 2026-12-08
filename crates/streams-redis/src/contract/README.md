# The Stream contract of Core

Don't edit these files. `scripts/sync-contract.sh` copies them from `crates/streams/src` of
temporalio/sdk-rust, at the Core release that `crates/streams-redis/CORE_REF` names, and rewrites
their paths so that the crate is this module and its protos are those of `crate::proto`. `lib.rs`
becomes `mod.rs`. To take a new release, run `CORE_TAG=<tag> scripts/sync-contract.sh`.
