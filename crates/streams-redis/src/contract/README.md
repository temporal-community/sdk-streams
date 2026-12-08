# The Stream contract of Core

Don't edit these files. They must match the sdk-rust commit that `crates/streams-redis/CORE_REF`
names. `scripts/sync-contract.sh` copies them from `crates/streams/src` of `temporalio/sdk-rust`.
It changes their paths, so the crate works as this module and uses the protos of `crate::proto`.
`lib.rs` becomes `mod.rs`. To take a release, run `CORE_TAG=<tag> scripts/sync-contract.sh`. To
take a commit, run `CORE_COMMIT=<40-hex sha> scripts/sync-contract.sh`.
