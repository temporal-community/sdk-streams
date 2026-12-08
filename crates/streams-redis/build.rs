// Don't edit `protos` by hand. `scripts/sync-contract.sh` copies them from the sdk-rust commit in
// `CORE_REF`.
fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=protos");
    prost_build::compile_protos(
        &[
            "protos/temporal/api/sdk/v1/stream.proto",
            "protos/temporal/api/streamservice/v1/request_response.proto",
        ],
        &["protos"],
    )
}
