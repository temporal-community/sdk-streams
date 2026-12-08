// `protos/API_REF` has the temporalio/api commit of the copies, and `scripts/update-protos.sh`
// replaces them.
fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=protos");
    prost_build::compile_protos(
        &["protos/temporal/api/streamservice/v1/request_response.proto"],
        &["protos"],
    )
}
