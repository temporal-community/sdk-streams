//! The Stream protos of temporalio/api, as the Store and [`StreamRuntime`](crate::StreamRuntime)
//! take and return them. The requests of an SDK are in [`sdk`].

pub use crate::contract::proto::*;
pub use prost_types::{Duration, Timestamp};
pub use temporal::api::common::v1::{Payload, payload};

// The generated code refers to other packages by their relative module paths, so the modules
// follow the proto packages. The common package has messages of other APIs, which the Store
// doesn't use.
#[allow(dead_code, missing_docs, unreachable_pub, clippy::all)]
pub(crate) mod temporal {
    pub mod api {
        pub mod common {
            pub mod v1 {
                include!(concat!(env!("OUT_DIR"), "/temporal.api.common.v1.rs"));
            }
        }
        pub mod enums {
            pub mod v1 {
                include!(concat!(env!("OUT_DIR"), "/temporal.api.enums.v1.rs"));
            }
        }
        pub mod sdk {
            pub mod v1 {
                include!(concat!(env!("OUT_DIR"), "/temporal.api.sdk.v1.rs"));
            }
        }
        pub mod stream {
            pub mod v1 {
                include!(concat!(env!("OUT_DIR"), "/temporal.api.stream.v1.rs"));
            }
        }
        pub mod streamservice {
            pub mod v1 {
                include!(concat!(
                    env!("OUT_DIR"),
                    "/temporal.api.streamservice.v1.rs"
                ));
            }
        }
    }
}
