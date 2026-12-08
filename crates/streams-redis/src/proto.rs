//! The Stream protos of `temporalio/api` that the Store and
//! [`StreamRuntime`](crate::StreamRuntime) use. The requests of an SDK are in [`sdk`].

pub use crate::contract::proto::*;
pub use prost_types::{Duration, Timestamp};
pub use temporal::api::common::v1::{Payload, payload};

// The generated code uses relative paths to other packages, so the modules must follow the proto
// packages. `dead_code` is allowed because the common package has messages of other APIs.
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
