//! Times the protobuf work at the boundary of a lang bridge, which passes encoded requests and
//! responses. It decodes an append of 100 Records of 1 KiB. It encodes a read page of 1000 of
//! them, about 1 MiB. Run it with `cargo run --release --example boundary`.

use prost::Message;
use std::{
    hint::black_box,
    time::{Duration, Instant},
};
use temporalio_streams_redis::proto::{
    AppendRecord, AppendRecordsRequest, ClientProducer, Payload, Producer, ReadRecordsResponse,
    StreamRecord, producer::Kind,
};

const BODY_BYTES: usize = 1024;
const RUNS: usize = 2000;

fn main() {
    let append = AppendRecordsRequest {
        stream_id: "orders-7f3e".to_string(),
        producer: Some(producer()),
        records: (0..100)
            .map(|_| AppendRecord { body: Some(body()) })
            .collect(),
    }
    .encode_to_vec();
    let page = ReadRecordsResponse {
        records: (0u64..1000)
            .map(|at| StreamRecord {
                producer: Some(producer()),
                body: Some(body()),
                offset: [[0; 8], at.to_be_bytes()].concat(),
            })
            .collect(),
    };
    println!("{:<36} {:>10} {:>10}", "", "median", "min");
    time("decode an append of 100 x 1 KiB", || {
        AppendRecordsRequest::decode(&append[..]).unwrap()
    });
    time("encode a page of 1000 x 1 KiB", || page.encode_to_vec());
}

fn producer() -> Producer {
    Producer {
        kind: Some(Kind::Client(ClientProducer {
            namespace: "default".to_string(),
            id: "8d0e5f62-3b4a-4c1d-9e7f-2a6b5c4d3e21".to_string(),
        })),
    }
}

fn body() -> Payload {
    Payload {
        metadata: [("encoding".to_string(), b"binary/plain".to_vec())].into(),
        data: vec![7; BODY_BYTES],
        ..Default::default()
    }
}

fn time<T>(name: &str, mut run: impl FnMut() -> T) {
    for _ in 0..RUNS / 10 {
        black_box(run());
    }
    let mut times: Vec<Duration> = (0..RUNS)
        .map(|_| {
            let start = Instant::now();
            black_box(run());
            start.elapsed()
        })
        .collect();
    times.sort_unstable();
    let micros = |time: Duration| format!("{:.1} us", time.as_secs_f64() * 1e6);
    println!(
        "{name:<36} {:>10} {:>10}",
        micros(times[RUNS / 2]),
        micros(times[0])
    );
}
