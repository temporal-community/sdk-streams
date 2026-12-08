"""Times the protobuf work on the Python side of the native Store boundary.

It encodes an append of 100 Records of 1 KiB. It decodes a read page of 1000 of
them, about 1 MiB. The messages come from the protos of the Rust crate, so both
sides use the same ones. Run it in ``python/`` with
``uv run --no-project --with protobuf --with grpcio-tools python
scripts/bench_boundary.py``.
"""

from __future__ import annotations

import importlib
import statistics
import sys
import tempfile
import timeit
from collections.abc import Callable
from pathlib import Path
from typing import Any

import grpc_tools
from grpc_tools import protoc

PROTOS = Path(__file__).resolve().parents[2] / "crates" / "streams-redis" / "protos"
RUNS = 2000


def generate(out: Path) -> Any:
    include = Path(grpc_tools.__file__).parent / "_proto"
    files = [str(path.relative_to(PROTOS)) for path in PROTOS.rglob("*.proto")]
    args = ["protoc", f"-I{PROTOS}", f"-I{include}", f"--python_out={out}", *files]
    if protoc.main(args) != 0:
        raise RuntimeError("protoc failed")
    sys.path.insert(0, str(out))
    return importlib.import_module("temporal.api.streamservice.v1.request_response_pb2")


def time(name: str, run: Callable[[], object]) -> None:
    timeit.repeat(run, number=1, repeat=RUNS // 10)
    times = sorted(timeit.repeat(run, number=1, repeat=RUNS))
    median = statistics.median(times) * 1e6
    print(f"{name:<36} {median:>7.1f} us {times[0] * 1e6:>7.1f} us")


def main() -> None:
    with tempfile.TemporaryDirectory() as out:
        api = generate(Path(out))
        producer = {
            "client": {
                "namespace": "default",
                "id": "8d0e5f62-3b4a-4c1d-9e7f-2a6b5c4d3e21",
            }
        }
        body = {"metadata": {"encoding": b"binary/plain"}, "data": bytes(1024)}
        append = api.AppendRecordsRequest(
            stream_id="orders-7f3e",
            producer=producer,
            records=[{"body": body}] * 100,
        )
        page = api.ReadRecordsResponse(
            records=[
                {"producer": producer, "body": body, "offset": at.to_bytes(16, "big")}
                for at in range(1000)
            ]
        ).SerializeToString()
        print(f"{'':<36} {'median':>10} {'min':>10}")
        time("encode an append of 100 x 1 KiB", append.SerializeToString)
        time(
            "decode a page of 1000 x 1 KiB",
            lambda: api.ReadRecordsResponse.FromString(page),
        )


if __name__ == "__main__":
    main()
