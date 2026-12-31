"""The boundary between Python and the native module of the Redis Store."""

import asyncio
import os
import subprocess
import sys
import time
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from conftest import Redis, free_port
from google.protobuf.duration_pb2 import Duration
from temporalio.api.common.v1 import Payload
from temporalio.api.enums.v1 import StreamErrorReason
from temporalio.api.stream.v1 import (
    ActivityAttempt,
    AppendRecord,
    ClientProducer,
    Producer,
    StreamRecord,
    WorkflowActivityProducer,
)
from temporalio.api.streamservice.v1 import (
    AppendRecordsRequest,
    CreateStreamRequest,
    CreateStreamResponse,
    DescribeStreamRequest,
    DescribeStreamResponse,
    ReadRecordsRequest,
    ReadRecordsResponse,
)
from temporalio.streams import StreamError, StreamStoreCallContext

from temporalio_streams_redis import RedisStreamStore

CLIENT = Producer(client=ClientProducer(namespace="default", id="client:test"))
CONTEXT = StreamStoreCallContext()


def new_store(redis: Redis, **options: Any) -> RedisStreamStore:
    # Each Store has its own key prefix, so the tests of one server share no Stream.
    return RedisStreamStore(redis.url, key_prefix=f"test-{uuid.uuid4()}", **options)


def activity(attempt: int) -> Producer:
    """Return the Producer of one attempt of an Activity."""
    produced = ActivityAttempt(attempt=attempt)
    produced.attempt_scheduled_time.seconds = attempt
    activity = WorkflowActivityProducer(
        namespace="default",
        workflow_id="wf",
        run_id="run",
        activity_id="act",
        attempt=produced,
    )
    return Producer(workflow_activity=activity)


def body(data: bytes) -> AppendRecord:
    return AppendRecord(body=Payload(metadata={"encoding": b"binary/plain"}, data=data))


async def test_the_four_calls_cross_the_boundary(redis: Redis):
    store = new_store(redis)
    created = await store.create_stream(
        CreateStreamRequest(stream_id="s"), request_id="create-1", context=CONTEXT
    )
    assert created == CreateStreamResponse(created=True)
    batch = AppendRecordsRequest(
        stream_id="s", producer=activity(1), records=[body(b"a"), body(b"b")]
    )
    appended = await store.append_records(batch, request_id="append-1", context=CONTEXT)
    # A resend has the answer of the first write, which shows that the request id crossed.
    assert (
        await store.append_records(batch, request_id="append-1", context=CONTEXT)
        == appended
    )

    page = await store.read_records(
        ReadRecordsRequest(stream_id="s", max_records=1), context=CONTEXT
    )
    [first] = page.records
    assert first.offset < appended.last_offset
    assert page == ReadRecordsResponse(
        records=[
            StreamRecord(
                producer=activity(1), body=body(b"a").body, offset=first.offset
            )
        ]
    )
    described = await store.describe_stream(
        DescribeStreamRequest(stream_id="s"), context=CONTEXT
    )
    assert described == DescribeStreamResponse(last_offset=appended.last_offset)
    rest = await store.read_records(
        ReadRecordsRequest(stream_id="s", after_offset=first.offset), context=CONTEXT
    )
    second = StreamRecord(
        producer=activity(1), body=body(b"b").body, offset=appended.last_offset
    )
    assert rest == ReadRecordsResponse(records=[second])


async def test_appends_awaited_in_any_order_keep_the_order_of_the_calls(redis: Redis):
    store = new_store(redis)
    await store.create_stream(
        CreateStreamRequest(stream_id="s"), request_id="", context=CONTEXT
    )
    calls = [
        store.append_records(
            AppendRecordsRequest(stream_id="s", producer=CLIENT, records=[body(data)]),
            request_id="",
            context=CONTEXT,
        )
        for data in (b"a", b"b", b"c")
    ]
    for call in reversed(calls):
        await call
    page = await store.read_records(ReadRecordsRequest(stream_id="s"), context=CONTEXT)
    assert [record.body.data for record in page.records] == [b"a", b"b", b"c"]


async def test_appends_cancelled_newest_first_leave_no_gap(redis: Redis):
    # Check that appends cancelled from newest to oldest, as Core does it, leave no gap.
    # A race with the sender shows up in only some rounds, so the test runs 40.
    store = new_store(redis)
    loop = asyncio.get_running_loop()
    for run in range(40):
        stream_id = f"s{run}"
        await store.create_stream(
            CreateStreamRequest(stream_id=stream_id), request_id="", context=CONTEXT
        )
        calls = [
            asyncio.create_task(
                store.append_records(
                    AppendRecordsRequest(
                        stream_id=stream_id, producer=CLIENT, records=[body(b"%d" % at)]
                    ),
                    request_id="",
                    context=CONTEXT,
                )
            )
            for at in range(300)
        ]
        await calls[50]
        for call in reversed(calls):
            loop.call_soon(call.cancel)
        await asyncio.gather(*calls, return_exceptions=True)
        # After this append, Redis rejects a delayed request of a cancelled append.
        end = AppendRecordsRequest(
            stream_id=stream_id, producer=CLIENT, records=[body(b"end")]
        )
        await store.append_records(end, request_id="", context=CONTEXT)
        page = await store.read_records(
            ReadRecordsRequest(stream_id=stream_id), context=CONTEXT
        )
        *written, last = [record.body.data for record in page.records]
        assert last == b"end"
        assert written == [b"%d" % at for at in range(len(written))]


async def test_a_refusal_keeps_its_reason(redis: Redis):
    reasons = StreamErrorReason
    store = new_store(redis, fence=True)
    append = AppendRecordsRequest(
        stream_id="s", producer=activity(2), records=[body(b"a")]
    )
    create = CreateStreamRequest(stream_id="s")

    async def refused(call: Any) -> StreamErrorReason.ValueType:
        with pytest.raises(StreamError) as raised:
            await call
        assert raised.value.non_retryable
        return raised.value.reason

    assert (
        await refused(store.append_records(append, request_id="", context=CONTEXT))
        == reasons.STREAM_ERROR_REASON_NOT_FOUND
    )
    await store.create_stream(create, request_id="", context=CONTEXT)
    assert (
        await refused(store.create_stream(create, request_id="", context=CONTEXT))
        == reasons.STREAM_ERROR_REASON_ALREADY_EXISTS
    )
    await store.append_records(append, request_id="", context=CONTEXT)
    earlier = AppendRecordsRequest(
        stream_id="s", producer=activity(1), records=[body(b"b")]
    )
    assert (
        await refused(store.append_records(earlier, request_id="", context=CONTEXT))
        == reasons.STREAM_ERROR_REASON_FENCED
    )
    # The limits of a batch are those of the SDK's Stream config, so the Store has none.
    many = AppendRecordsRequest(
        stream_id="s", producer=CLIENT, records=[body(b"c")] * 1001
    )
    await store.append_records(many, request_id="", context=CONTEXT)
    high = ReadRecordsRequest(stream_id="s", after_offset=b"\xff" * 16)
    assert (
        await refused(store.read_records(high, context=CONTEXT))
        == reasons.STREAM_ERROR_REASON_OFFSET_TOO_HIGH
    )
    short = ReadRecordsRequest(stream_id="s", after_offset=b"12345")
    assert (
        await refused(store.read_records(short, context=CONTEXT))
        == reasons.STREAM_ERROR_REASON_INVALID_ARGUMENT
    )
    # The Retention of 1 ms has passed since the create.
    expires = new_store(redis, retention=timedelta(milliseconds=1))
    await expires.create_stream(create, request_id="", context=CONTEXT)
    await asyncio.sleep(0.01)
    assert (
        await refused(expires.append_records(append, request_id="", context=CONTEXT))
        == reasons.STREAM_ERROR_REASON_EXPIRED
    )
    # A Store that doesn't fence takes the earlier attempt, as the default is.
    plain = new_store(redis)
    await plain.create_stream(create, request_id="", context=CONTEXT)
    await plain.append_records(append, request_id="", context=CONTEXT)
    await plain.append_records(earlier, request_id="", context=CONTEXT)


def blocked_reads(redis: Redis) -> int:
    clients = redis.command("CLIENT", "LIST").splitlines()
    return sum(" cmd=xread " in client and " flags=b" in client for client in clients)


async def test_a_cancelled_read_frees_its_connection(redis: Redis):
    store = new_store(redis)
    await store.create_stream(
        CreateStreamRequest(stream_id="s"), request_id="", context=CONTEXT
    )
    waits = ReadRecordsRequest(stream_id="s", wait=Duration(seconds=60))
    before = blocked_reads(redis)
    read = asyncio.create_task(store.read_records(waits, context=CONTEXT))
    try:
        async with asyncio.timeout(20):
            while blocked_reads(redis) == before:
                if read.done():
                    await read
                    pytest.fail("The read ended before blocking on Redis")
                await asyncio.sleep(0.01)
    finally:
        read.cancel()
        await asyncio.gather(read, return_exceptions=True)
    with pytest.raises(asyncio.CancelledError):
        await read
    deadline = time.monotonic() + 20
    while blocked_reads(redis) != before:
        assert time.monotonic() < deadline, "the read still blocks on Redis"
        await asyncio.sleep(0.01)


# The fork is what the test is about, and the child only makes one call and exits.
@pytest.mark.filterwarnings(
    "ignore:This process .* is multi-threaded:DeprecationWarning"
)
async def test_a_store_in_a_forked_child_raises(redis: Redis):
    store = new_store(redis)
    describe = DescribeStreamRequest(stream_id="s")
    # The first call starts the threads of the Store in this process.
    with pytest.raises(StreamError):
        await store.describe_stream(describe, context=CONTEXT)
    pid = os.fork()
    if pid == 0:
        code = 1
        try:
            store.describe_stream(describe, context=CONTEXT).send(None)
        except RuntimeError as err:
            code = 0 if "child of a fork" in str(err) else 2
        finally:
            os._exit(code)
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0


async def test_a_store_with_no_server_fails_as_an_outage():
    store = RedisStreamStore(f"redis://127.0.0.1:{free_port()}")
    with pytest.raises(StreamError) as raised:
        await store.create_stream(
            CreateStreamRequest(stream_id="s"), request_id="", context=CONTEXT
        )
    assert (
        raised.value.reason == StreamErrorReason.STREAM_ERROR_REASON_STORE_UNAVAILABLE
    )
    assert not raised.value.non_retryable


def openssl(directory: Path, *args: str) -> None:
    subprocess.run(["openssl", *args], cwd=directory, check=True, capture_output=True)


async def test_a_tls_server_is_reached(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    # A CA of the test, and a certificate for 127.0.0.1 that it signs. The verifier refuses a
    # CA certificate as the certificate of a server.
    new_key = ("-newkey", "rsa:2048", "-nodes")
    ca = ("-keyout", "ca.key", "-out", "ca.pem")
    openssl(tmp_path, "req", "-x509", *new_key, "-days", "1", "-subj", "/CN=test", *ca)
    server_key = ("-keyout", "server.key", "-out", "server.csr")
    openssl(tmp_path, "req", *new_key, "-subj", "/CN=127.0.0.1", *server_key)
    extensions = "subjectAltName=IP:127.0.0.1\nbasicConstraints=CA:FALSE\n"
    (tmp_path / "extensions").write_text(extensions)
    signed = ("-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial")
    signed += ("-extfile", "extensions", "-in", "server.csr", "-out", "server.pem")
    openssl(tmp_path, "x509", "-req", "-days", "1", *signed)
    port = free_port()
    files = {"cert": "server.pem", "key": "server.key", "ca-cert": "ca.pem"}
    tls = [arg for name, file in files.items() for arg in (f"--tls-{name}-file", file)]
    tls += ["--tls-auth-clients", "no", "--tls-port", str(port), "--port", "0"]
    server = Redis(*tls, port=port, directory=tmp_path)
    try:
        # The Redis client verifies the server against the system's root certificates, and
        # this variable replaces them.
        monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "ca.pem"))
        # A wheel with no TLS provider fails here, at the first TLS connection of the process.
        store = RedisStreamStore(f"rediss://127.0.0.1:{port}")
        created = await store.create_stream(
            CreateStreamRequest(stream_id="s"), request_id="", context=CONTEXT
        )
        assert created == CreateStreamResponse(created=True)
    finally:
        server.stop()


async def test_the_count_of_buckets_reaches_the_store(redis: Redis):
    prefix = f"test-{uuid.uuid4()}"
    store = RedisStreamStore(redis.url, key_prefix=prefix, buckets=1)
    await store.create_stream(
        CreateStreamRequest(stream_id="s"), request_id="", context=CONTEXT
    )
    # Redis must have the count of the Store. With one bucket, every Stream is in bucket 0.
    assert redis.command("GET", f"{prefix}:{{{prefix}/buckets}}") == "$1\r\n1\r\n"
    meta = f"{prefix}:{{{prefix}/0}}:s:meta"
    assert redis.command("HGET", meta, "v") == "$1\r\n1\r\n"


@pytest.mark.parametrize(
    "options, named",
    [
        ({"key_prefix": ""}, "key_prefix"),
        ({"buckets": 0}, "buckets"),
        ({"retention": timedelta(0)}, "retention"),
        ({"resend_window": 0}, "resend_window"),
        ({"response_timeout": timedelta(0)}, "response_timeout"),
        ({"wait_replicas": 0}, "wait"),
        ({"wait_replicas": 1, "wait_timeout": timedelta(0)}, "timeout of wait"),
        ({"wait_timeout": timedelta(seconds=1)}, "wait_replicas"),
        ({"max_blocking_connections": 0}, "max_blocking_connections"),
    ],
)
def test_each_option_reaches_the_crate(options: dict[str, Any], named: str):
    # A zero is refused and never read as "use the default", and the error has the option.
    with pytest.raises(ValueError, match=named):
        RedisStreamStore("redis://127.0.0.1:1", **options)


def test_the_urls_fit_the_kind_of_servers():
    with pytest.raises(ValueError, match="cluster=True"):
        RedisStreamStore(["redis://127.0.0.1:1", "redis://127.0.0.1:2"])
    with pytest.raises(ValueError, match="one URL or more"):
        RedisStreamStore([], cluster=True)


async def test_a_large_connection_limit_does_not_panic(redis: Redis):
    store = new_store(redis, max_blocking_connections=sys.maxsize)
    response = await store.create_stream(
        CreateStreamRequest(stream_id="large-limit"),
        request_id="create",
        context=CONTEXT,
    )
    assert response.created
