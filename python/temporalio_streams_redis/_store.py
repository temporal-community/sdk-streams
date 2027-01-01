from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from types import CoroutineType
from typing import Any

import temporalio.streams
from temporalio.api.streamservice.v1 import (
    AppendRecordsRequest,
    AppendRecordsResponse,
    CreateStreamRequest,
    CreateStreamResponse,
    DescribeStreamRequest,
    DescribeStreamResponse,
    ReadRecordsRequest,
    ReadRecordsResponse,
)

from temporalio_streams_redis._native import RedisStore


class RedisStreamStore(temporalio.streams.StreamStore):
    """A Stream Store that keeps its Streams in Redis 7.0 or later.

    The Store connects at its first call. Shared Rust validation gives client,
    Activity and Workflow calls the same request and response checks.

    A failed call raises :py:class:`temporalio.streams.StreamError`. A failure
    of Redis or of the Store's setup, such as a wrong password, has the reason
    ``STREAM_ERROR_REASON_STORE_UNAVAILABLE``. An append stays pending instead,
    while the Store retries it with the same request key.

    A Redis key has no Temporal namespace, so a Stream id is unique in one Redis
    and key prefix. Give each namespace its own ``key_prefix`` to keep their
    Streams apart.

    Redis gets no ``rpc_metadata``, so the Store ignores the call context.

    The Store can't be used in a child process of a fork.

    .. warning::
        This API is experimental and subject to change.
    """

    def __init__(
        self,
        url: str | Sequence[str],
        *,
        cluster: bool = False,
        key_prefix: str | None = None,
        buckets: int | None = None,
        retention: timedelta | None = None,
        fence: bool = False,
        resend_window: int | None = None,
        response_timeout: timedelta | None = None,
        wait_replicas: int | None = None,
        wait_timeout: timedelta | None = None,
        max_blocking_connections: int | None = None,
        name: str = "redis",
    ) -> None:
        """Create a Redis Store.

        ``None`` uses the default. Counts and durations must be positive.
        ``retention`` and ``wait_timeout`` must be at least 1 ms. With
        ``wait_replicas``, ``response_timeout`` must exceed ``wait_timeout`` by more
        than 100 ms. A ``wait_timeout`` without ``wait_replicas`` raises
        ``ValueError``.

        Args:
            url: A ``redis://`` or ``rediss://`` URL, or the URLs of some nodes of
                a Redis Cluster. The credentials and TLS come from the URL, and
                every node of a cluster gets those of the first URL.
            cluster: Whether the URLs are nodes of a Redis Cluster.
            key_prefix: The prefix of every key, ``temporal-streams`` by default.
                It has only letters, digits and the characters ``-._~:``.
            buckets: Number of buckets per key prefix, from 1 to 1024. Defaults to
                64. Each bucket has a distinct Redis Cluster hash tag, so more
                buckets can spread the Streams over more shards. Every Store of a
                key prefix needs the same count. The first create or append records
                it in Redis, and it can't change after that. A Store with a
                different count retries its appends, and its creates, reads and
                describes raise ``STREAM_ERROR_REASON_STORE_UNAVAILABLE``.
            retention: How long a Stream stays after its create or the last
                append that wrote a batch, 7 days by default. The Stream then
                expires. A Stream keeps the retention of the Store that created it.
                Set it to cover the time from the last append until the last read of
                a client or an Activity.
            fence: Whether the Store refuses a write from an earlier attempt of a
                Producer, with ``STREAM_ERROR_REASON_FENCED``, once a later
                attempt writes to the Stream. An append with a request id that is
                still in the ``resend_window`` returns its original offset, even
                after a newer attempt writes. Use the same setting for all Stores
                that write to a Stream, to avoid duplicate Records from older
                Workflow Task attempts.
            resend_window: How many recent batches of each Stream this Store
                remembers by request id, 16 by default. Until the Stream expires, an
                append with a remembered request id returns the original offset and
                adds no Records. A request to Redis has at most this many appends.

                Redis keeps the request ids for 24 hours after the last batch that
                this Store wrote to the Stream, or for the Stream's ``retention``
                after it if that is longer. If this Store can't reach Redis for
                longer than that, while another Store keeps the Stream from
                expiring, its retry of a client or Activity append can duplicate the
                Records.
            response_timeout: How long to wait for each Redis response, 5 seconds
                by default. An append can take longer, since the Store retries it.
            wait_replicas: The number of replicas that must have a write before
                its call succeeds, with the Redis command ``WAIT``. By default a
                write waits for none, and a failover can lose it.
            wait_timeout: How long a write waits for those replicas, 1 second by
                default. ``response_timeout`` must be more than 100 ms above it,
                since Redis ends a wait at its next timer tick, up to 100 ms late.
            max_blocking_connections: Maximum number of calls that block on Redis
                at a time, each on its own connection, 256 by default. It holds
                for the reads of one Redis node that wait for a Record, and again
                for the writes that wait for their replicas. Values above Tokio's
                permit limit use that limit.
            name: The name that a ``StreamConfig`` registers the Store under.
        """
        self._name = name
        self._store = RedisStore(
            {
                "urls": [url] if isinstance(url, str) else list(url),
                "cluster": cluster,
                "key_prefix": key_prefix,
                "buckets": buckets,
                "retention": retention,
                "fence": fence,
                "resend_window": resend_window,
                "response_timeout": response_timeout,
                "wait_replicas": wait_replicas,
                "wait_timeout": wait_timeout,
                "max_blocking_connections": max_blocking_connections,
            }
        )

    def name(self) -> str:
        """Return the name that a ``StreamConfig`` registers this Store under."""
        return self._name

    async def create_stream(
        self,
        request: CreateStreamRequest,
        *,
        request_id: str,
        context: temporalio.streams.StreamStoreCallContext,
    ) -> CreateStreamResponse:
        """See base class."""
        response = await self._store.create_stream(
            request.SerializeToString(), request_id
        )
        return CreateStreamResponse.FromString(response)

    def append_records(
        self,
        request: AppendRecordsRequest,
        *,
        request_id: str,
        context: temporalio.streams.StreamStoreCallContext,
    ) -> CoroutineType[Any, Any, AppendRecordsResponse]:
        """Queue an append and return a coroutine for its result.

        The Store writes the appends to a Stream in call order, even if you await
        the coroutines in a different order.

        If you cancel a coroutine that has started, the Store stops retrying its
        append. Redis can still finish a request in progress. Cancellations reach
        the Store in the order that you make them. If a coroutine is closed or
        cancelled before it starts, its append is still written.
        """
        response = self._store.append_records(request.SerializeToString(), request_id)

        async def appended() -> AppendRecordsResponse:
            return AppendRecordsResponse.FromString(await response)

        return appended()

    async def read_records(
        self,
        request: ReadRecordsRequest,
        *,
        context: temporalio.streams.StreamStoreCallContext,
    ) -> ReadRecordsResponse:
        """See base class."""
        response = await self._store.read_records(request.SerializeToString())
        return ReadRecordsResponse.FromString(response)

    async def describe_stream(
        self,
        request: DescribeStreamRequest,
        *,
        context: temporalio.streams.StreamStoreCallContext,
    ) -> DescribeStreamResponse:
        """See base class."""
        response = await self._store.describe_stream(request.SerializeToString())
        return DescribeStreamResponse.FromString(response)
