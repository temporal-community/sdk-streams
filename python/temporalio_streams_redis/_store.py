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
    ``STREAM_ERROR_REASON_STORE_UNAVAILABLE``. An append waits through such a
    failure instead, since the Store sends it again with the same request key.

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
        ``retention`` and ``wait_timeout`` must be at least 1 ms, and
        ``wait_timeout`` must be more than 100 ms below ``response_timeout``.

        Args:
            url: A ``redis://`` or ``rediss://`` URL, or the URLs of some nodes of
                a Redis Cluster. The credentials and TLS come from the URL, and
                every node of a cluster gets those of the first URL.
            cluster: Whether the URLs are nodes of a Redis Cluster.
            key_prefix: The prefix of every key, ``temporal-streams`` by default.
                It has only letters, digits and the characters ``-._~:``.
            buckets: The count of buckets that the Streams are in, from 1 to
                1024, 64 by default. A bucket is one Redis Cluster hash tag, so a
                higher count spreads the Streams over more shards. The count is
                fixed for a key prefix. The first Store that creates or appends
                records it in Redis. A Store with another count fails its creates,
                reads and describes with ``STREAM_ERROR_REASON_STORE_UNAVAILABLE``,
                and its appends wait.
            retention: How long a Stream stays after its create or the last
                append that wrote a batch, 7 days by default. The Stream then
                expires. A Stream keeps the retention of the Store that created it.
                A replay reads the Records again, so set it to cover the time from
                the last append until the History of each Workflow that reads the
                Stream is deleted.
            fence: Whether the Store refuses a write from an earlier attempt of a
                Producer, with ``STREAM_ERROR_REASON_FENCED``, once a later
                attempt of it has written to the Stream. A remembered resend
                still returns its original offset. A Store that fences forgets
                the request ids of the earlier attempts of a Workflow Producer.
            resend_window: The number of batches of each Producer of a Stream
                whose request id the Store remembers, 16 by default. An append of
                the same attempt with a remembered request id writes nothing and
                returns the offset of the first write. The Store also remembers
                every batch of each attempt of a Workflow Producer, or of its latest
                attempt with ``fence``, and each batch of any other Producer for at
                least twice ``response_timeout``.
            response_timeout: How long a call waits for Redis to respond, with all
                its tries, 5 seconds by default.
            wait_replicas: The number of replicas that must have a write before
                its call succeeds, with the Redis command ``WAIT``. By default a
                write waits for none, and a failover can lose it.
            wait_timeout: How long a write waits for those replicas, 1 second by
                default, and more than 100 ms below ``response_timeout``, since
                Redis ends a wait at its next timer tick, up to 100 ms later.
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
        """See base class.

        The Store takes the append at the call, so it writes the appends to a Stream
        in the order of the calls, also of calls that are awaited later. A cancelled
        append is written only when a try that held it ran. A cancel reaches the Store
        once the returned coroutine runs, in the order of the cancels. A coroutine that
        is cancelled or closed before it starts still has its append written.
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
