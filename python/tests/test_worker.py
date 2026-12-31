"""Exercise both Core and client Store paths against one Stream."""

import asyncio
import uuid
from datetime import timedelta

import temporalio.streams.workflow
from conftest import Redis, free_port
from temporalio import activity, workflow
from temporalio.nexus.system.stream_service import (
    ProducerKindWorkflow,
    ProducerKindWorkflowActivity,
    StreamRecord,
    StreamRef,
)
from temporalio.streams import StreamConfig
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from temporalio_streams_redis import RedisStreamStore

RECORDS = 5


@activity.defn
async def append_in_activity(stream_id: str) -> None:
    stream = activity.client().get_stream(StreamRef[str](id=stream_id))
    stream.append("activity 1", "activity 2")
    await stream.flush()


@workflow.defn
class AppendingWorkflow:
    @workflow.run
    async def run(self, stream_id: str) -> None:
        stream = await temporalio.streams.workflow.create_stream(
            id=stream_id, body_type=str
        )
        stream.append("workflow 1")
        await stream.flush()
        await workflow.execute_activity(
            append_in_activity,
            stream_id,
            activity_id="append",
            start_to_close_timeout=timedelta(seconds=30),
        )
        stream.append("workflow 2", "workflow 3")
        await stream.flush()


def writer(record: StreamRecord[str]) -> tuple[str, int]:
    assert record.producer
    kind = record.producer.kind
    if isinstance(kind, ProducerKindWorkflow):
        assert kind.value.attempt
        task = kind.value.workflow_task_id
        return f"{kind.value.run_id} {task}", kind.value.attempt.attempt
    assert isinstance(kind, ProducerKindWorkflowActivity)
    return f"{kind.value.run_id} {kind.value.activity_id}", kind.value.attempt.attempt


async def test_a_workflow_writes_through_core_to_redis(redis: Redis):
    config = StreamConfig(
        [RedisStreamStore(redis.url, key_prefix=f"test-{uuid.uuid4()}")]
    )
    async with await WorkflowEnvironment.start_local(
        port=free_port(), stream_config=config
    ) as env:
        async with Worker(
            env.client,
            task_queue="streams",
            workflows=[AppendingWorkflow],
            activities=[append_in_activity],
        ):
            # A lost Record would leave the reads of the test waiting for it.
            handle = await env.client.start_workflow(
                AppendingWorkflow.run,
                "events",
                id="wf",
                task_queue="streams",
                execution_timeout=timedelta(seconds=60),
            )
            await handle.result()

        stream = env.client.get_stream(StreamRef[str](id="events"))
        records: list[StreamRecord[str]] = []
        async with asyncio.timeout(30):
            async for record in stream.read():
                records.append(record)
                if len(records) >= RECORDS:
                    break
        # The loop stops at `RECORDS`, so check that the Stream has no Record after them.
        assert records[-1].offset == (await stream.describe()).last_offset
        # Workflow code cannot select its attempt, so Core must attach it.
        run = handle.result_run_id
        # Each Workflow Task that writes is a separate Producer. The first task has
        # the id 0. A later task has the started event id of the last completed task.
        # The first task started at event 3.
        by_first_task, by_later_task = (f"{run} 0", 1), (f"{run} 3", 1)
        by_activity = (f"{run} append", 1)
        assert [(record.body, writer(record)) for record in records] == [
            ("workflow 1", by_first_task),
            ("activity 1", by_activity),
            ("activity 2", by_activity),
            ("workflow 2", by_later_task),
            ("workflow 3", by_later_task),
        ]

        # Replay uses flush results from History and should succeed with an empty Store.
        history = await handle.fetch_history()
        empty = RedisStreamStore(redis.url, key_prefix=f"test-{uuid.uuid4()}")
        for replay_config in (config, StreamConfig([empty])):
            await Replayer(
                workflows=[AppendingWorkflow], stream_config=replay_config
            ).replay_workflow(history)
