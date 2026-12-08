//! The keys that the scripts compare as opaque bytes: the key of a Producer, which is its hash
//! field, the key of its attempt, which orders its attempts, and the key of a request. Redis
//! keeps these bytes, so their layouts must never change.

use crate::{
    error::{RedisStoreError, RedisStoreResult},
    proto::{
        ClientProducer, LocalActivityProducer, Producer, StandaloneActivityProducer,
        WorkflowActivityProducer, WorkflowProducer, WorkflowTaskAttempt, producer::Kind,
    },
};
use sha2::{Digest, Sha256};

const ATTEMPT_KEY_LEN: usize = 28;
const REQUEST_KEY_LEN: usize = 16;

// `attempt_key` compares the seconds of a time before its nanos, which is the order of the times
// only when the nanos are less than one second.
const MAX_NANOS: i32 = 999_999_999;

pub(crate) type AttemptKey = [u8; ATTEMPT_KEY_LEN];
pub(crate) type RequestKey = [u8; REQUEST_KEY_LEN];

// Attempts of one Producer must share its hash field.
pub(crate) fn producer_keys(kind: &Kind) -> (Vec<u8>, AttemptKey) {
    (producer_key(kind), attempt_key(kind))
}

// Fixed-size keys bound resend state. Random keys disable deduplication between calls
// without a request id while preserving protection for a transport retry of one call.
pub(crate) fn request_key(scope: &[u8], request_id: &str) -> RequestKey {
    if request_id.is_empty() {
        return rand::random();
    }
    let digest = Sha256::new()
        .chain_update(scope)
        .chain_update(request_id)
        .finalize();
    let mut key = [0; REQUEST_KEY_LEN];
    key.copy_from_slice(&digest[..REQUEST_KEY_LEN]);
    key
}

/// Encodes the kind of a Producer and the ids of that kind, so that two Producers are the same
/// exactly when their keys are equal. The attempt isn't part of the key.
///
/// The key has these fields:
///
/// 1. The proto field number of the kind in [`Producer`] (1 byte)
/// 2. Each id of the kind, in the order of its proto fields. An id has two parts:
///    - its length in bytes, as a big-endian number (4 bytes)
///    - its bytes, which are UTF-8 for a text id, and big-endian for a number id (8 bytes)
///
/// A Workflow Activity's scheduled event id is omitted when unavailable (zero). A Workflow's
/// task id is always present, since zero identifies the first task.
fn producer_key(kind: &Kind) -> Vec<u8> {
    let (number, ids) = kind_ids(kind);
    let mut key = vec![number];
    let mut push = |bytes: &[u8]| {
        // A protobuf message has less than 2 GiB, so the length of an id fits.
        let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        key.extend(len.to_be_bytes());
        key.extend(bytes);
    };
    for (_, id) in ids {
        match id {
            Id::Text(text) => push(text.as_bytes()),
            Id::Number(number) => push(&number.to_be_bytes()),
        }
    }
    key
}

enum Id<'a> {
    Text(&'a str),
    Number(i64),
}

/// Returns the proto field number of `kind` in [`Producer`], and its ids, each with the words
/// that an error about it uses.
///
/// - A Workflow has a namespace, a Workflow id, a run id and a Workflow Task id.
/// - A Local Activity has a namespace, a Workflow id, a run id, its original Activity id and the
///   seq of its first schedule.
/// - An Activity that a Workflow scheduled has a namespace, a Workflow id, a run id, an Activity
///   id, and the id of its scheduled event as a number id.
/// - A Standalone Activity has a namespace, an Activity id and a run id.
/// - A client has a namespace and an id.
fn kind_ids(kind: &Kind) -> (u8, Vec<(&'static str, Id<'_>)>) {
    let (namespace_id, workflow, run, activity) =
        ("namespace", "Workflow id", "run id", "Activity id");
    // Each pattern has every field of its kind, so that a new id doesn't compile until it has its
    // place here.
    match kind {
        Kind::Workflow(WorkflowProducer {
            namespace,
            workflow_id,
            run_id,
            workflow_task_id,
            attempt: _,
        }) => (
            1,
            vec![
                (namespace_id, Id::Text(namespace)),
                (workflow, Id::Text(workflow_id)),
                (run, Id::Text(run_id)),
                ("Workflow Task id", Id::Number(*workflow_task_id)),
            ],
        ),
        Kind::LocalActivity(LocalActivityProducer {
            namespace,
            workflow_id,
            run_id,
            seq,
            activity_id,
            attempt: _,
        }) => (
            2,
            vec![
                (namespace_id, Id::Text(namespace)),
                (workflow, Id::Text(workflow_id)),
                (run, Id::Text(run_id)),
                (activity, Id::Text(activity_id)),
                ("Local Activity seq", Id::Number(i64::from(*seq))),
            ],
        ),
        Kind::WorkflowActivity(WorkflowActivityProducer {
            namespace,
            workflow_id,
            run_id,
            activity_id,
            scheduled_event_id,
            attempt: _,
        }) => {
            let mut ids = vec![
                (namespace_id, Id::Text(namespace)),
                (workflow, Id::Text(workflow_id)),
                (run, Id::Text(run_id)),
                (activity, Id::Text(activity_id)),
            ];
            if *scheduled_event_id != 0 {
                ids.push(("scheduled event id", Id::Number(*scheduled_event_id)));
            }
            (3, ids)
        }
        Kind::StandaloneActivity(StandaloneActivityProducer {
            namespace,
            activity_id,
            run_id,
            attempt: _,
        }) => (
            4,
            vec![
                (namespace_id, Id::Text(namespace)),
                (activity, Id::Text(activity_id)),
                (run, Id::Text(run_id)),
            ],
        ),
        Kind::Client(ClientProducer { namespace, id }) => (
            5,
            vec![
                (namespace_id, Id::Text(namespace)),
                ("client id", Id::Text(id)),
            ],
        ),
    }
}

/// Encodes the attempt of a Producer as a fixed-size key. For two attempts of the same Producer,
/// the byte order of the keys is the order of the attempts. That holds when the nanos of each time
/// are from 0 to 999,999,999 and the time is at or after the Unix epoch, as
/// [`validate_producer`] requires.
///
/// The layout of the key depends on the kind of the Producer. A Producer has one kind, so all its
/// keys have one layout, and two layouts never meet in a comparison. The fields are big-endian, in
/// the order they're compared, and a field that doesn't apply, or that is negative, is zero.
///
/// For a Workflow, the task is the Workflow Task that made the write, and for a Local Activity,
/// it's the Workflow Task that dispatched it:
///
/// 1. The started event id of the task (8 bytes)
/// 2. The attempt number of the task (4 bytes)
/// 3. The seconds of the task's started time (8 bytes)
/// 4. The nanos of the task's started time (4 bytes)
/// 5. The attempt number of the Local Activity, which is zero for a Workflow (4 bytes)
///
/// For an Activity that a Workflow scheduled, and for a Standalone Activity:
///
/// 1. The seconds of the attempt's scheduled time (8 bytes)
/// 2. The nanos of the attempt's scheduled time (4 bytes)
/// 3. The attempt number (4 bytes)
/// 4. Zeros (12 bytes)
///
/// A client's key is all zeros.
///
/// An Activity's attempts are ordered by the server's clock first. If that clock steps back
/// between two attempts, the later one gets the lower key, and a Store that fences refuses it.
fn attempt_key(kind: &Kind) -> AttemptKey {
    let mut key = [0; ATTEMPT_KEY_LEN];
    let (task, local_attempt) = match kind {
        Kind::Workflow(workflow) => (workflow.attempt.unwrap_or_default(), 0),
        Kind::LocalActivity(local) => {
            let attempt = local.attempt.unwrap_or_default();
            (attempt.task.unwrap_or_default(), attempt.attempt)
        }
        Kind::WorkflowActivity(WorkflowActivityProducer { attempt, .. })
        | Kind::StandaloneActivity(StandaloneActivityProducer { attempt, .. }) => {
            let attempt = attempt.unwrap_or_default();
            let scheduled = attempt.attempt_scheduled_time.unwrap_or_default();
            key[..8].copy_from_slice(&be64(scheduled.seconds));
            key[8..12].copy_from_slice(&be32(scheduled.nanos));
            key[12..16].copy_from_slice(&be32(attempt.attempt));
            return key;
        }
        Kind::Client(_) => return key,
    };
    let started = task.started_time.unwrap_or_default();
    key[..8].copy_from_slice(&be64(task.started_event_id));
    key[8..12].copy_from_slice(&be32(task.attempt));
    key[12..20].copy_from_slice(&be64(started.seconds));
    key[20..24].copy_from_slice(&be32(started.nanos));
    key[24..].copy_from_slice(&be32(local_attempt));
    key
}

// The big-endian bytes of a negative number sort above every real value, so clamp it to zero.
fn be64(value: i64) -> [u8; 8] {
    value.max(0).to_be_bytes()
}

fn be32(value: i32) -> [u8; 4] {
    value.max(0).to_be_bytes()
}

/// Checks that the Producer of a write has every id and the attempt of its kind, and returns
/// its kind. Complete identities keep separate writers from sharing retry state. The started time
/// of a Workflow Task is optional because some servers omit it.
pub(crate) fn validate_producer(producer: &Producer) -> RedisStoreResult<&Kind> {
    let kind = producer.kind.as_ref().ok_or_else(|| missing("kind"))?;
    for (name, id) in kind_ids(kind).1 {
        match id {
            Id::Text("") => return Err(missing(name)),
            Id::Number(number) if number < 0 => {
                return Err(RedisStoreError::invalid(format!(
                    "The {name} is {number}, and it must be 0 or more"
                )));
            }
            _ => {}
        }
    }
    match kind {
        Kind::Workflow(workflow) => {
            let task = workflow.attempt.as_ref();
            validate_task(task.ok_or_else(|| missing("Workflow Task attempt"))?)?;
        }
        Kind::LocalActivity(local) => {
            let attempt = local.attempt.as_ref().ok_or_else(|| missing("attempt"))?;
            let task = attempt.task.as_ref();
            validate_task(task.ok_or_else(|| missing("Workflow Task that dispatched it"))?)?;
            at_least_one(attempt.attempt, "Local Activity")?;
        }
        Kind::WorkflowActivity(WorkflowActivityProducer { attempt, .. })
        | Kind::StandaloneActivity(StandaloneActivityProducer { attempt, .. }) => {
            let attempt = attempt.as_ref().ok_or_else(|| missing("attempt"))?;
            let scheduled = attempt.attempt_scheduled_time.as_ref();
            let scheduled = scheduled.ok_or_else(|| missing("attempt scheduled time"))?;
            validate_time(scheduled.seconds, scheduled.nanos, "attempt scheduled time")?;
            at_least_one(attempt.attempt, "Activity")?;
        }
        Kind::Client(_) => {}
    }
    Ok(kind)
}

fn missing(field: &str) -> RedisStoreError {
    RedisStoreError::invalid(format!("The Producer has no {field}"))
}

fn at_least_one(attempt_number: i32, of: &str) -> RedisStoreResult<()> {
    if attempt_number < 1 {
        return Err(RedisStoreError::invalid(format!(
            "The {of} attempt number is {attempt_number}, and it must be 1 or more"
        )));
    }
    Ok(())
}

fn validate_task(task: &WorkflowTaskAttempt) -> RedisStoreResult<()> {
    // Tasks are ordered by their started event id first, so an attempt without one would sort
    // below every real task.
    if task.started_event_id <= 0 {
        return Err(RedisStoreError::invalid(
            "The Workflow Task attempt has no started event id",
        ));
    }
    if let Some(started) = &task.started_time {
        validate_time(
            started.seconds,
            started.nanos,
            "started time of the Workflow Task",
        )?;
    }
    at_least_one(task.attempt, "Workflow Task")
}

fn validate_time(seconds: i64, nanos: i32, time: &str) -> RedisStoreResult<()> {
    // Attempt keys encode negative seconds as zero, which would misorder writes.
    if seconds < 0 {
        return Err(RedisStoreError::invalid(format!(
            "The {time} is before the Unix epoch"
        )));
    }
    if !(0..=MAX_NANOS).contains(&nanos) {
        return Err(RedisStoreError::invalid(format!(
            "The {time} has {nanos} nanos, and it must have 0 to {MAX_NANOS}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{ActivityAttempt, LocalActivityAttempt};
    use prost::Message;
    use prost_types::Timestamp;

    fn task(started_event_id: i64, attempt: i32, seconds: i64) -> WorkflowTaskAttempt {
        WorkflowTaskAttempt {
            started_event_id,
            attempt,
            started_time: Some(Timestamp { seconds, nanos: 0 }),
        }
    }

    /// Sets the text ids of `producer` to a namespace, a Workflow id, a run id, and an Activity
    /// id or the id of a client. A kind takes the ids that it has.
    fn set_ids(producer: &mut Producer, ids: [&str; 4]) {
        let [namespace, workflow_id, run_id, other] = ids.map(str::to_string);
        match producer.kind.as_mut().unwrap() {
            Kind::Workflow(of) => {
                (of.namespace, of.workflow_id, of.run_id) = (namespace, workflow_id, run_id);
            }
            Kind::LocalActivity(of) => {
                (of.namespace, of.workflow_id, of.run_id) = (namespace, workflow_id, run_id);
                of.activity_id = other;
            }
            Kind::WorkflowActivity(of) => {
                (of.namespace, of.workflow_id, of.run_id) = (namespace, workflow_id, run_id);
                of.activity_id = other;
            }
            Kind::StandaloneActivity(of) => {
                (of.namespace, of.activity_id, of.run_id) = (namespace, other, run_id);
            }
            Kind::Client(of) => (of.namespace, of.id) = (namespace, other),
        }
    }

    /// Returns a Producer of `kind` with each of its text ids set.
    fn producer(kind: Kind) -> Producer {
        let mut producer = Producer { kind: Some(kind) };
        set_ids(&mut producer, ["n", "w", "r", "a"]);
        producer
    }

    fn workflow(workflow_task_id: i64, attempt: Option<WorkflowTaskAttempt>) -> Producer {
        producer(Kind::Workflow(WorkflowProducer {
            workflow_task_id,
            attempt,
            ..Default::default()
        }))
    }

    fn local_activity(seq: u32, task: WorkflowTaskAttempt, attempt_number: i32) -> Producer {
        producer(Kind::LocalActivity(LocalActivityProducer {
            seq,
            attempt: Some(LocalActivityAttempt {
                task: Some(task),
                attempt: attempt_number,
            }),
            ..Default::default()
        }))
    }

    fn activity_attempt(seconds: i64, nanos: i32, attempt_number: i32) -> Option<ActivityAttempt> {
        Some(ActivityAttempt {
            attempt_scheduled_time: Some(Timestamp { seconds, nanos }),
            attempt: attempt_number,
        })
    }

    fn activity(seconds: i64, nanos: i32, attempt_number: i32) -> Producer {
        producer(Kind::WorkflowActivity(WorkflowActivityProducer {
            attempt: activity_attempt(seconds, nanos, attempt_number),
            ..Default::default()
        }))
    }

    /// Returns `producer`, which is a Producer of a Workflow's Activity, with the given scheduled
    /// event id.
    fn with_scheduled_event_id(mut producer: Producer, id: i64) -> Producer {
        match producer.kind.as_mut() {
            Some(Kind::WorkflowActivity(of)) => of.scheduled_event_id = id,
            kind => panic!("{kind:?} isn't a Workflow's Activity"),
        }
        producer
    }

    fn standalone_activity(seconds: i64, nanos: i32, attempt_number: i32) -> Producer {
        producer(Kind::StandaloneActivity(StandaloneActivityProducer {
            attempt: activity_attempt(seconds, nanos, attempt_number),
            ..Default::default()
        }))
    }

    fn client() -> Producer {
        producer(Kind::Client(ClientProducer::default()))
    }

    fn key(producer: &Producer) -> AttemptKey {
        attempt_key(producer.kind.as_ref().unwrap())
    }

    fn producer_key_of(producer: &Producer) -> Vec<u8> {
        producer_key(producer.kind.as_ref().unwrap())
    }

    fn checked(producer: &Producer) -> Result<(), String> {
        validate_producer(producer)
            .map(drop)
            .map_err(|error| error.to_string())
    }

    /// The parts of an attempt, in the order that the attempts of a Producer compare:
    ///
    /// 1. The started event id of the Workflow Task
    /// 2. The attempt number of that Workflow Task
    /// 3. The started time of that task, in nanoseconds since 1970
    /// 4. The scheduled time of the Activity attempt, in nanoseconds since 1970
    /// 5. The attempt number of the Activity or the Local Activity
    type Order = (i64, i32, i128, i128, i32);

    #[test]
    fn for_the_attempts_that_a_write_takes_the_order_of_two_keys_is_their_order() {
        let mut workflows: Vec<(Order, Producer)> = vec![];
        let mut locals = vec![];
        let mut activities = vec![];
        let mut standalones = vec![];
        // Each grid has 1 and 256, which sort the other way round as little-endian bytes. It also
        // has values that a write can't have, such as nanos of one second or more.
        let attempts = [-1, 1, 256, i32::MAX];
        for seconds in [-1, 0, 1, 256, i64::MAX] {
            for nanos in [-1, 0, 1, 256, 999_999_999, 1_000_000_000, i32::MAX] {
                let at = i128::from(seconds) * 1_000_000_000 + i128::from(nanos);
                for attempt in attempts {
                    let scheduled = (0, 0, 0, at, attempt);
                    activities.push((scheduled, activity(seconds, nanos, attempt)));
                    standalones.push((scheduled, standalone_activity(seconds, nanos, attempt)));
                    for started_event_id in [0, 1, 256, i64::MAX] {
                        let task = WorkflowTaskAttempt {
                            started_event_id,
                            attempt,
                            started_time: Some(Timestamp { seconds, nanos }),
                        };
                        let started = (started_event_id, attempt, at, 0, 0);
                        workflows.push((started, workflow(0, Some(task))));
                        for local in attempts {
                            let order = (started_event_id, attempt, at, 0, local);
                            locals.push((order, local_activity(0, task, local)));
                        }
                    }
                }
            }
        }
        for attempts in [workflows, locals, activities, standalones] {
            let mut taken: Vec<_> = attempts
                .iter()
                .filter(|(_, producer)| validate_producer(producer).is_ok())
                .map(|(order, producer)| (*order, key(producer)))
                .collect();
            taken.sort_unstable_by_key(|(order, _)| *order);
            for ((order, key), (next_order, next_key)) in taken.iter().zip(taken.iter().skip(1)) {
                assert_eq!(
                    key.cmp(next_key),
                    order.cmp(next_order),
                    "{order:?} and {next_order:?}"
                );
            }
        }
    }

    #[test]
    fn two_producers_have_one_key_exactly_when_their_kind_and_ids_are_equal() {
        // Two ids of `a` and `aa` in either order have the same bytes when joined.
        let texts = ["", "a", "aa"];
        let mut producers = vec![];
        for attempt in [1, 2] {
            // The proto field number of each kind, and its text ids in the order of their proto
            // fields, as places in the ids of `set_ids`.
            let kinds: [(u8, &[usize], Producer); 5] = [
                (1, &[0, 1, 2], workflow(0, Some(task(3, attempt, 0)))),
                (2, &[0, 1, 2, 3], local_activity(0, task(3, 1, 0), attempt)),
                (3, &[0, 1, 2, 3], activity(0, 0, attempt)),
                (4, &[0, 3, 2], standalone_activity(0, 0, attempt)),
                (5, &[0, 3], client()),
            ];
            for (number, order, mut producer) in kinds {
                let event_ids: &[i64] = if matches!(number, 1..=3) {
                    &[0, 1, -1]
                } else {
                    &[0]
                };
                for at in 0..81 {
                    let ids = [at, at / 3, at / 9, at / 27].map(|place| texts[place % 3]);
                    set_ids(&mut producer, ids);
                    let same: Vec<&str> = order.iter().map(|at| ids[*at]).collect();
                    for event_id in event_ids {
                        if let Some(Kind::Workflow(w)) = producer.kind.as_mut() {
                            w.workflow_task_id = *event_id;
                        } else if let Some(Kind::LocalActivity(a)) = producer.kind.as_mut() {
                            a.seq = u32::try_from(*event_id + 1).unwrap();
                        } else if number == 3 {
                            producer = with_scheduled_event_id(producer, *event_id);
                        }
                        let key = producer_key_of(&producer);
                        producers.push(((number, same.clone(), *event_id), key));
                    }
                }
            }
        }
        for (same, key) in &producers {
            for (other_same, other_key) in &producers {
                assert_eq!(
                    key == other_key,
                    same == other_same,
                    "{same:?} and {other_same:?}"
                );
            }
        }
    }

    /// Deployed Stores already keep these bytes.
    #[test]
    fn what_redis_keeps_never_changes() {
        let task = WorkflowTaskAttempt {
            started_event_id: 8,
            attempt: 2,
            started_time: Some(Timestamp {
                seconds: 1_760_000_000,
                nanos: 5,
            }),
        };
        let hex =
            |bytes: &[u8]| -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() };
        // The ids `n`, `w`, `r` and `a` of the test Producers, and the number id 5, each after its
        // length.
        let (n, w, r, a) = ("000000016e", "0000000177", "0000000172", "0000000161");
        let e = "000000080000000000000005";
        let activity_attempt = "0000000068e778013b9ac9ff00000002000000000000000000000000";
        let zero = "0".repeat(56);
        let keys = [
            (
                workflow(0, Some(task)),
                format!("01{n}{w}{r}000000080000000000000000"),
                "0000000000000008000000020000000068e778000000000500000000",
            ),
            (
                workflow(5, Some(task)),
                format!("01{n}{w}{r}{e}"),
                "0000000000000008000000020000000068e778000000000500000000",
            ),
            (
                local_activity(5, WorkflowTaskAttempt { attempt: 1, ..task }, 3),
                format!("02{n}{w}{r}{a}{e}"),
                "0000000000000008000000010000000068e778000000000500000003",
            ),
            (
                activity(1_760_000_001, 999_999_999, 2),
                format!("03{n}{w}{r}{a}"),
                activity_attempt,
            ),
            (
                with_scheduled_event_id(activity(1_760_000_001, 999_999_999, 2), 5),
                format!("03{n}{w}{r}{a}{e}"),
                activity_attempt,
            ),
            (
                standalone_activity(1_760_000_001, 999_999_999, 2),
                format!("04{n}{a}{r}"),
                activity_attempt,
            ),
            (client(), format!("05{n}{a}"), zero.as_str()),
        ];
        for (producer, of_producer, of_attempt) in keys {
            let producer_key = producer_key_of(&producer);
            assert_eq!(hex(&producer_key), of_producer, "{producer:?}");
            assert_eq!(hex(&key(&producer)), of_attempt, "{producer:?}");
            // The tag of the kind's field is the first byte of the encoded Producer.
            assert_eq!(
                producer_key[0],
                producer.encode_to_vec()[0] >> 3,
                "{producer:?}"
            );
        }
        // The length of an id counts its bytes as UTF-8, and `é` has two.
        let mut non_ascii = client();
        set_ids(&mut non_ascii, ["n", "", "", "é"]);
        assert_eq!(
            hex(&producer_key_of(&non_ascii)),
            format!("05{n}00000002c3a9")
        );
    }

    #[test]
    fn the_producer_of_a_write_needs_the_ids_and_the_attempt_of_its_kind() {
        let ids = ["n", "w", "r", "a"];
        // Each id of a kind, as its place in `ids` and the words of its error.
        let workflow_run = [(0, "namespace"), (1, "Workflow id"), (2, "run id")];
        let of_activity = [workflow_run.as_slice(), &[(3, "Activity id")]].concat();
        let kinds: [(Producer, &[(usize, &str)]); 6] = [
            (workflow(0, Some(task(3, 1, 0))), &workflow_run),
            (local_activity(0, task(3, 1, 0), 1), &of_activity),
            (activity(0, 0, 1), &of_activity),
            (with_scheduled_event_id(activity(0, 0, 1), 5), &of_activity),
            (
                standalone_activity(0, 0, 1),
                &[(0, "namespace"), (3, "Activity id"), (2, "run id")],
            ),
            (client(), &[(0, "namespace"), (3, "client id")]),
        ];
        for (producer, needed) in kinds {
            assert_eq!(validate_producer(&producer).ok(), producer.kind.as_ref());
            for (at, id) in needed {
                let mut ids = ids;
                ids[*at] = "";
                let mut without = producer.clone();
                set_ids(&mut without, ids);
                let error = format!("The Producer has no {id}");
                assert_eq!(checked(&without), Err(error));
            }
        }

        let no_time = |started_event_id, attempt| {
            Some(WorkflowTaskAttempt {
                started_event_id,
                attempt,
                started_time: None,
            })
        };
        let local = |attempt| {
            producer(Kind::LocalActivity(LocalActivityProducer {
                attempt,
                ..Default::default()
            }))
        };
        let dispatched = |task, attempt| Some(LocalActivityAttempt { task, attempt });
        let standalone = |attempt| {
            producer(Kind::StandaloneActivity(StandaloneActivityProducer {
                attempt,
                ..Default::default()
            }))
        };
        let scheduled = |attempt_scheduled_time, attempt| {
            Some(ActivityAttempt {
                attempt_scheduled_time,
                attempt,
            })
        };
        let time = Some(Timestamp::default());
        let nanos = |nanos| Some(Timestamp { seconds: 1, nanos });
        let task_at = |started_time| {
            Some(WorkflowTaskAttempt {
                started_event_id: 3,
                attempt: 1,
                started_time,
            })
        };
        // The started time of a Workflow Task is optional.
        for producer in [
            workflow(0, no_time(3, 1)),
            local(dispatched(no_time(3, 1), 1)),
        ] {
            assert_eq!(checked(&producer), Ok(()));
        }
        let started_event_id = "The Workflow Task attempt has no started event id";
        let cases = [
            (
                standalone_activity(-1, 0, 1),
                "The attempt scheduled time is before the Unix epoch",
            ),
            (
                workflow(0, Some(task(1, 1, -1))),
                "The started time of the Workflow Task is before the Unix epoch",
            ),
            (
                workflow(-1, Some(task(3, 1, 0))),
                "The Workflow Task id is -1, and it must be 0 or more",
            ),
            (
                with_scheduled_event_id(activity(0, 0, 1), -1),
                "The scheduled event id is -1, and it must be 0 or more",
            ),
            (Producer::default(), "The Producer has no kind"),
            (
                workflow(0, None),
                "The Producer has no Workflow Task attempt",
            ),
            (workflow(0, no_time(0, 1)), started_event_id),
            (
                workflow(0, no_time(3, 0)),
                "The Workflow Task attempt number is 0, and it must be 1 or more",
            ),
            (local(None), "The Producer has no attempt"),
            (
                local(dispatched(None, 1)),
                "The Producer has no Workflow Task that dispatched it",
            ),
            (local(dispatched(no_time(0, 1), 1)), started_event_id),
            (
                local(dispatched(no_time(3, 1), 0)),
                "The Local Activity attempt number is 0, and it must be 1 or more",
            ),
            (standalone(None), "The Producer has no attempt"),
            (
                standalone(scheduled(None, 1)),
                "The Producer has no attempt scheduled time",
            ),
            (
                standalone(scheduled(time, 0)),
                "The Activity attempt number is 0, and it must be 1 or more",
            ),
            (
                standalone(scheduled(nanos(-1), 1)),
                "The attempt scheduled time has -1 nanos, and it must have 0 to 999999999",
            ),
            (
                workflow(0, task_at(nanos(1_000_000_000))),
                "The started time of the Workflow Task has 1000000000 nanos, and it must have 0 to \
                 999999999",
            ),
            (
                local(dispatched(task_at(nanos(-1)), 1)),
                "The started time of the Workflow Task has -1 nanos, and it must have 0 to \
                 999999999",
            ),
        ];
        for (producer, message) in cases {
            assert_eq!(checked(&producer), Err(message.to_string()), "{producer:?}");
        }
    }
}
