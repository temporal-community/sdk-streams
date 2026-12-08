//! Lua scripts prevent interleaved checks and writes. Redis does not roll back script errors.

use crate::{
    RedisStoreOptions,
    conn::Connections,
    error::{Operation, RedisStoreError, RedisStoreResult, StreamError},
    keys::StreamKeys,
    offset::EntryId,
    options::Settings,
    producer::{producer_keys, request_key, validate_producer},
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, CreateStreamRequest, CreateStreamResponse,
        DescribeStreamRequest, DescribeStreamResponse, ReadRecordsRequest, ReadRecordsResponse,
        StreamIdConflictPolicy, StreamRecord,
    },
    scripts::{
        self, AppendArgs, Appended, CreateArgs, Created, Existing, NoArgs, Page, ReadArgs,
        ScriptCall,
    },
};
use prost::Message;
use redis::{FromRedisValue, ParsingError};
use std::time::Duration;
use tokio::{sync::OnceCell, time::Instant};

const PAGE_RECORDS: usize = 1000;

// Match the SDK default batch size. One larger Record can exceed this page target.
const PAGE_BYTES: usize = 4 * 1024 * 1024;

// The limits of the Stream API, which every Store keeps to.
const MAX_STREAM_ID_BYTES: usize = 4096;
const MAX_OFFSET_BYTES: usize = 1024;

// The largest `google.protobuf.Duration`, about 10,000 years.
const MAX_WAIT_SECONDS: u64 = 315_576_000_000;
const NANOS_PER_SECOND: u32 = 1_000_000_000;

/// A Stream Store that keeps its Streams in Redis 7.0 or later.
///
/// Each call checks its request before it uses Redis, and fails a malformed one with
/// `STREAM_ERROR_REASON_INVALID_ARGUMENT`. Batch limits come from the calling SDK configuration,
/// so the Store has none.
///
/// A caller can drop the future of a call at any await, and the call may still take effect. A
/// failure with `STREAM_ERROR_REASON_STORE_UNAVAILABLE` is an outage that a later try may pass.
pub struct RedisStore {
    settings: Settings,
    conns: OnceCell<Connections>,
}

impl RedisStore {
    /// Creates a Store. It fails for a `response_timeout` of zero, and for another time of the
    /// options below 1 ms. The Store connects at its first call, so creating it needs no server.
    pub fn new(options: RedisStoreOptions) -> Result<Self, RedisStoreError> {
        Ok(Self {
            settings: options.try_into()?,
            conns: OnceCell::new(),
        })
    }

    /// Creates a Stream and returns `created = true`. For an existing id, the cases apply in this
    /// order:
    ///
    /// 1. An expired Stream fails the create with `EXPIRED`.
    /// 2. A nonempty `request_id` of the create that made the Stream returns `created = true`.
    /// 3. `USE_EXISTING` returns `created = false`, and `FAIL` or no policy fails with
    ///    `ALREADY_EXISTS`.
    pub async fn create_stream(
        &self,
        request: CreateStreamRequest,
        request_id: String,
    ) -> Result<CreateStreamResponse, StreamError> {
        let created = self.create(request, request_id).await;
        created.map_err(|error| StreamError::from(error).of(Operation::Create))
    }

    /// Appends one batch of one Producer, and returns the offsets of its first and last Records.
    ///
    /// 1. A Stream that nobody created fails the append with `NOT_FOUND`, and an expired one with
    ///    `EXPIRED`.
    /// 2. The Producer, attempt and nonempty `request_id` of a remembered batch return its original
    ///    offsets, and write nothing.
    /// 3. With [`Fence::On`](crate::Fence::On), an attempt older than one that wrote fails with
    ///    `FENCED`.
    /// 4. Otherwise the batch is written and the Retention of the Stream restarts.
    ///
    /// Every try of one append passes the same `request_id`. An empty one always writes.
    pub async fn append_records(
        &self,
        request: AppendRecordsRequest,
        request_id: String,
    ) -> Result<AppendRecordsResponse, StreamError> {
        let appended = self.append(request, request_id).await;
        appended.map_err(|error| StreamError::from(error).of(Operation::Append))
    }

    /// Reads one page of Records after `after_offset`, in Stream order. A `max_records` or
    /// `max_bytes` of zero uses the Store default. `max_bytes` counts each Record as the page
    /// encodes it, and the first Record is kept even if it alone is larger. If no Record is ready,
    /// the read waits for one, or until `wait` is over.
    ///
    /// An offset past the newest Record fails with `OFFSET_TOO_HIGH`, and one before Records
    /// that the Stream lost fails with `EXPIRED`.
    pub async fn read_records(
        &self,
        request: ReadRecordsRequest,
    ) -> Result<ReadRecordsResponse, StreamError> {
        let page = self.read(request).await;
        page.map_err(|error| StreamError::from(error).of(Operation::Read))
    }

    /// Returns the offset of the newest Record as `last_offset`, which is empty for a Stream with
    /// no Record.
    pub async fn describe_stream(
        &self,
        request: DescribeStreamRequest,
    ) -> Result<DescribeStreamResponse, StreamError> {
        let described = self.describe(request).await;
        described.map_err(|error| StreamError::from(error).of(Operation::Describe))
    }

    // A failed connection must not prevent later calls from connecting.
    async fn conns(&self) -> RedisStoreResult<&Connections> {
        let open = || Connections::open(&self.settings);
        Ok(self.conns.get_or_try_init(open).await?)
    }

    // Each call checks the id first, so that a bad id fails before any other check.
    fn keys(&self, stream_id: &str) -> RedisStoreResult<StreamKeys> {
        if stream_id.is_empty() {
            return Err(RedisStoreError::invalid("The Stream id is empty"));
        }
        if stream_id.len() > MAX_STREAM_ID_BYTES {
            return Err(RedisStoreError::invalid(format!(
                "The Stream id has {} bytes, more than {MAX_STREAM_ID_BYTES}",
                stream_id.len()
            )));
        }
        Ok(StreamKeys::new(&self.settings.key_prefix, stream_id))
    }

    async fn run<T: FromRedisValue>(&self, call: &ScriptCall) -> RedisStoreResult<T> {
        let mut conn = self.conns().await?.shared();
        Ok(T::from_redis_value(call.run(&mut conn).await?)?)
    }

    async fn write<T: FromRedisValue>(&self, call: &ScriptCall) -> RedisStoreResult<T> {
        let Some(wait) = self.settings.wait else {
            return self.run(call).await;
        };
        let (answer, acknowledged) = self.conns().await?.write_and_wait(call, wait).await?;
        if acknowledged < wait.replicas.get() {
            return Err(RedisStoreError::Unavailable(format!(
                "{acknowledged} of {} replicas have the write after {} ms. A failover can lose \
                 it, and a retry with its request id doesn't write it again",
                wait.replicas,
                wait.timeout.get()
            )));
        }
        Ok(answer)
    }

    async fn create(
        &self,
        request: CreateStreamRequest,
        request_id: String,
    ) -> RedisStoreResult<CreateStreamResponse> {
        let keys = self.keys(&request.stream_id)?;
        let policy = request.id_conflict_policy;
        let existing = match StreamIdConflictPolicy::try_from(policy) {
            Ok(StreamIdConflictPolicy::UseExisting) => Existing::Use,
            Ok(StreamIdConflictPolicy::Fail | StreamIdConflictPolicy::Unspecified) => {
                Existing::Fail
            }
            Err(_) => {
                return Err(RedisStoreError::invalid(format!(
                    "The conflict policy {policy} is unknown"
                )));
            }
        };
        let args = CreateArgs {
            request: request_key(b"", &request_id),
            retention: self.settings.retention,
            existing,
            then: self.settings.wait.into(),
        };
        let call = ScriptCall::write(&scripts::CREATE, &[keys.meta()], args);
        let created = self.write(&call).await?;
        Ok(CreateStreamResponse {
            created: was_created(created, existing)?,
        })
    }

    async fn append(
        &self,
        request: AppendRecordsRequest,
        request_id: String,
    ) -> RedisStoreResult<AppendRecordsResponse> {
        let keys = self.keys(&request.stream_id)?;
        let Some(producer) = request.producer.as_ref() else {
            return Err(RedisStoreError::invalid("The request has no Producer"));
        };
        let (field, attempt) = producer_keys(validate_producer(producer)?);
        if request.records.is_empty() {
            return Err(RedisStoreError::invalid("The batch has no Record"));
        }
        let bodies = request.records.iter().enumerate().map(|(at, record)| {
            let body = record.body.as_ref();
            let body = body.ok_or_else(|| {
                RedisStoreError::invalid(format!("Record {at} of the batch has no body"))
            });
            Ok::<_, RedisStoreError>(body?.encode_to_vec())
        });
        let args = AppendArgs {
            field: &field,
            attempt,
            request: request_key(&attempt, &request_id),
            fence: self.settings.fence,
            window: self.settings.resend_window,
            then: self.settings.wait.into(),
            producer,
            bodies: bodies.collect::<Result<_, _>>()?,
        };
        let keys = [keys.meta(), keys.log(), keys.producers()];
        let call = ScriptCall::write(&scripts::APPEND, &keys, args);
        let appended: Appended = self.write(&call).await?;
        Ok(AppendRecordsResponse {
            first_offset: appended.first.offset(),
            last_offset: appended.last.offset(),
        })
    }

    async fn read(&self, request: ReadRecordsRequest) -> RedisStoreResult<ReadRecordsResponse> {
        let keys = self.keys(&request.stream_id)?;
        let offset = &request.after_offset[..];
        if offset.len() > MAX_OFFSET_BYTES {
            return Err(RedisStoreError::invalid(format!(
                "The after_offset of the read has {} bytes, more than {MAX_OFFSET_BYTES}",
                offset.len()
            )));
        }
        let max_records = match usize::try_from(request.max_records) {
            Ok(0) => PAGE_RECORDS,
            Ok(max) => max,
            Err(_) => return Err(RedisStoreError::invalid("max_records must be 0 or more")),
        };
        let max_bytes = match usize::try_from(request.max_bytes) {
            Ok(0) => PAGE_BYTES,
            Ok(max) => max,
            Err(_) => return Err(RedisStoreError::invalid("max_bytes must be 0 or more")),
        };
        let wait = read_wait(request.wait)?;
        // The form of an offset is the Store's own, so it's checked after the Stream API's checks.
        let after = EntryId::try_from(offset).map_err(|error| {
            RedisStoreError::invalid(format!("The after_offset of the read is wrong: {error}"))
        })?;
        // A wait that an `Instant` can't hold has no deadline.
        let deadline = Instant::now().checked_add(wait);
        let args = ReadArgs {
            after,
            max_records,
            max_bytes,
        };
        let call = ScriptCall::read(&scripts::READ, &[keys.meta(), keys.log()], args);
        loop {
            let answer: Page = self.run(&call).await?;
            let expires_in = answer.expires_in;
            let page = page(answer, max_bytes);
            let late = deadline.is_some_and(|deadline| deadline <= Instant::now());
            if !page.records.is_empty() || late {
                return Ok(page);
            }
            // Expiry ends the wait. Use Redis elapsed time because the host clocks can differ.
            let expiry = expires_in.and_then(|left| Instant::now().checked_add(left));
            let until = match (deadline, expiry) {
                (Some(deadline), Some(expiry)) => Some(deadline.min(expiry)),
                (deadline, expiry) => deadline.or(expiry),
            };
            let conns = self.conns().await?;
            conns.wait_for_entry(&keys, after, until).await?;
        }
    }

    async fn describe(
        &self,
        request: DescribeStreamRequest,
    ) -> RedisStoreResult<DescribeStreamResponse> {
        let keys = self.keys(&request.stream_id)?;
        let call = ScriptCall::read(&scripts::DESCRIBE, &[keys.meta()], NoArgs);
        let newest: EntryId = self.run(&call).await?;
        Ok(DescribeStreamResponse {
            last_offset: newest.offset(),
        })
    }
}

fn was_created(created: Created, existing: Existing) -> Result<bool, ParsingError> {
    match (created, existing) {
        (Created::Made, _) => Ok(true),
        (Created::Found, Existing::Use) => Ok(false),
        (Created::Found, Existing::Fail) => Err(ParsingError::from(
            "The create script found an existing Stream with no USE_EXISTING",
        )),
    }
}

fn read_wait(wait: Option<prost_types::Duration>) -> RedisStoreResult<Duration> {
    let Some(wait) = wait else {
        return Ok(Duration::ZERO);
    };
    let (Ok(seconds), Ok(nanos)) = (u64::try_from(wait.seconds), u32::try_from(wait.nanos)) else {
        return Err(RedisStoreError::invalid("wait must be 0 or more"));
    };
    if seconds > MAX_WAIT_SECONDS || nanos >= NANOS_PER_SECOND {
        return Err(RedisStoreError::invalid(
            "wait exceeds the protobuf Duration range".to_string(),
        ));
    }
    Ok(Duration::new(seconds, nanos))
}

// Lua cannot measure encoded Records. Apply the exact byte limit after restoring each Producer.
fn page(page: Page, max_bytes: usize) -> ReadRecordsResponse {
    let mut producer = page.earlier;
    let mut records = Vec::with_capacity(page.entries.len());
    let mut bytes = 0;
    for entry in page.entries {
        producer = entry.producer.or(producer);
        let record = StreamRecord {
            producer: producer.clone(),
            body: Some(entry.body),
            offset: entry.id.offset(),
        };
        bytes += prost::encoding::message::encoded_len(1, &record);
        if bytes > max_bytes && !records.is_empty() {
            break;
        }
        records.push(record);
    }
    ReadRecordsResponse { records }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_use_existing_can_find_an_existing_stream() {
        for (created, existing, answer) in [
            (Created::Made, Existing::Fail, Some(true)),
            (Created::Made, Existing::Use, Some(true)),
            (Created::Found, Existing::Use, Some(false)),
            (Created::Found, Existing::Fail, None),
        ] {
            assert_eq!(was_created(created, existing).ok(), answer);
        }
    }
}
