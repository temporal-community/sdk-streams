//! Lua scripts prevent interleaved checks and writes. Redis does not roll back script errors.

use crate::{
    AppendError, Buckets, CreateError, DescribeError, ReadError, RedisStoreOptions, StreamStore,
    appends::Queues,
    conn::{CallKind, Connections, WriteAndWait},
    error::{RedisStoreError, RedisStoreResult},
    keys::{ProducerDigest, StreamKeys, buckets_key},
    offset::EntryId,
    options::{Settings, Wait},
    producer::{producer_keys, request_key},
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, CreateStreamRequest, CreateStreamResponse,
        DescribeStreamRequest, DescribeStreamResponse, Producer, ReadRecordsRequest,
        ReadRecordsResponse, StreamIdConflictPolicy, StreamRecord, producer::Kind,
    },
    scripts::{
        self, Batch, CreateArgs, Created, Existing, Hashes, NoArgs, Page, ReadArgs, ScriptCall,
    },
};
use futures_util::future::BoxFuture;
use prost::Message;
use redis::{Cmd, ExistenceCheck, FromRedisValue, SetOptions, Value};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{sync::OnceCell, time::Instant};

const PAGE_RECORDS: usize = 1000;

// `producer_keys` refuses it, as it refuses any Producer with no kind.
static NO_PRODUCER: Producer = Producer { kind: None };

// Match the SDK default batch size. One larger Record can exceed this page target.
const PAGE_BYTES: usize = 4 * 1024 * 1024;

/// A Stream Store that keeps its Streams in Redis 7.0 or later.
///
/// Wrap it in [`StreamRuntime`](crate::StreamRuntime), which checks each request.
/// Batch limits come from the calling SDK configuration.
pub struct RedisStore {
    link: Arc<Link>,
    appends: Arc<Queues>,
}

/// The settings of a Store and its connections, which the senders of its appends share.
pub(crate) struct Link {
    pub(crate) settings: Settings,
    conns: OnceCell<Connections>,
    // Set once Redis has the count of buckets of the settings.
    buckets_match: OnceLock<()>,
}

impl RedisStore {
    /// Creates a Store. It fails for a `response_timeout` of zero, for another time of the options
    /// below 1 ms, and for a wait for replicas whose timeout isn't more than 100 ms below the
    /// `response_timeout`. The Store connects at its first call, so creating it needs no server.
    pub fn new(options: RedisStoreOptions) -> Result<Self, RedisStoreError> {
        let link = Link {
            settings: options.try_into()?,
            conns: OnceCell::new(),
            buckets_match: OnceLock::new(),
        };
        Ok(Self {
            link: Arc::new(link),
            appends: Arc::default(),
        })
    }

    fn keys(&self, stream_id: &str) -> RedisStoreResult<StreamKeys> {
        // The runtime refuses an empty id, so only a direct call of the Store fails here.
        if stream_id.is_empty() {
            return Err(RedisStoreError::Invalid(
                "The request has no stream_id".to_string(),
            ));
        }
        let settings = &self.link.settings;
        Ok(StreamKeys::new(
            &settings.key_prefix,
            settings.buckets,
            stream_id,
        ))
    }

    async fn create(
        &self,
        request: &CreateStreamRequest,
        request_id: &str,
    ) -> Result<CreateStreamResponse, CreateError> {
        let existing = match StreamIdConflictPolicy::try_from(request.id_conflict_policy) {
            Ok(StreamIdConflictPolicy::UseExisting) => Existing::Use,
            Ok(StreamIdConflictPolicy::Fail | StreamIdConflictPolicy::Unspecified) => {
                Existing::Fail
            }
            Err(unknown) => {
                let message = format!("The create has an {unknown}");
                return Err(RedisStoreError::Invalid(message).into());
            }
        };
        let args = CreateArgs {
            request: request_key(b"", request_id),
            retention: self.link.settings.retention,
            existing,
            then: self.link.settings.wait.into(),
        };
        let keys = self.keys(&request.stream_id)?;
        let call = ScriptCall::write(&scripts::CREATE, &[keys.meta()], args);
        let created = self.link.write(&call).await?;
        Ok(CreateStreamResponse {
            created: matches!(created, Created::Made),
        })
    }

    // The request key comes from the call, so every try of the call has the same one.
    fn batch(&self, request: &AppendRecordsRequest, request_id: &str) -> RedisStoreResult<Batch> {
        // The script reads the Records of each call by their count, so a call with none would
        // take the arguments of the next call of its request.
        if request.records.is_empty() {
            return Err(RedisStoreError::Invalid(
                "The batch has no Record".to_string(),
            ));
        }
        let producer = request.producer.as_ref().unwrap_or(&NO_PRODUCER);
        let (field, attempt, kind) = producer_keys(producer)?;
        let digest = ProducerDigest::from(field.as_slice());
        let bodies = request.records.iter().map(|record| {
            let body = record.body.as_ref().ok_or_else(|| {
                RedisStoreError::Invalid("A Record of the append has no body".to_string())
            })?;
            Ok::<_, RedisStoreError>(body.encode_to_vec())
        });
        let stream = self.keys(&request.stream_id)?;
        let hashes = match kind {
            // After one Worker replaced another, Core can send any append of a Workflow Task again,
            // so its hash keeps the request keys of every attempt.
            Kind::Workflow(_) => Hashes::Requests(stream.requests(&digest)),
            // A client or an Activity can have many appends in flight, and the window can lose
            // the first ones before the retries of the Store end.
            Kind::LocalActivity(_)
            | Kind::WorkflowActivity(_)
            | Kind::StandaloneActivity(_)
            | Kind::Client(_) => Hashes::Recent(stream.recent(&digest)),
        };
        Ok(Batch {
            request: request_key(&attempt, request_id),
            period_offset: digest.offset(self.link.settings.resend_time),
            producer: producer.encode_to_vec(),
            bodies: bodies.collect::<Result<_, _>>()?,
            field,
            attempt,
            hashes,
        })
    }

    async fn read(&self, request: &ReadRecordsRequest) -> Result<ReadRecordsResponse, ReadError> {
        // The form of an offset is the Store's own, so the runtime can't check it.
        let after = EntryId::try_from(&request.after_offset[..]).map_err(|error| {
            RedisStoreError::Invalid(format!("The after_offset of the read is wrong: {error}"))
        })?;
        let negative =
            |field: &str| RedisStoreError::Invalid(format!("The {field} of the read is negative"));
        let max_records = match usize::try_from(request.max_records) {
            Ok(0) => PAGE_RECORDS,
            Ok(max) => max,
            Err(_) => return Err(negative("max_records").into()),
        };
        let max_bytes = match usize::try_from(request.max_bytes) {
            Ok(0) => PAGE_BYTES,
            Ok(max) => max,
            Err(_) => return Err(negative("max_bytes").into()),
        };
        let wait = Duration::try_from(request.wait.unwrap_or_default());
        let wait = wait.map_err(|_| negative("wait"))?;
        // A wait that an `Instant` can't hold has no deadline.
        let deadline = Instant::now().checked_add(wait);
        let keys = self.keys(&request.stream_id)?;
        let args = ReadArgs {
            after,
            max_records,
            max_bytes,
        };
        let call = ScriptCall::read(&scripts::READ, &[keys.meta(), keys.log()], args);
        loop {
            let answer: Page = self.link.run(&call).await?;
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
            let conns = self.link.conns().await?;
            conns.wait_for_entry(&keys, after, until).await?;
        }
    }

    async fn describe(
        &self,
        request: &DescribeStreamRequest,
    ) -> Result<DescribeStreamResponse, DescribeError> {
        let keys = self.keys(&request.stream_id)?;
        let call = ScriptCall::read(&scripts::DESCRIBE, &[keys.meta()], NoArgs);
        let newest: EntryId = self.link.run(&call).await?;
        Ok(DescribeStreamResponse {
            last_offset: newest.offset(),
        })
    }
}

impl Link {
    // A failed connection must not prevent later calls from connecting.
    pub(crate) async fn conns(&self) -> RedisStoreResult<&Connections> {
        let open = || Connections::open(&self.settings);
        Ok(self.conns.get_or_try_init(open).await?)
    }

    /// Checks that Redis has the count of buckets of the settings for the key prefix, until it once
    /// has. A write records the count when Redis has none. A read then goes on, since no Store has
    /// written a Stream of the prefix.
    pub(crate) async fn check_buckets(&self, call: CallKind) -> RedisStoreResult<()> {
        if self.buckets_match.get().is_some() {
            return Ok(());
        }
        let key = buckets_key(&self.settings.key_prefix);
        let option = self.settings.buckets;
        let command = match call {
            // The answer is the count of a Store that recorded one first, or none.
            CallKind::Write => {
                let first = SetOptions::default().conditional_set(ExistenceCheck::NX);
                Cmd::set_options(&key, option, first.get(true))
            }
            CallKind::Read => Cmd::get(&key),
        };
        // The `SET` gets no `WAIT`, also with the `wait` option. A `WAIT` covers what its own
        // connection wrote, and the `SET` of a Store that finds the count writes nothing.
        let mut conn = self.conns().await?.shared();
        let recorded = match command.query_async::<Value>(&mut conn).await {
            Ok(value) => {
                Option::<Buckets>::from_redis_value(value).map_err(|error| error.to_string())
            }
            Err(error) if error.code() == Some("WRONGTYPE") => Err(error.to_string()),
            Err(error) => return Err(error.into()),
        };
        let recorded = match (call, recorded) {
            (_, Err(detail)) => return Err(RedisStoreError::BucketsUnreadable { key, detail }),
            (_, Ok(Some(recorded))) => recorded,
            (CallKind::Write, Ok(None)) => option,
            (CallKind::Read, Ok(None)) => return Ok(()),
        };
        if recorded != option {
            return Err(RedisStoreError::BucketsDiffer {
                key,
                recorded,
                option,
            });
        }
        self.buckets_match.get_or_init(|| ());
        Ok(())
    }

    async fn run<T: FromRedisValue>(&self, call: &ScriptCall) -> RedisStoreResult<T> {
        self.check_buckets(CallKind::Read).await?;
        let mut conn = self.conns().await?.shared();
        Ok(T::from_redis_value(call.run(&mut conn).await?)?)
    }

    pub(crate) async fn write<T: FromRedisValue>(&self, call: &ScriptCall) -> RedisStoreResult<T> {
        self.check_buckets(CallKind::Write).await?;
        let conns = self.conns().await?;
        let Some(wait) = self.settings.wait else {
            return Ok(T::from_redis_value(call.run(&mut conns.shared()).await?)?);
        };
        let write = WriteAndWait { call, wait };
        let (answer, acknowledged) = conns.write_and_wait(&write).await?;
        let answer = T::from_redis_value(answer)?;
        replicated(wait, acknowledged)?;
        Ok(answer)
    }
}

pub(crate) fn replicated(wait: Wait, acknowledged: usize) -> RedisStoreResult<()> {
    if acknowledged < wait.replicas.get() {
        return Err(RedisStoreError::Unavailable(format!(
            "{acknowledged} of {} replicas have the write after {} ms. A failover can lose it, \
             and a retry with its request id doesn't write it again",
            wait.replicas,
            wait.timeout.get()
        )));
    }
    Ok(())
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

impl StreamStore for RedisStore {
    fn create_stream<'a>(
        &'a self,
        request: &'a CreateStreamRequest,
        request_id: &'a str,
    ) -> BoxFuture<'a, Result<CreateStreamResponse, CreateError>> {
        Box::pin(self.create(request, request_id))
    }

    // The call takes its place in the queue of its Stream before it returns, so the Store writes
    // the calls in their order.
    fn append_records<'a>(
        &'a self,
        request: &'a AppendRecordsRequest,
        request_id: &'a str,
    ) -> BoxFuture<'a, Result<AppendRecordsResponse, AppendError>> {
        let answer = self
            .batch(request, request_id)
            .and_then(|batch| self.appends.push(&self.link, &request.stream_id, batch));
        Box::pin(async move {
            let last = answer?.await.map_err(|_| {
                RedisStoreError::Unavailable("The runtime of the Store stopped its appends".into())
            })??;
            Ok(AppendRecordsResponse {
                last_offset: last.offset(),
            })
        })
    }

    fn read_records<'a>(
        &'a self,
        request: &'a ReadRecordsRequest,
    ) -> BoxFuture<'a, Result<ReadRecordsResponse, ReadError>> {
        Box::pin(self.read(request))
    }

    fn describe_stream<'a>(
        &'a self,
        request: &'a DescribeStreamRequest,
    ) -> BoxFuture<'a, Result<DescribeStreamResponse, DescribeError>> {
        Box::pin(self.describe(request))
    }
}
