//! The appends of a Store. Each Stream has one queue and one sender task, which writes the appends
//! in call order.

use crate::{
    AnyReason, AppendError, AppendReason,
    conn::{CallKind, PooledCall, Shared},
    error::{RedisStoreError, RedisStoreResult},
    keys::StreamKeys,
    offset::EntryId,
    options::{Settings, Wait},
    scripts::{self, AppendArgs, Appended, Batch, ScriptCall},
    store::{Link, replicated},
};
use parking_lot::Mutex;
use redis::{FromRedisValue, RedisResult, Value};
use std::{
    collections::{HashMap, VecDeque},
    num::NonZeroUsize,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{runtime::Handle, sync::oneshot};

// Retry delays double from `FIRST_PAUSE` up to `LAST_PAUSE`.
const FIRST_PAUSE: Duration = Duration::from_millis(100);
const LAST_PAUSE: Duration = Duration::from_secs(1);

// Maximum bytes of encoded Record bodies in a request, because Redis blocks other commands while a
// script runs. An append above the limit goes in a separate request.
const REQUEST_BYTES: usize = 4 * 1024 * 1024;

// The script copies the window per append, so its cost grows with both the batch count and the
// window size.
const REQUEST_CALLS: usize = 64;

/// The id of the last Record of a batch, if the Store knows it, or why the append failed.
pub(crate) type Answer = Result<Option<EntryId>, AppendError>;

/// A queued batch and the channel for its result.
struct Waiting {
    batch: Batch,
    answer: oneshot::Sender<Answer>,
    dropped: Arc<AtomicBool>,
}

impl Waiting {
    /// Creates a queued append and the future that receives its result.
    fn new(batch: Batch) -> (Self, Call) {
        let (answer, receiver) = oneshot::channel();
        let dropped = Arc::new(AtomicBool::new(false));
        let call = Call {
            answer: receiver,
            dropped: dropped.clone(),
        };
        let waiting = Self {
            batch,
            answer,
            dropped,
        };
        (waiting, call)
    }

    /// Returns whether the caller dropped its future.
    fn gone(&self) -> bool {
        self.dropped.load(Ordering::Acquire)
    }
}

/// An append future that signals the sender when dropped.
pub(crate) struct Call {
    answer: oneshot::Receiver<Answer>,
    dropped: Arc<AtomicBool>,
}

impl Future for Call {
    type Output = Result<Answer, oneshot::error::RecvError>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.answer).poll(context)
    }
}

impl Drop for Call {
    // When a thread drops futures from newest to oldest, a sender that observes a dropped future
    // must also see all newer futures as dropped. Pair this `Release` with `Acquire` in `gone`.
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
    }
}

/// Pending appends for one Stream and the id of its sender.
struct Queue {
    sender: u64,
    waiting: VecDeque<Waiting>,
}

/// Active queues by Stream id. Each queue exists for the lifetime of its sender.
#[derive(Default)]
pub(crate) struct Queues {
    streams: Mutex<HashMap<String, Queue>>,
    senders: AtomicU64,
    tries: Tries,
}

/// The counter that numbers the append requests of a Store, retries included. For each Stream,
/// Redis keeps the highest number of the Store for 24 hours after its last update. During that time
/// it rejects a request with a lower number, so a delayed request can't write after a newer one.
struct Tries {
    // Random, since Stores with the same id would share a window and reject each other's requests.
    store: u128,
    last: AtomicU64,
}

impl Default for Tries {
    fn default() -> Self {
        Self {
            store: rand::random(),
            last: AtomicU64::new(0),
        }
    }
}

impl Tries {
    /// Returns the next request number.
    fn next(&self) -> u64 {
        self.last.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Advances the counter to at least `newest`. Requests on other Streams may have advanced it
    /// further.
    fn pass(&self, newest: u64) {
        self.last.fetch_max(newest, Ordering::Relaxed);
    }
}

impl Queues {
    /// Queues an append, starts a sender if necessary and returns a future for the result.
    pub(crate) fn push(
        self: &Arc<Self>,
        link: &Arc<Link>,
        stream_id: &str,
        batch: Batch,
    ) -> RedisStoreResult<Call> {
        // The sender starts here and not at the first poll of the future, to preserve call order.
        let runtime = Handle::try_current().map_err(|_| {
            RedisStoreError::Invalid("An append to the Redis Store needs a Tokio runtime".into())
        })?;
        let (waiting, call) = Waiting::new(batch);
        let mut streams = self.streams.lock();
        let started = match streams.get_mut(stream_id) {
            Some(queue) => {
                queue.waiting.push_back(waiting);
                None
            }
            None => {
                let id = self.senders.fetch_add(1, Ordering::Relaxed);
                let queue = Queue {
                    sender: id,
                    waiting: VecDeque::from([waiting]),
                };
                streams.insert(stream_id.to_string(), queue);
                Some(Sender {
                    id,
                    stream_id: stream_id.to_string(),
                    queues: self.clone(),
                    link: link.clone(),
                })
            }
        };
        drop(streams);
        if let Some(sender) = started {
            runtime.spawn(sender.run());
        }
        Ok(call)
    }
}

/// Removes the appends whose futures were dropped, then takes the appends of the next request from
/// the front of the queue. A request has at most `window` appends, `REQUEST_CALLS` appends and
/// `REQUEST_BYTES` of encoded Record bodies. A first append above that size goes alone.
fn next_request(waiting: &mut VecDeque<Waiting>, window: NonZeroUsize) -> Vec<Waiting> {
    waiting.retain(|call| !call.gone());
    let (mut count, mut bytes) = (0, 0);
    for call in waiting.iter().take(window.get().min(REQUEST_CALLS)) {
        bytes += call.batch.bytes();
        if count > 0 && bytes > REQUEST_BYTES {
            break;
        }
        count += 1;
    }
    waiting.drain(..count).collect()
}

/// The task that writes queued appends for one Stream. Dropping it removes the queue and fails
/// pending appends. The next append starts a new sender.
struct Sender {
    id: u64,
    stream_id: String,
    queues: Arc<Queues>,
    link: Arc<Link>,
}

impl Sender {
    // Sends the next request after a reply, or after all callers of the current one dropped their
    // futures. In the second case the old request can still reach Redis. If it arrives after the
    // next one, Redis rejects it as long as it still has the higher number.
    async fn run(self) {
        let settings = &self.link.settings;
        let keys = StreamKeys::new(&settings.key_prefix, settings.buckets, &self.stream_id);
        loop {
            let calls = self.next_request();
            if calls.is_empty() {
                return;
            }
            self.deliver(&keys, calls).await;
        }
    }

    /// Returns the appends of the next request. Removes an empty queue under the same lock, so that
    /// a concurrent append either finds this sender or starts a new one.
    fn next_request(&self) -> Vec<Waiting> {
        let mut streams = self.queues.streams.lock();
        let Some(queue) = streams.get_mut(&self.stream_id) else {
            return Vec::new();
        };
        // Keep each request small enough for the window to hold every result on retry.
        let calls = next_request(&mut queue.waiting, self.link.settings.resend_window);
        if calls.is_empty() {
            streams.remove(&self.stream_id);
        }
        calls
    }
}

impl Drop for Sender {
    fn drop(&mut self) {
        let mut streams = self.queues.streams.lock();
        if streams
            .get(&self.stream_id)
            .is_some_and(|queue| queue.sender == self.id)
        {
            streams.remove(&self.stream_id);
        }
    }
}

/// A group of appends for one script call. Each retry skips dropped futures.
struct Request<'a> {
    keys: &'a StreamKeys,
    settings: &'a Settings,
    tries: &'a Tries,
    calls: Vec<Waiting>,
}

impl Request<'_> {
    fn gone(&self) -> bool {
        self.calls.iter().all(Waiting::gone)
    }

    /// Returns the indices of appends whose futures are still pending.
    fn open(&self) -> Vec<usize> {
        let open = self.calls.iter().enumerate();
        let open = open.filter(|(_, call)| !call.gone());
        open.map(|(at, _)| at).collect()
    }

    /// Builds the script call with a new request number, and returns it with the indices of its
    /// appends. Returns `None` if all callers dropped their futures. Call it immediately before the
    /// request is sent, so that it leaves out the dropped appends.
    fn script(&self, outbox: Outbox) -> Option<(Vec<usize>, ScriptCall)> {
        let at = self.open();
        if at.is_empty() {
            return None;
        }
        let batches: Vec<_> = at.iter().map(|&at| &self.calls[at].batch).collect();
        let (keys, settings) = (self.keys, self.settings);
        let mut script_keys = vec![
            keys.meta(),
            keys.log(),
            keys.producers(),
            keys.tries(self.tries.store),
            keys.window(self.tries.store),
        ];
        if let Outbox::Sent = outbox {
            script_keys.push(keys.outbox());
        }
        let args = AppendArgs {
            fence: settings.fence,
            window: settings.resend_window,
            try_number: self.tries.next(),
            batches,
        };
        Some((at, ScriptCall::write(&scripts::APPEND, &script_keys, args)))
    }
}

/// Whether a script call has the outbox of the bucket among its keys. Only an append to a Stream
/// with watches needs it. While the slot of the bucket migrates, Redis refuses a call whose outbox
/// doesn't exist.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Outbox {
    LeftOut,
    Sent,
}

/// A retryable failure of an append request.
#[derive(Clone, Copy, PartialEq)]
enum Failure {
    /// Redis reported a higher request number for this Store id. The Store updated its counter.
    Late,
    /// A Redis or network failure.
    Outage,
}

/// Retry delay and most recent failure for one request, and whether the next retry has the outbox
/// key.
struct Pauses {
    next: Duration,
    last: Option<Failure>,
    outbox: Outbox,
}

impl Default for Pauses {
    fn default() -> Self {
        Self {
            next: FIRST_PAUSE,
            last: None,
            outbox: Outbox::LeftOut,
        }
    }
}

impl Pauses {
    /// Returns the delay before the next retry, or `None` for an immediate retry. Returns the error
    /// if it ends the request.
    fn after(
        &mut self,
        error: RedisStoreError,
        tries: &Tries,
    ) -> Result<Option<Duration>, AppendError> {
        self.outbox = Outbox::LeftOut;
        let newest = match &error {
            // The retry has the outbox key, so it can't get this error again and needs no delay.
            RedisStoreError::Redis(refused) if refused.code() == Some("WATCHED") => {
                self.outbox = Outbox::Sent;
                return Ok(None);
            }
            RedisStoreError::Redis(refused) if refused.code() == Some("LATE_TRY") => refused
                .detail()
                .and_then(|detail| detail.split(' ').next()?.parse().ok()),
            _ => None,
        };
        let failure = match newest {
            // A Store restored from a snapshot can have a lower counter than Redis.
            Some(newest) => {
                tries.pass(newest);
                Failure::Late
            }
            None => match AppendError::from(error) {
                error if error.reason == AppendReason::Other(AnyReason::StoreUnavailable) => {
                    Failure::Outage
                }
                error => return Err(error),
            },
        };
        let last = self.last.replace(failure);
        // Retry immediately after correcting the counter. Repeated rejections can indicate two
        // active Stores with the same id, so delay further retries.
        if failure == Failure::Late && last != Some(Failure::Late) {
            return Ok(None);
        }
        let pause = self.next;
        self.next = (pause * 2).min(LAST_PAUSE);
        Ok(Some(pause))
    }
}

/// The outcome of sending an append request.
enum Tried<T> {
    /// All callers dropped their futures before the Store sent the request.
    Unsent,
    /// Indices of the appends sent to Redis and the script result.
    Answered(Vec<usize>, T),
}

/// A call of the append script, followed by `WAIT` on the same pooled connection.
struct AppendAndWait<'a, 'b> {
    request: &'a Request<'b>,
    outbox: Outbox,
    wait: Wait,
}

impl PooledCall<Shared> for AppendAndWait<'_, '_> {
    type Answer = Tried<(Value, usize)>;
    const KIND: CallKind = CallKind::Write;

    // Build the request after acquiring the connection to skip futures dropped while waiting.
    async fn run(&self, conn: &mut Shared) -> RedisResult<Self::Answer> {
        let Some((at, call)) = self.request.script(self.outbox) else {
            return Ok(Tried::Unsent);
        };
        let answer = call.run_and_wait(conn, self.wait).await?;
        Ok(Tried::Answered(at, answer))
    }
}

impl Sender {
    /// Sends the appends and returns a result to each caller. During an outage, retries pending
    /// appends with their original request keys.
    async fn deliver(&self, keys: &StreamKeys, calls: Vec<Waiting>) {
        // Only the initial request can split into individual calls, so adding them at the end keeps
        // the call order.
        let mut requests = VecDeque::from([calls]);
        while let Some(calls) = requests.pop_front() {
            let request = Request {
                keys,
                settings: &self.link.settings,
                tries: &self.queues.tries,
                calls,
            };
            let mut pauses = Pauses::default();
            let written = loop {
                // Stop retrying when all callers dropped their futures, so that the sender can go
                // on with the queue, or stop if it's empty.
                if request.gone() {
                    break Ok(Tried::Unsent);
                }
                let error = match self.link.append(&request, pauses.outbox).await {
                    Ok(tried) => break Ok(tried),
                    Err(error) => error,
                };
                match pauses.after(error, &self.queues.tries) {
                    Ok(Some(pause)) => {
                        tokio::time::sleep(pause).await;
                        // The next request starts only after this one, which can take as long as
                        // an outage. Free the queued batches whose callers dropped their futures.
                        if let Some(queue) = self.queues.streams.lock().get_mut(&self.stream_id) {
                            queue.waiting.retain(|call| !call.gone());
                        }
                    }
                    Ok(None) => {}
                    Err(error) => break Err(error),
                }
            };
            let (at, written) = match written {
                Ok(Tried::Unsent) => continue,
                Ok(Tried::Answered(at, answers)) => (at, Ok(answers)),
                Err(error) => (request.open(), Err(error)),
            };
            let calls = request.calls.into_iter().enumerate();
            let calls = calls.filter(|(place, _)| at.contains(place));
            let calls: Vec<_> = calls.map(|(_, call)| call).collect();
            match written {
                Ok(answers) => {
                    for (call, answer) in calls.into_iter().zip(answers) {
                        let answer = match answer {
                            Appended::Written(last) => Ok(last),
                            Appended::Refused(error) => Err(RedisStoreError::from(error).into()),
                        };
                        // The caller can drop the future while Redis processes the request.
                        let _ = call.answer.send(answer);
                    }
                }
                // Retry individually to isolate a script error to the failing append.
                Err(_) if calls.len() > 1 => {
                    requests.extend(calls.into_iter().map(|call| vec![call]));
                }
                Err(error) => {
                    for call in calls {
                        let _ = call.answer.send(Err(error.clone()));
                    }
                }
            }
        }
    }
}

impl Link {
    /// Runs the append script once for the pending appends in a request.
    async fn append(
        &self,
        request: &Request<'_>,
        outbox: Outbox,
    ) -> RedisStoreResult<Tried<Vec<Appended>>> {
        self.check_buckets(CallKind::Write).await?;
        let conns = self.conns().await?;
        let (at, answer, waited) = match self.settings.wait {
            None => {
                let Some((at, call)) = request.script(outbox) else {
                    return Ok(Tried::Unsent);
                };
                (at, call.run(&mut conns.shared()).await?, None)
            }
            Some(wait) => {
                let write = AppendAndWait {
                    request,
                    outbox,
                    wait,
                };
                let Tried::Answered(at, (answer, acknowledged)) =
                    conns.write_and_wait(&write).await?
                else {
                    return Ok(Tried::Unsent);
                };
                (at, answer, Some((wait, acknowledged)))
            }
        };
        let answers = Vec::<Appended>::from_redis_value(answer)?;
        if let Some((wait, acknowledged)) = waited {
            replicated(wait, acknowledged)?;
        }
        if answers.len() != at.len() {
            let message = format!(
                "The append script answered {} of {} calls",
                answers.len(),
                at.len()
            );
            return Err(RedisStoreError::UnreadableAnswer(message.into()));
        }
        Ok(Tried::Answered(at, answers))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::tests::reply;

    #[test]
    fn a_try_number_is_above_each_earlier_one_and_each_number_passed() {
        for _ in 0..500 {
            let (tries, mut above) = (Tries::default(), 0);
            for _ in 0..rand::random_range(0..20) {
                match rand::random_bool(0.3) {
                    true => {
                        let newest = rand::random_range(0..40);
                        tries.pass(newest);
                        above = above.max(newest);
                    }
                    false => {
                        let number = tries.next();
                        assert!(number > above, "{number} after {above}");
                        above = number;
                    }
                }
            }
        }
    }

    #[test]
    fn a_late_try_goes_again_at_once_unless_the_one_before_was_late_too() {
        let late = "LATE_TRY 7 is a later try of this Store that reached Redis first";
        let watched = "WATCHED The Stream has watches, so the append needs the outbox";
        let outage = "TRYAGAIN Multiple keys request during rehashing of slot";
        let corrupt = "STREAM_ERROR_REASON_STORE_CORRUPT Invalid try number";
        let (now, ms) = (Ok(None), |ms| Ok(Some(Duration::from_millis(ms))));
        let outages = [ms(100), ms(200), ms(400), ms(800), ms(1000), ms(1000)];
        let refused = Err(AppendReason::Other(AnyReason::StoreCorrupt));
        let cases: [(&[&str], &[Result<_, _>]); 9] = [
            (&[late], &[now]),
            (&[late, late, late], &[now, ms(100), ms(200)]),
            (&[outage, late, outage], &[ms(100), now, ms(200)]),
            (&[late, outage, late, late], &[now, ms(100), now, ms(200)]),
            (&[outage; 6], &outages),
            (&[corrupt], &[refused]),
            (&[watched, outage], &[now, ms(100)]),
            (&[watched, outage, watched], &[now, ms(100), now]),
            // A `WATCHED` between two `LATE_TRY` errors doesn't reset the backoff, so two Stores
            // with one id don't spin.
            (&[late, watched, late, watched], &[now, now, ms(100), now]),
        ];
        for (replies, wanted) in cases {
            let (mut pauses, tries) = (Pauses::default(), Tries::default());
            let pause = |text: &&str| {
                pauses
                    .after(reply(text), &tries)
                    .map_err(|error| error.reason)
            };
            let got: Vec<_> = replies.iter().map(pause).collect();
            assert_eq!(got, wanted, "{replies:?}");
            let sent = replies.last() == Some(&watched);
            assert_eq!(pauses.outbox == Outbox::Sent, sent, "{replies:?}");
            if replies.contains(&late) {
                assert_eq!(tries.next(), 8, "{replies:?}");
            }
        }
    }

    #[test]
    fn a_request_takes_the_first_open_calls_that_fit() {
        let sizes = [0, 1, REQUEST_BYTES / 2, REQUEST_BYTES, REQUEST_BYTES + 1];
        for _ in 0..500 {
            // Long queues of small calls reach the cap on the calls of a request.
            let (calls, sizes) = match rand::random_bool(0.5) {
                true => (8, &sizes[..]),
                false => (160, &sizes[..2]),
            };
            let window = NonZeroUsize::new(rand::random_range(1..100)).unwrap();
            let max_calls = window.get().min(REQUEST_CALLS);
            let (mut waiting, mut open, mut callers) = (VecDeque::new(), Vec::new(), Vec::new());
            for id in 0..rand::random_range(0..calls) {
                let bytes = sizes[rand::random_range(0..sizes.len())];
                let batch = Batch {
                    field: Vec::new(),
                    attempt: Default::default(),
                    request: [id; 16],
                    sequence: 0,
                    producer: Vec::new(),
                    bodies: vec![vec![0; bytes]],
                };
                let (call, caller) = Waiting::new(batch);
                match rand::random_bool(0.3) {
                    true => drop(caller),
                    false => {
                        open.push((id, bytes));
                        callers.push(caller);
                    }
                }
                waiting.push_back(call);
            }
            let ids = |calls: &mut dyn Iterator<Item = &Waiting>| {
                let calls = calls.map(|call| (call.batch.request[0], call.batch.bytes()));
                calls.collect::<Vec<_>>()
            };
            let taken = next_request(&mut waiting, window);
            let (taken, left) = (ids(&mut taken.iter()), ids(&mut waiting.iter()));
            let case = format!("{open:?} at most {max_calls}: {taken:?}, then {left:?}");
            assert_eq!([&taken[..], &left[..]].concat(), open, "{case}");
            assert_eq!(taken.is_empty(), open.is_empty(), "{case}");
            assert!(taken.len() <= max_calls, "{case}");
            let bytes: usize = taken.iter().map(|(_, bytes)| bytes).sum();
            assert!(taken.len() <= 1 || bytes <= REQUEST_BYTES, "{case}");
            if let Some((_, next)) = left.first().filter(|_| taken.len() < max_calls) {
                assert!(bytes + next > REQUEST_BYTES, "{case}");
            }
        }
    }
}
