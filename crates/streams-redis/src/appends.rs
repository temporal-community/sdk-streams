//! The appends to a Stream wait in its queue, and one task per Stream writes them in call order.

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

// The first pause between the tries of a request. Each later pause doubles, up to the last.
const FIRST_PAUSE: Duration = Duration::from_millis(100);
const LAST_PAUSE: Duration = Duration::from_secs(1);

// Redis runs no other command while it runs a script, so a request holds a few MB at most.
const REQUEST_BYTES: usize = 4 * 1024 * 1024;

// The script copies the window for each call, so its time grows with the calls of a request times
// the window.
const REQUEST_CALLS: usize = 64;

/// The id of the last Record of a batch, if the Store knows it, or why the append failed.
pub(crate) type Answer = Result<Option<EntryId>, AppendError>;

/// A call that waits for its request, and where its answer goes.
struct Waiting {
    batch: Batch,
    answer: oneshot::Sender<Answer>,
    dropped: Arc<AtomicBool>,
}

impl Waiting {
    /// Returns a call of `batch`, and the future that its caller awaits.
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

    /// Returns whether the caller dropped the future of the call.
    fn gone(&self) -> bool {
        self.dropped.load(Ordering::Acquire)
    }
}

/// The future of a call, which tells the sender of its Stream when the caller drops it.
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
    // When callers drop calls newest first on one thread, `Release` here and `Acquire` in `gone`
    // make a sender that sees a call dropped see each later call dropped too.
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
    }
}

/// The calls of one Stream that wait, and the sender that owns them.
struct Queue {
    sender: u64,
    waiting: VecDeque<Waiting>,
}

/// The queues of the Streams that have calls, by Stream id. A Stream has a queue exactly while its
/// sender runs.
#[derive(Default)]
pub(crate) struct Queues {
    streams: Mutex<HashMap<String, Queue>>,
    senders: AtomicU64,
    tries: Tries,
}

/// The tries of the appends of a Store. The script refuses a try that reaches Redis after a later
/// try of the same Store, so a call that a lost try held can't land after a later call.
struct Tries {
    // Random, since two Stores with one id refuse each other's tries and share a window.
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
    /// Takes the number of a new try.
    fn next(&self) -> u64 {
        self.last.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Takes in the number of a try of another Store with this id, so later tries pass it. Tries
    /// of other Streams may have moved the count further, so it never goes down.
    fn pass(&self, newest: u64) {
        self.last.fetch_max(newest, Ordering::Relaxed);
    }
}

impl Queues {
    /// Puts a call at the end of the queue of its Stream, and starts the sender of that queue if
    /// none runs. The returned future gets the answer.
    pub(crate) fn push(
        self: &Arc<Self>,
        link: &Arc<Link>,
        stream_id: &str,
        batch: Batch,
    ) -> RedisStoreResult<Call> {
        // The sender starts at the call, before the caller polls the future.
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

/// Takes the calls of the next request from the front of a queue. That's at most `window` and
/// `REQUEST_CALLS` calls, and at most `REQUEST_BYTES` of Records unless the first call alone has
/// more. The calls whose caller dropped the future leave the queue unsent.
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

/// The task that writes the calls of the queue of one Stream. Its drop removes that queue, so a
/// sender that ends early fails the calls that wait, and the next call starts a new sender.
struct Sender {
    id: u64,
    stream_id: String,
    queues: Arc<Queues>,
    link: Arc<Link>,
}

impl Sender {
    // It sends the next request after the answer of the one before, or once no caller of that one
    // is left. The try numbers then keep a late try of it from writing after the next.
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

    /// Returns the calls of the next request. When none is left, it removes the queue in the same
    /// lock, so that a new call either finds this sender or starts the next one.
    fn next_request(&self) -> Vec<Waiting> {
        let mut streams = self.queues.streams.lock();
        let Some(queue) = streams.get_mut(&self.stream_id) else {
            return Vec::new();
        };
        // A request has at most `resend_window` calls, so the window of the Store has each batch
        // of a request that it sends again.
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

/// The calls of one request. Each try sends the calls whose callers are still there.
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

    /// Returns the places of the calls whose callers are still there.
    fn open(&self) -> Vec<usize> {
        let open = self.calls.iter().enumerate();
        let open = open.filter(|(_, call)| !call.gone());
        open.map(|(at, _)| at).collect()
    }

    /// Returns the places of the open calls and their script with the number of a new try, or none
    /// when no call is open. Call it right before the hand-off, so a call dropped before stays out.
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

/// Whether a try has the outbox of the bucket among its keys. Only an append to a Stream with
/// watches needs it, and Redis can refuse a try with it while the slot of the bucket migrates.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Outbox {
    LeftOut,
    Sent,
}

/// Why a try of a request failed, so that a later try may pass.
#[derive(Clone, Copy, PartialEq)]
enum Failure {
    /// Redis refused the try for a later try of another Store with this id, and the count of this
    /// Store passed its number.
    Late,
    /// Redis or the network failed the try.
    Outage,
}

/// The pauses between the tries of one request, the failure of the last try, and whether the next
/// one has the outbox.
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
    /// Takes the error of a try. Returns the pause before the next try, none for a try that goes
    /// immediately, or the error that ends the request.
    fn after(
        &mut self,
        error: RedisStoreError,
        tries: &Tries,
    ) -> Result<Option<Duration>, AppendError> {
        self.outbox = Outbox::LeftOut;
        let newest = match &error {
            // Only a try without the outbox gets this error, so it can't repeat.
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
            // Another Store with this id went further, as one from a restored snapshot does.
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
        // The next try of a late one is expected to pass. A second refusal in a row means a live
        // Store with this id, so the sender pauses as through an outage.
        if failure == Failure::Late && last != Some(Failure::Late) {
            return Ok(None);
        }
        let pause = self.next;
        self.next = (pause * 2).min(LAST_PAUSE);
        Ok(Some(pause))
    }
}

/// What one try of a request did.
enum Tried<T> {
    /// No caller was left for the try, so the Store sent nothing.
    Unsent,
    /// Redis answered the script of the calls at these places.
    Answered(Vec<usize>, T),
}

/// The append script and the `WAIT` after it, on a connection of the pool.
struct AppendAndWait<'a, 'b> {
    request: &'a Request<'b>,
    outbox: Outbox,
    wait: Wait,
}

impl PooledCall<Shared> for AppendAndWait<'_, '_> {
    type Answer = Tried<(Value, usize)>;
    const KIND: CallKind = CallKind::Write;

    // A free connection can take a while, so the script leaves out the calls dropped meanwhile.
    async fn run(&self, conn: &mut Shared) -> RedisResult<Self::Answer> {
        let Some((at, call)) = self.request.script(self.outbox) else {
            return Ok(Tried::Unsent);
        };
        let answer = call.run_and_wait(conn, self.wait).await?;
        Ok(Tried::Answered(at, answer))
    }
}

impl Sender {
    /// Writes the calls of a request and answers each. Through an outage it tries again with the
    /// calls whose callers are still there, and their request keys.
    async fn deliver(&self, keys: &StreamKeys, calls: Vec<Waiting>) {
        // Only the first request has more than one call, so the calls it splits into keep their
        // order.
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
                // No caller is left, so end the request now. The next one then frees the queued
                // calls whose callers left, even while Redis is down.
                if request.gone() {
                    break Ok(Tried::Unsent);
                }
                let error = match self.link.append(&request, pauses.outbox).await {
                    Ok(tried) => break Ok(tried),
                    Err(error) => error,
                };
                match pauses.after(error, &self.queues.tries) {
                    Ok(Some(pause)) => tokio::time::sleep(pause).await,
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
                        // The caller may drop its future after the request went out.
                        let _ = call.answer.send(answer);
                    }
                }
                // Each call goes alone, so a call that the script can't run fails no other.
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
    /// Runs the append script once for the calls that a request sends.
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
            // Two Stores with one id don't spin on a Stream with watches either.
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
