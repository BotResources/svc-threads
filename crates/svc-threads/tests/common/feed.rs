//! Channel 3 — following a member's list and a thread live, over either
//! transport the engine's ops contract declares: SSE (the gateway's leg) and
//! `graphql-transport-ws` (the direct leg). Every stream opens on a `Reset`
//! snapshot, then carries ordered `Upsert` / `Remove` deltas on a contiguous
//! revision; a reconnect opens on a fresh `Reset`, and so may a stream whose
//! change is too large to be told delta by delta (a large erase, T39): a
//! `Reset` read mid-stream is the new baseline.
//!
//! The harness handles take a bare document, so the ids a subscription names
//! are written into it.

use std::collections::BTreeSet;

use br_core_auth::Passport;
use br_test_harness::{SseOutcome, SseSubscription, WsError, WsSubscription};
use futures_util::FutureExt as _;
use serde_json::Value;
use uuid::Uuid;

use super::{FORK_FIELDS, MESSAGE_FIELDS, PUSH_TIMEOUT, QUIET_WINDOW, THREAD_FIELDS, TestContext};

pub const THREAD_FEED: &str = "threadsThreadDeltas";
pub const THREADS_LIST: &str = "threadsThreadsDeltas";

/// Following `thread` live: the thread and the head page of its messages.
pub fn thread_feed(thread: Uuid, size: u32) -> String {
    let view = format!(
        "__typename ... on ThreadView {{ {THREAD_FIELDS} }} ... on MessageView {{ {MESSAGE_FIELDS} }}"
    );
    format!(
        "subscription {{ {THREAD_FEED}(threadId: \"{thread}\", size: {size}) {{ __typename \
         ... on ThreadFeedReset {{ revision views {{ {view} }} }} \
         ... on ThreadFeedUpsert {{ revision view {{ {view} }} }} \
         ... on ThreadFeedRemove {{ revision projector key }} }} }}"
    )
}

/// Following one's list of threads live: its head page.
pub fn threads_list(size: u32) -> String {
    let view = format!("__typename ... on ThreadView {{ {THREAD_FIELDS} }}");
    format!(
        "subscription {{ {THREADS_LIST}(size: {size}) {{ __typename \
         ... on ThreadsReset {{ revision views {{ {view} }} }} \
         ... on ThreadsUpsert {{ revision view {{ {view} }} }} \
         ... on ThreadsRemove {{ revision projector key }} }} }}"
    )
}

/// Following one's list of threads live, each thread with its origin as a
/// fork (0.14.0).
pub fn threads_list_with_origin(size: u32) -> String {
    let view = format!("__typename ... on ThreadView {{ {THREAD_FIELDS} {FORK_FIELDS} }}");
    format!(
        "subscription {{ {THREADS_LIST}(size: {size}) {{ __typename \
         ... on ThreadsReset {{ revision views {{ {view} }} }} \
         ... on ThreadsUpsert {{ revision view {{ {view} }} }} \
         ... on ThreadsRemove {{ revision projector key }} }} }}"
    )
}

enum Transport {
    Sse(SseSubscription),
    Ws(Box<WsSubscription>),
}

/// What a read of the stream met.
enum Frame {
    Delta(Value),
    Timeout,
    /// The server ended the stream: closed it, completed it, or sent an error
    /// frame.
    Ended(String),
}

/// How a member lost a live view.
#[derive(Debug, Clone, PartialEq)]
pub enum Revoked {
    /// A `Remove` naming the object.
    Removed,
    /// The stream ended.
    Ended(String),
}

/// One live view, on one transport, past its opening `Reset`.
pub struct Live {
    root: &'static str,
    transport: Transport,
    ended: bool,
    revision: Option<i64>,
    /// The snapshot the stream opened on.
    pub reset: Value,
    /// Every object the member holds on this view: those of the `Reset` and
    /// of each `Upsert` read since, less those a `Remove` took away.
    held: BTreeSet<Uuid>,
}

impl Live {
    /// Opens `document` over SSE and reads its `Reset`.
    pub async fn sse(
        ctx: &TestContext,
        passport: &Passport,
        root: &'static str,
        document: &str,
    ) -> Self {
        Self::sse_on(&ctx.base_url, passport, root, document).await
    }

    /// Opens `document` over SSE on the pod at `base_url`.
    pub async fn sse_on(
        base_url: &str,
        passport: &Passport,
        root: &'static str,
        document: &str,
    ) -> Self {
        let sse = SseSubscription::open(base_url, passport, document).await;
        Self::opened(root, Transport::Sse(sse)).await
    }

    /// Opens `document` over WebSocket and reads its `Reset`.
    pub async fn ws(
        ctx: &TestContext,
        passport: &Passport,
        root: &'static str,
        document: &str,
    ) -> Self {
        Self::ws_on(&ctx.base_url, passport, root, document).await
    }

    /// Opens `document` over WebSocket on the pod at `base_url`.
    pub async fn ws_on(
        base_url: &str,
        passport: &Passport,
        root: &'static str,
        document: &str,
    ) -> Self {
        let ws = WsSubscription::open(base_url, passport, document)
            .await
            .expect("open the WebSocket subscription");
        Self::opened(root, Transport::Ws(Box::new(ws))).await
    }

    /// `passport` follows `thread`, over SSE.
    pub async fn thread(ctx: &TestContext, passport: &Passport, thread: Uuid) -> Self {
        Self::sse(ctx, passport, THREAD_FEED, &thread_feed(thread, 20)).await
    }

    /// `passport` follows `thread`, over WebSocket.
    pub async fn thread_ws(ctx: &TestContext, passport: &Passport, thread: Uuid) -> Self {
        Self::ws(ctx, passport, THREAD_FEED, &thread_feed(thread, 20)).await
    }

    /// `passport` follows their list, over SSE.
    pub async fn list(ctx: &TestContext, passport: &Passport) -> Self {
        Self::sse(ctx, passport, THREADS_LIST, &threads_list(20)).await
    }

    async fn opened(root: &'static str, transport: Transport) -> Self {
        let mut live = Self {
            root,
            transport,
            ended: false,
            revision: None,
            reset: Value::Null,
            held: BTreeSet::new(),
        };
        let reset = live
            .next(PUSH_TIMEOUT)
            .await
            .unwrap_or_else(|| panic!("{root}: no opening frame"));
        assert!(
            reset["__typename"]
                .as_str()
                .is_some_and(|name| name.ends_with("Reset")),
            "{root}: a stream opens on a Reset: {reset}"
        );
        live.revision = Some(reset["revision"].as_i64().expect("a Reset's revision"));
        live.reset = reset;
        live
    }

    async fn read(&mut self, timeout: std::time::Duration) -> Frame {
        if self.ended {
            return Frame::Ended("already ended".to_string());
        }
        let frame = match &mut self.transport {
            // The harness's SSE handle panics on an error frame: caught here,
            // it is the server ending the stream with an error.
            Transport::Sse(sse) => {
                match std::panic::AssertUnwindSafe(sse.next_outcome(timeout))
                    .catch_unwind()
                    .await
                {
                    Ok(SseOutcome::Event(data)) => Frame::Delta(data),
                    Ok(SseOutcome::Timeout) => Frame::Timeout,
                    Ok(other) => Frame::Ended(format!("{other:?}")),
                    Err(panic) => Frame::Ended(
                        panic
                            .downcast_ref::<String>()
                            .cloned()
                            .unwrap_or_else(|| "an error frame".to_string()),
                    ),
                }
            }
            Transport::Ws(ws) => match ws.next_data_outcome(timeout).await {
                Ok(data) => Frame::Delta(data),
                Err(WsError::Timeout) => Frame::Timeout,
                Err(other) => Frame::Ended(other.to_string()),
            },
        };
        match &frame {
            Frame::Ended(_) => self.ended = true,
            Frame::Delta(data) => self.note(&data[self.root]),
            Frame::Timeout => {}
        }
        frame
    }

    /// Keeps [`Live::held`] in step with a delta.
    fn note(&mut self, delta: &Value) {
        let kind = delta["__typename"].as_str().unwrap_or_default();
        if kind.ends_with("Reset") {
            self.held.clear();
            for view in delta["views"].as_array().into_iter().flatten() {
                self.held.extend(ids_in(&view["id"]));
            }
        } else if kind.ends_with("Upsert") {
            self.held.extend(ids_in(&delta["view"]["id"]));
        } else if kind.ends_with("Remove") {
            for id in ids_in(&delta["key"]) {
                self.held.remove(&id);
            }
        }
    }

    /// The next delta, if one arrives within `timeout`. A delta's revision
    /// follows the previous one's, contiguous.
    pub async fn next(&mut self, timeout: std::time::Duration) -> Option<Value> {
        let frame = match self.read(timeout).await {
            Frame::Delta(frame) => frame,
            Frame::Timeout => return None,
            Frame::Ended(why) => panic!("{}: the server ended the stream: {why}", self.root),
        };
        let delta = frame[self.root].clone();
        assert!(
            !delta.is_null(),
            "{}: a frame without its root: {frame}",
            self.root
        );
        let reset = delta["__typename"]
            .as_str()
            .is_some_and(|name| name.ends_with("Reset"));
        if reset {
            // A Reset is a fresh baseline: the revision starts over from it.
            self.revision = delta["revision"].as_i64();
        } else if let (Some(revision), Some(previous)) = (delta["revision"].as_i64(), self.revision)
        {
            assert_eq!(
                revision,
                previous + 1,
                "{}: deltas follow a contiguous revision: {delta}",
                self.root
            );
            self.revision = Some(revision);
        }
        Some(delta)
    }

    /// Reads deltas until one satisfies `holds`; answers it.
    pub async fn until<F>(&mut self, what: &str, holds: F) -> Value
    where
        F: Fn(&Value) -> bool,
    {
        let deadline = tokio::time::Instant::now() + PUSH_TIMEOUT;
        let mut seen = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match self.next(remaining).await {
                Some(delta) if holds(&delta) => return delta,
                Some(delta) => seen.push(delta),
                None => panic!(
                    "{what}: no matching delta on {} within {PUSH_TIMEOUT:?}; seen: {}",
                    self.root,
                    serde_json::to_string(&seen).unwrap_or_default()
                ),
            }
        }
    }

    /// Reads until the member has lost `id` and everything else this view
    /// held — a `Remove` naming each, or the end of the stream. Deltas that
    /// arrive before the first removal are passed over (still in flight, an
    /// object they bring in is owed a removal too); once the revocation has
    /// begun, an `Upsert`, or a `Remove` of an object the member never held,
    /// fails the scenario.
    pub async fn until_revoked(&mut self, what: &str, id: Uuid) -> Revoked {
        assert!(
            self.held.contains(&id),
            "{what}: {} never held {id}",
            self.root
        );
        let mut owed = self.held.clone();
        let mut removed: BTreeSet<Uuid> = BTreeSet::new();
        let deadline = tokio::time::Instant::now() + PUSH_TIMEOUT;
        loop {
            if !removed.is_empty() && owed.is_empty() {
                return Revoked::Removed;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match self.read(remaining).await {
                Frame::Ended(why) => return Revoked::Ended(why),
                Frame::Timeout => panic!(
                    "{what}: {} still owes the removal of {owed:?} after {PUSH_TIMEOUT:?}",
                    self.root
                ),
                Frame::Delta(frame) => {
                    let delta = &frame[self.root];
                    let kind = delta["__typename"].as_str().unwrap_or_default();
                    if kind.ends_with("Remove") {
                        for key in ids_in(&delta["key"]) {
                            assert!(
                                owed.remove(&key) || removed.contains(&key),
                                "{what}: a removal of {key}, never held: {delta}"
                            );
                            removed.insert(key);
                        }
                    } else if removed.is_empty() {
                        if kind.ends_with("Upsert") {
                            owed.extend(ids_in(&delta["view"]["id"]));
                        }
                    } else {
                        panic!("{what}: nothing but removals once revoked, got {delta}");
                    }
                }
            }
        }
    }

    /// Nothing reaches the member any more: the stream stays silent over the
    /// quiet window, or has ended.
    pub async fn silent_or_ended(&mut self, what: &str) {
        match self.read(QUIET_WINDOW).await {
            Frame::Timeout | Frame::Ended(_) => {}
            Frame::Delta(frame) => panic!("{what}: nothing may reach {}, got {frame}", self.root),
        }
    }

    /// Reads deltas until those read so far satisfy `done`; answers them all.
    pub async fn collect_until<F>(&mut self, what: &str, done: F) -> Vec<Value>
    where
        F: Fn(&[Value]) -> bool,
    {
        let deadline = tokio::time::Instant::now() + PUSH_TIMEOUT;
        let mut seen = Vec::new();
        while !done(&seen) {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match self.next(remaining).await {
                Some(delta) => seen.push(delta),
                None => panic!(
                    "{what}: never held on {}; seen: {}",
                    self.root,
                    serde_json::to_string(&seen).unwrap_or_default()
                ),
            }
        }
        seen
    }

    /// Nothing arrives over the quiet window.
    pub async fn silence(&mut self, what: &str) {
        if let Some(delta) = self.next(QUIET_WINDOW).await {
            panic!("{what}: no delta expected on {}, got {delta}", self.root);
        }
    }

    /// Every delta that arrives over the quiet window, or until the stream
    /// ends — an end is not a failure here.
    pub async fn rest(&mut self) -> Vec<Value> {
        let mut deltas = Vec::new();
        while let Frame::Delta(frame) = self.read(QUIET_WINDOW).await {
            deltas.push(frame[self.root].clone());
        }
        deltas
    }

    /// Every delta that arrives over the quiet window.
    pub async fn drain(&mut self) -> Vec<Value> {
        let mut deltas = Vec::new();
        while let Some(delta) = self.next(QUIET_WINDOW).await {
            deltas.push(delta);
        }
        deltas
    }
}

/// Every UUID a value names, wherever it sits in it.
fn ids_in(value: &Value) -> Vec<Uuid> {
    let text = value.to_string();
    let mut ids = Vec::new();
    let mut rest = text.as_str();
    while rest.len() >= 36 {
        match rest
            .get(..36)
            .and_then(|candidate| Uuid::parse_str(candidate).ok())
        {
            Some(id) if rest.as_bytes()[8] == b'-' => {
                ids.push(id);
                rest = &rest[36..];
            }
            _ => {
                let next = rest.chars().next().expect("not empty");
                rest = &rest[next.len_utf8()..];
            }
        }
    }
    ids
}

/// The views of a `Reset`.
pub fn views(reset: &Value) -> Vec<Value> {
    reset["views"]
        .as_array()
        .cloned()
        .unwrap_or_else(|| panic!("a Reset carries views: {reset}"))
}

/// The view of an `Upsert` naming `id`, if the delta is one.
pub fn upsert_of(delta: &Value, id: Uuid) -> Option<&Value> {
    let is_upsert = delta["__typename"]
        .as_str()
        .is_some_and(|name| name.ends_with("Upsert"));
    (is_upsert && delta["view"]["id"] == Value::String(id.to_string())).then(|| &delta["view"])
}

/// Whether the delta is a `Remove` whose key names `id`.
pub fn removes(delta: &Value, id: Uuid) -> bool {
    delta["__typename"]
        .as_str()
        .is_some_and(|name| name.ends_with("Remove"))
        && delta["key"].to_string().contains(&id.to_string())
}

/// The view of `id` in a `Reset`, if there.
pub fn in_reset(reset: &Value, id: Uuid) -> Option<Value> {
    views(reset)
        .into_iter()
        .find(|view| view["id"] == Value::String(id.to_string()))
}

/// How a WebSocket subscription to `document` opens, as text, every id of
/// `ids` blanked: two subscriptions refused alike read the same.
pub async fn ws_opening(
    ctx: &TestContext,
    passport: &Passport,
    document: &str,
    ids: &[Uuid],
) -> String {
    let outcome = match WsSubscription::open(&ctx.base_url, passport, document).await {
        Err(refused) => format!("refused at open: {refused}"),
        Ok(mut ws) => match ws.next_data_outcome(PUSH_TIMEOUT).await {
            Ok(data) => format!("data: {data}"),
            Err(error) => format!("error: {error}"),
        },
    };
    ids.iter()
        .fold(outcome, |text, id| text.replace(&id.to_string(), "<id>"))
}
