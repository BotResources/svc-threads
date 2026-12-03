//! **T45 — Fork refusals.**
//!
//! > Thread O has owner A and messages M1, M2; thread Q has a message N. Each
//! > of these fork commands is refused with the code named and creates no
//! > thread, no message and no event: a thread_id that is not a UUIDv7
//! > (ID_NOT_UUIDV7); a thread_id equal to O's (KEY_REUSED); an empty title
//! > (TITLE_EMPTY); a title of 201 characters (TITLE_TOO_LONG); an owner
//! > unknown to the roster (USER_UNKNOWN); a member who left the roster
//! > (USER_UNKNOWN); an origin id that does not exist (THREAD_NOT_FOUND); the
//! > message N of Q named on origin O (MESSAGE_NOT_FOUND); a message of O
//! > erased beforehand (MESSAGE_NOT_FOUND). A fork of O at M2 without owner and
//! > without member is confirmed: the fork has no owner and no member. Thread
//! > L holds 10,001 completed messages: a fork of L at its last message
//! > including it is refused FORK_TOO_LARGE, naming the limit and the number; a
//! > fork of L at its last message not including it is confirmed and holds
//! > 10,000 messages.
//!
//! Readings the scenario makes explicit:
//!
//! - **The refusal's params** are those the fork offer names:
//!   `TITLE_TOO_LONG` (`max_chars`, `chars`), `USER_UNKNOWN` (`user_ids`),
//!   `THREAD_NOT_FOUND` (`origin_thread_id`), `FORK_TOO_LARGE`
//!   (`max_messages`, `messages`). Every refusal names the command,
//!   `thread.fork` and the fork's id.
//! - **"Creates no thread, no message and no event"**: nobody reads the fork,
//!   no members entry, no fact of it, the fact log and Threads' store as they
//!   were — O included, when the fork reuses O's id — and, over the quiet
//!   window, no `thread.forked` event caused by a refused command or naming a
//!   refused fork.
//! - **The order of the refusals** (the oracle's addition, from the fork
//!   offer, which judges "in this order: ID_NOT_UUIDV7; KEY_REUSED;
//!   TITLE_EMPTY; TITLE_TOO_LONG; USER_UNKNOWN; THREAD_NOT_FOUND;
//!   MESSAGE_NOT_FOUND; FORK_TOO_LARGE"): a command with two faults is refused
//!   with the earlier code.
//! - **"The fork has no owner and no member"** is read on its members entry
//!   (no owner, no user) and on its reads: no person reads it, while a runner
//!   reads its two copies.
//! - **The 10,001 messages** are built through the real command path, as
//!   user messages of A, published 64 at a time; their confirmations are
//!   awaited together, and the list read back holds 10,001 COMPLETED
//!   messages. That test runs on its own: storing them takes minutes.
//!
//! Channels: the answers (4); the forks and their messages as members and a
//! runner read them (2); the members entries, the `thread.forked` events (4);
//! the fact log and the store.

mod common;

use std::collections::BTreeSet;

use br_util_nats_fabric::Revision;
use std::time::Duration;

use common::content::text;
use common::flows::{
    command, context, conversation_of, create_thread, erase_confirmed, erasure_of, fork,
    fork_confirmed, fork_of, fork_refused, fork_view, message_ids, messages, say, sorted, store,
    turn_ids, user_message, uuid_of,
};
use common::forked::ForkedEvents;
use common::{PUSH_TIMEOUT, QUIET_WINDOW, TestContext, eventually, facts, store as stored};
use contract_threads::{FORK_MAX_MESSAGES, ForkThread, MessageStatus, ReasonCode, fork_copy_id};
use futures_util::StreamExt as _;
use serde_json::{Value, json};
use uuid::Uuid;

/// How long storing L's messages, and forking ten thousand of them, may take.
const BULK_TIMEOUT: Duration = Duration::from_secs(600);
/// How many of L's stores are in flight at once.
const IN_FLIGHT: usize = 64;

/// One fork command, the code it is refused with and the params that refusal
/// names.
struct Refused {
    fork: ForkThread,
    code: ReasonCode,
    params: Vec<(&'static str, Value)>,
    what: &'static str,
}

impl Refused {
    fn new(fork: ForkThread, code: ReasonCode, what: &'static str) -> Self {
        Self {
            fork,
            code,
            params: Vec::new(),
            what,
        }
    }

    fn naming(mut self, key: &'static str, value: Value) -> Self {
        self.params.push((key, value));
        self
    }
}

/// Sends `case`, refused with its code and params, creating nothing: nobody
/// reads the fork, no members entry, no fact of it, no fact at all, no row of
/// the store. Answers the command's id.
async fn refused_creating_nothing(
    ctx: &TestContext,
    reader: &common::Person,
    case: &Refused,
) -> Uuid {
    let what = case.what;
    let fork = case.fork.thread_id;
    let facts_before = facts::count(&ctx.pool).await;
    let snapshot = stored::snapshot(&ctx.pool).await;
    let held_before = fork_view(ctx, &reader.passport, fork).await;
    let published_before = published(ctx, fork).await;
    let sent = command(ctx, &case.fork).await;
    let refused = fork_refused(ctx, sent, &case.fork, case.code, what).await;
    for (key, value) in &case.params {
        assert_eq!(&refused.params[*key], value, "{what}: {key} in {refused:?}");
    }
    assert_eq!(
        facts::count(&ctx.pool).await,
        facts_before,
        "{what}: no fact"
    );
    assert_eq!(
        stored::snapshot(&ctx.pool).await,
        snapshot,
        "{what}: no row of the store changes"
    );
    assert_eq!(
        fork_view(ctx, &reader.passport, fork).await,
        held_before,
        "{what}: the thread under that id is as it was"
    );
    tokio::time::sleep(QUIET_WINDOW).await;
    assert_eq!(
        published(ctx, fork).await,
        published_before,
        "{what}: the members, resources and summary entries under that id are as they were"
    );
    if held_before.is_null() {
        assert_eq!(
            published_before,
            [None, None, None],
            "{what}: no members, resources nor summary entry"
        );
        assert!(
            facts::of(&ctx.pool, "thread", fork).await.is_empty(),
            "{what}: no fact of the fork"
        );
    }
    sent
}

/// The revisions of `thread`'s members, resources and summary entries, each
/// `None` when unpublished.
async fn published(ctx: &TestContext, thread: Uuid) -> [Option<Revision>; 3] {
    [
        ctx.members_entry(thread)
            .await
            .map(|(_, revision)| revision),
        ctx.resources_entry(thread)
            .await
            .map(|(_, revision)| revision),
        ctx.summary_entry(thread)
            .await
            .map(|(_, revision)| revision),
    ]
}

/// No `thread.forked` event, over the quiet window, caused by one of `sent`
/// or naming one of `forks`.
async fn no_forked_event(events: &ForkedEvents, sent: &[Uuid], forks: &[Uuid], what: &str) {
    tokio::time::sleep(QUIET_WINDOW).await;
    for event in events.all() {
        assert!(
            !event
                .causation_id
                .is_some_and(|cause| sent.contains(&cause)),
            "{what}: a refused fork publishes no event: {event:?}"
        );
        assert!(
            !forks.contains(&event.payload.thread_id),
            "{what}: no event names a refused fork: {event:?}"
        );
    }
}

/// Waits, up to [`BULK_TIMEOUT`], for the first answer to `command`.
async fn answered_within_bulk(ctx: &TestContext, command: Uuid, what: &str) {
    let answered = br_test_harness::wait_until(BULK_TIMEOUT, || async {
        !ctx.answers.for_command(command).is_empty()
    })
    .await;
    assert!(answered, "{what}: no answer within {BULK_TIMEOUT:?}");
}

fn ids(views: &[Value]) -> Vec<Uuid> {
    views.iter().map(|view| uuid_of(&view["id"])).collect()
}

#[tokio::test]
#[ignore = "real-infra e2e: needs Postgres (E2E_PG_ADMIN_URL), nats-server, the nats CLI and minio on PATH"]
async fn t45_a_refused_fork_names_its_code_and_creates_nothing() {
    // Given O, owned by A, with M1 and M2, and a message of O erased
    // beforehand; Q with its message N; G, who left the roster; the
    // thread.forked events.
    let ctx = TestContext::setup().await;
    let a = ctx.enrol("ada").await;
    let g = ctx.enrol("gina").await;
    ctx.retract(&g).await;
    let events = ForkedEvents::bind(&ctx.nats).await;
    let o = create_thread(&ctx, Some(&a), &[]).await;
    let m1_block = text("first");
    let m1_block_id = m1_block.id().as_uuid();
    let m1 = store(
        &ctx,
        user_message(o, a.id, vec![m1_block]),
        MessageStatus::Completed,
    )
    .await;
    let m2 = say(&ctx, o, &a, "second").await;
    let m3 = say(&ctx, o, &a, "erased before any fork").await;
    let erase = erasure_of(o, m3, true, Some(a.id));
    let erased = command(&ctx, &erase).await;
    erase_confirmed(&ctx, erased, &erase, "erasing M3").await;
    assert_eq!(message_ids(&ctx, &a.passport, o).await, vec![m1, m2]);
    let q = create_thread(&ctx, Some(&a), &[]).await;
    let n = say(&ctx, q, &a, "on Q").await;
    // And a user nobody enrolled, and a thread nobody created.
    let (never, nowhere) = (Uuid::now_v7(), Uuid::now_v7());
    let at_m2 = || fork_of(o, m2, true, Some(a.id), &[]);
    let with = |change: &dyn Fn(&mut ForkThread)| {
        let mut fork = at_m2();
        change(&mut fork);
        fork
    };

    // When each of these forks is sent, each with one fault.
    let cases = vec![
        Refused::new(
            with(&|fork| fork.thread_id = Uuid::new_v4()),
            ReasonCode::IdNotUuidV7,
            "a thread_id that is not a UUIDv7",
        ),
        Refused::new(
            with(&|fork| fork.thread_id = o),
            ReasonCode::KeyReused,
            "a thread_id equal to O's",
        ),
        Refused::new(
            with(&|fork| fork.title = Some(String::new())),
            ReasonCode::TitleEmpty,
            "an empty title",
        ),
        Refused::new(
            with(&|fork| fork.title = Some("é".repeat(201))),
            ReasonCode::TitleTooLong,
            "a title of 201 characters",
        )
        .naming("max_chars", json!(200))
        .naming("chars", json!(201)),
        Refused::new(
            with(&|fork| fork.owner_id = Some(never)),
            ReasonCode::UserUnknown,
            "an owner unknown to the roster",
        )
        .naming("user_ids", json!([never])),
        Refused::new(
            with(&|fork| fork.user_ids = vec![g.id]),
            ReasonCode::UserUnknown,
            "a member who left the roster",
        )
        .naming("user_ids", json!([g.id])),
        Refused::new(
            with(&|fork| fork.origin_thread_id = nowhere),
            ReasonCode::ThreadNotFound,
            "an origin that does not exist",
        )
        .naming("origin_thread_id", json!(nowhere)),
        Refused::new(
            with(&|fork| fork.message_id = n),
            ReasonCode::MessageNotFound,
            "the message N of Q, named on O",
        ),
        Refused::new(
            with(&|fork| fork.message_id = m3),
            ReasonCode::MessageNotFound,
            "a message of O erased beforehand",
        ),
        Refused::new(
            with(&|fork| fork.message_id = m1_block_id),
            ReasonCode::MessageNotFound,
            "the id of M1's text block, which is no message",
        ),
        // And, two faults at once, the earlier code in the offer's order.
        Refused::new(
            with(&|fork| {
                fork.thread_id = Uuid::new_v4();
                fork.title = Some(String::new());
            }),
            ReasonCode::IdNotUuidV7,
            "an id not a UUIDv7, and an empty title",
        ),
        Refused::new(
            with(&|fork| {
                fork.thread_id = o;
                fork.origin_thread_id = nowhere;
            }),
            ReasonCode::KeyReused,
            "O's id, and an origin that does not exist",
        ),
        Refused::new(
            with(&|fork| {
                fork.thread_id = o;
                fork.title = Some(String::new());
            }),
            ReasonCode::KeyReused,
            "O's id, and an empty title",
        ),
        Refused::new(
            with(&|fork| {
                fork.title = Some(String::new());
                fork.owner_id = Some(never);
            }),
            ReasonCode::TitleEmpty,
            "an empty title, and an unknown owner",
        ),
        Refused::new(
            with(&|fork| {
                fork.title = Some("é".repeat(201));
                fork.owner_id = Some(never);
            }),
            ReasonCode::TitleTooLong,
            "a 201-character title, and an unknown owner",
        ),
        Refused::new(
            with(&|fork| {
                fork.owner_id = Some(never);
                fork.origin_thread_id = nowhere;
            }),
            ReasonCode::UserUnknown,
            "an unknown owner, and an origin that does not exist",
        ),
        Refused::new(
            with(&|fork| {
                fork.origin_thread_id = nowhere;
                fork.message_id = n;
            }),
            ReasonCode::ThreadNotFound,
            "an origin that does not exist, and a message of Q",
        ),
    ];
    // Then each is refused with its code, creating no thread, no message and
    // no event.
    let mut sent = Vec::new();
    for case in &cases {
        sent.push(refused_creating_nothing(&ctx, &a, case).await);
    }
    let refused_forks: Vec<Uuid> = cases
        .iter()
        .map(|case| case.fork.thread_id)
        .filter(|fork| *fork != o)
        .collect();
    no_forked_event(&events, &sent, &refused_forks, "the refused forks").await;
    // And O is as it was: its two messages.
    assert_eq!(message_ids(&ctx, &a.passport, o).await, vec![m1, m2]);

    // When O is forked at M2 without owner and without member.
    let bare = fork_of(o, m2, true, None, &[]);
    let f = fork(&ctx, bare).await;
    // Then (4) it is confirmed, and its members entry names no owner and no
    // user.
    let members = ctx.published_members(f).await.expect("the fork's entry");
    assert_eq!((members.owner_id, members.users), (None, Vec::new()));
    // And (2) no person reads it; a runner reads its two copies.
    assert_eq!(fork_view(&ctx, &a.passport, f).await, Value::Null);
    let runner = ctx.service_account(true);
    let conversation = conversation_of(&context(&ctx, &runner.passport, f, None).await);
    assert_eq!(
        turn_ids(&conversation),
        vec![fork_copy_id(f, m1), fork_copy_id(f, m2)]
    );

    events.stop().await;
    ctx.teardown().await;
}

#[tokio::test]
#[ignore = "real-infra e2e: needs Postgres (E2E_PG_ADMIN_URL), nats-server, the nats CLI and minio on PATH; stores 10,001 messages (minutes)"]
async fn t45_a_fork_copies_at_most_ten_thousand_messages() {
    const STORED: usize = FORK_MAX_MESSAGES + 1;
    // Given L, owned by A; the thread.forked events.
    let ctx = TestContext::setup().await;
    let a = ctx.enrol("ada").await;
    let events = ForkedEvents::bind(&ctx.nats).await;
    let l = create_thread(&ctx, Some(&a), &[]).await;
    // And 10,001 completed messages of A on L, sent through the command path
    // 64 at a time, their confirmations awaited together.
    let stores: Vec<_> = (0..STORED)
        .map(|n| user_message(l, a.id, vec![text(&format!("message {n} of L"))]))
        .collect();
    let stored_ids: Vec<Uuid> = stores.iter().map(|store| store.message_id).collect();
    let sent: BTreeSet<Uuid> = futures_util::stream::iter(&stores)
        .map(|store| command(&ctx, store))
        .buffer_unordered(IN_FLIGHT)
        .collect()
        .await;
    assert_eq!(sent.len(), STORED);
    let all_answered = br_test_harness::wait_until(BULK_TIMEOUT, || async {
        ctx.answers.answered_among(&sent) == STORED
    })
    .await;
    assert!(
        all_answered,
        "L's {STORED} stores are answered within {BULK_TIMEOUT:?}: {} are",
        ctx.answers.answered_among(&sent)
    );
    let l_views = messages(&ctx, &a.passport, l).await;
    assert_eq!(l_views.len(), STORED, "L holds 10,001 messages");
    assert!(
        l_views.iter().all(|view| view["status"] == "COMPLETED"),
        "each one COMPLETED"
    );
    let l_ids = ids(&l_views);
    assert_eq!(sorted(&l_ids), sorted(&stored_ids));
    let last = *l_ids.last().expect("L's last message");

    // When L is forked at its last message, including it.
    let too_large = fork_of(l, last, true, Some(a.id), &[]);
    let facts_before = facts::count(&ctx.pool).await;
    let snapshot = stored::snapshot(&ctx.pool).await;
    let refused = command(&ctx, &too_large).await;
    answered_within_bulk(&ctx, refused, "the fork of 10,001 messages").await;
    // Then (4) it is refused FORK_TOO_LARGE, naming the limit and the number.
    let answer = fork_refused(
        &ctx,
        refused,
        &too_large,
        ReasonCode::ForkTooLarge,
        "the fork of 10,001 messages",
    )
    .await;
    assert_eq!(
        (
            answer.params["max_messages"].clone(),
            answer.params["messages"].clone()
        ),
        (json!(FORK_MAX_MESSAGES), json!(STORED)),
        "{answer:?}"
    );
    // And it creates nothing.
    assert_eq!(facts::count(&ctx.pool).await, facts_before, "no fact");
    assert_eq!(stored::snapshot(&ctx.pool).await, snapshot, "no row");
    assert_eq!(
        fork_view(&ctx, &a.passport, too_large.thread_id).await,
        Value::Null
    );
    assert_eq!(
        published(&ctx, too_large.thread_id).await,
        [None, None, None],
        "no members, resources nor summary entry"
    );
    no_forked_event(
        &events,
        &[refused],
        &[too_large.thread_id],
        "the fork too large",
    )
    .await;

    // When L is forked at its last message, including it, with an owner
    // unknown to the roster — two faults.
    let never = Uuid::now_v7();
    let unknown_owner = fork_of(l, last, true, Some(never), &[]);
    let refused_owner = command(&ctx, &unknown_owner).await;
    answered_within_bulk(&ctx, refused_owner, "an unknown owner, on L").await;
    // Then it is refused USER_UNKNOWN, judged before the size, creating
    // nothing.
    let answer = fork_refused(
        &ctx,
        refused_owner,
        &unknown_owner,
        ReasonCode::UserUnknown,
        "an unknown owner, and 10,001 messages",
    )
    .await;
    assert_eq!(answer.params["user_ids"], json!([never]), "{answer:?}");
    assert_eq!(
        published(&ctx, unknown_owner.thread_id).await,
        [None, None, None]
    );
    no_forked_event(
        &events,
        &[refused_owner],
        &[unknown_owner.thread_id],
        "an unknown owner, on L",
    )
    .await;

    // When L is forked at its last message, not including it.
    let within = fork_of(l, last, false, Some(a.id), &[]);
    let f = within.thread_id;
    let confirmed = command(&ctx, &within).await;
    answered_within_bulk(&ctx, confirmed, "the fork of 10,000 messages").await;
    // Then (4) it is confirmed.
    fork_confirmed(&ctx, confirmed, &within, "the fork of 10,000 messages").await;
    // And (2) it holds 10,000 messages: the copies of L's, the last one left
    // out, in L's order.
    let expected: Vec<Uuid> = l_ids[..FORK_MAX_MESSAGES]
        .iter()
        .map(|id| fork_copy_id(f, *id))
        .collect();
    assert_eq!(message_ids(&ctx, &a.passport, f).await, expected);
    facts::assert_fork_created(
        &ctx.pool,
        f,
        l,
        last,
        false,
        FORK_MAX_MESSAGES,
        "the fork of 10,000 messages",
    )
    .await;
    // And (4) its thread.forked event names the 10,000 messages copied, in
    // L's order.
    eventually("the fork's event", PUSH_TIMEOUT, || async {
        !events.naming(f).is_empty()
    })
    .await;
    let named = events.naming(f);
    assert_eq!(named.len(), 1, "one event for the fork");
    assert_eq!(
        named[0].payload.copied_message_ids,
        l_ids[..FORK_MAX_MESSAGES].to_vec(),
        "the origin's copied messages, in L's order"
    );
    assert!(!named[0].payload.including);

    events.stop().await;
    ctx.teardown().await;
}
