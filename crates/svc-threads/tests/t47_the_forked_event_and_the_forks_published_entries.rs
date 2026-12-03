//! **T47 — The forked event and the fork's published entries.**
//!
//! > Thread O has resources {kms:[k1]} and messages M1, M2, M3 (M3
//! > STREAMING). The harness forks O at M3, including it, as F with owner B,
//! > member C and title "T": the command is confirmed under its id by
//! > thread.confirmed with command_type thread.fork, and exactly one
//! > thread.forked event is published, caused by the command, carrying F, O,
//! > M3, including true, owner B and the copied message ids [M1, M2] in that
//! > order. The KV holds threads.members.F = {owner B, users [B, C]},
//! > threads.resources.F = {kms:[k1]} and threads.thread_summary.F with title
//! > "T", status OPEN, no parent; O's three entries are unchanged. The same
//! > command redelivered under the same id changes nothing and re-publishes
//! > the same confirmation and the same event. A fork refused
//! > MESSAGE_NOT_FOUND publishes thread.refused and no thread.forked event. A
//! > fork without owner publishes an event without owner_id.
//!
//! The event is `integration.evt.threads.thread.forked.v1`
//! (`contract_threads::ThreadForked`), read on the contract's coordinates
//! (`common::forked`).
//!
//! Readings the scenario makes explicit:
//!
//! - **"Exactly one … caused by the command"**: over the quiet window, the
//!   events whose metadata names the command as their cause, and the events
//!   naming F, are the same single event.
//! - **"Re-publishes the same confirmation and the same event"**: the engine
//!   re-publishes under the first message id, which the broker drops inside
//!   its duplicate window (T24). The scenario shortens `INTEGRATION_EVT`'s
//!   window to one second and redelivers past it: the capture then holds the
//!   confirmation twice and the event twice, each pair identical — the event
//!   under the same event id.
//! - **"Changes nothing"**: the store and the fact log as they were, and F's
//!   three entries keep their revisions.
//! - **"O's three entries are unchanged"**: they keep the revisions they had
//!   before the fork.
//! - **"An event without owner_id"**: the key is absent from the payload as
//!   published, not `null`.
//!
//! Readings beyond the gesture, from the offers:
//!
//! - **The published language is exact.** The event's payload, as published,
//!   holds exactly the keys the forked offer names (`owner_id` only when there
//!   is an owner); F's summary entry holds exactly the keys the summary offer
//!   names for a titled, unresolved thread without parent — a fork adds no key
//!   of its own to it.
//! - **The envelope.** `thread.forked` is enveloped as Threads envelopes its
//!   confirmations: its `event_type` is the confirmation's, the fact `forked`
//!   in place of `confirmed`, and its `version` is the confirmation's, 1. (The
//!   offer spells the type `threads.thread.forked`; the scenario compares with
//!   what the bus carries for `thread.confirmed` rather than with a literal.)
//!
//! Channels: the answers and the `thread.forked` events (4); the members,
//! resources and summary entries (4); the store and the fact log.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use br_util_nats_fabric::{KvKey, Revision};
use common::content::reply;
use common::flows::{
    ai, answer, await_members_equal, command, create, creation, fork_confirmed, fork_of,
    fork_refused, open_stream, redeliver, say,
};
use common::forked::{Forked, ForkedEvents};
use common::{PUSH_TIMEOUT, QUIET_WINDOW, TestContext, eventually, facts, store as stored};
use contract_threads::{ReasonCode, ThreadForked, ThreadStatus};
use serde_json::Value;
use uuid::Uuid;

const DUPLICATE_WINDOW: Duration = Duration::from_secs(1);

/// The keys of a JSON object.
fn keys_of(value: &Value) -> BTreeSet<String> {
    value
        .as_object()
        .unwrap_or_else(|| panic!("a JSON object: {value}"))
        .keys()
        .cloned()
        .collect()
}

fn keys(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| name.to_string()).collect()
}

/// The revisions of `thread`'s members, resources and summary entries, once
/// their relays had the quiet window to write anything still owed.
async fn published_revisions(ctx: &TestContext, thread: Uuid) -> Vec<Revision> {
    tokio::time::sleep(QUIET_WINDOW).await;
    vec![
        ctx.members_entry(thread).await.expect("members entry").1,
        ctx.resources_entry(thread)
            .await
            .expect("resources entry")
            .1,
        ctx.summary_entry(thread).await.expect("summary entry").1,
    ]
}

/// The `thread.forked` events `command` caused, once at least `n` are there
/// and the quiet window has passed.
async fn caused(events: &ForkedEvents, command: Uuid, n: usize, what: &str) -> Vec<Forked> {
    eventually(what, PUSH_TIMEOUT, || async {
        events.caused_by(command).len() >= n
    })
    .await;
    tokio::time::sleep(QUIET_WINDOW).await;
    events.caused_by(command)
}

#[tokio::test]
#[ignore = "real-infra e2e: needs Postgres (E2E_PG_ADMIN_URL), nats-server, the nats CLI and minio on PATH"]
async fn t47_a_confirmed_fork_publishes_one_forked_event_and_the_forks_entries() {
    // Given A, B, C; the broker's duplicate window on events shortened; the
    // thread.forked events.
    let ctx = TestContext::setup().await;
    ctx.shorten_event_duplicate_window(DUPLICATE_WINDOW).await;
    let (a, b, c) = (
        ctx.enrol("ada").await,
        ctx.enrol("bob").await,
        ctx.enrol("cleo").await,
    );
    let events = ForkedEvents::bind(&ctx.nats).await;
    let analyst = ai("a1", "Analyst");
    // And O, owned by A, with resources {kms:[k1]}, and M1, M2, M3 (M3
    // STREAMING).
    let mut origin = creation(Some(a.id), &[]);
    origin.resources = BTreeMap::from([("kms".to_string(), vec!["k1".to_string()])]);
    let o = create(&ctx, origin).await;
    let m1 = say(&ctx, o, &a, "What were the Q3 figures?").await;
    let m2 = answer(&ctx, o, analyst.clone(), reply("Revenue was 42.")).await;
    let m3 = open_stream(&ctx, o, analyst.clone()).await;
    // And O's three entries, as published.
    let o_published = published_revisions(&ctx, o).await;

    // When the harness forks O at M3, including it, as F with owner B, member
    // C and title "T".
    let mut at_m3 = fork_of(o, m3, true, Some(b.id), &[c.id]);
    at_m3.title = Some("T".to_string());
    let f = at_m3.thread_id;
    let sent = command(&ctx, &at_m3).await;

    // Then (4) the command is confirmed under its id by thread.confirmed with
    // command_type thread.fork.
    let confirmed = fork_confirmed(&ctx, sent, &at_m3, "the fork").await;
    // And exactly one thread.forked event is published, caused by the
    // command, carrying F, O, M3, including true, owner B and [M1, M2].
    let forked = caused(&events, sent, 1, "the fork's event").await;
    assert_eq!(forked.len(), 1, "exactly one event: {forked:?}");
    assert_eq!(events.naming(f), forked, "the one event naming F");
    assert_eq!(
        forked[0].payload,
        ThreadForked {
            thread_id: f,
            origin_thread_id: o,
            message_id: m3,
            including: true,
            owner_id: Some(b.id),
            copied_message_ids: vec![m1, m2],
        }
    );
    // And the payload as published holds exactly the offer's keys.
    assert_eq!(
        keys_of(&forked[0].raw_payload),
        keys(&[
            "thread_id",
            "origin_thread_id",
            "message_id",
            "including",
            "owner_id",
            "copied_message_ids"
        ]),
        "{}",
        forked[0].raw_payload
    );
    // And its envelope is named as the command's confirmation is named: the
    // same service and noun, the fact `forked`, the same version, 1.
    let confirmations = ctx.answers.envelopes_for(sent);
    let (confirmed_type, confirmed_version) = confirmations
        .first()
        .cloned()
        .expect("the confirmation's envelope");
    assert!(
        confirmed_type.ends_with("thread.confirmed"),
        "a confirmation's event_type: {confirmed_type}"
    );
    assert_eq!(
        (forked[0].event_type.clone(), forked[0].version),
        (
            confirmed_type.replace("thread.confirmed", "thread.forked"),
            confirmed_version
        ),
        "thread.forked is enveloped as thread.confirmed is"
    );
    assert_eq!(forked[0].version, 1);
    // And the KV holds F's members — owner B, users B and C —, its resources
    // {kms:[k1]}, and its summary: title "T", OPEN, no parent.
    await_members_equal(&ctx, f, Some(b.id), &[b.id, c.id], "F's members entry").await;
    let (resources, _) = ctx
        .resources_until(f, "F's resources entry", |entry| {
            !entry.resources.is_empty()
        })
        .await;
    assert_eq!(
        resources.resources,
        BTreeMap::from([("kms".to_string(), vec!["k1".to_string()])])
    );
    eventually("F's summary entry", PUSH_TIMEOUT, || async {
        ctx.summary_entry(f).await.is_some()
    })
    .await;
    let (summary, _) = ctx.summary_entry(f).await.expect("waited above");
    assert_eq!(summary.thread_id, f);
    assert_eq!(summary.title.as_deref(), Some("T"), "{summary:?}");
    assert_eq!(summary.status, ThreadStatus::Open, "{summary:?}");
    assert_eq!(
        (summary.parent_thread_id, summary.origin_block_id),
        (None, None),
        "no parent: {summary:?}"
    );
    // And the summary entry as published holds exactly the offer's keys for
    // an untitled-no-more, unresolved thread without parent: no fork origin
    // was added to it.
    let raw_summary: Value = serde_json::from_slice(
        &ctx.nats
            .pl_get_raw(
                &KvKey::new(contract_threads::summary::summary_key(f))
                    .expect("a summary key is a valid KV key"),
            )
            .await
            .expect("F's summary entry"),
    )
    .expect("a JSON summary");
    assert_eq!(
        keys_of(&raw_summary),
        keys(&[
            "thread_id",
            "title",
            "status",
            "created_at",
            "last_activity_at"
        ]),
        "{raw_summary}"
    );
    // And O's three entries are unchanged.
    assert_eq!(published_revisions(&ctx, o).await, o_published);

    // When the bus delivers the same command again under its id, past the
    // broker's duplicate window.
    let f_published = published_revisions(&ctx, f).await;
    let facts_before = facts::count(&ctx.pool).await;
    let snapshot = stored::snapshot(&ctx.pool).await;
    tokio::time::sleep(DUPLICATE_WINDOW + Duration::from_millis(500)).await;
    redeliver(&ctx, sent, &at_m3).await;
    // Then the same confirmation is published again…
    eventually("the confirmation, again", PUSH_TIMEOUT, || async {
        ctx.answers.for_command(sent).len() >= 2
    })
    .await;
    let answers = ctx.answers.for_command(sent);
    assert_eq!(answers.len(), 2, "{answers:?}");
    assert_eq!(answers[0], answers[1], "the stored answer, not a new one");
    assert_eq!(
        answers[0],
        common::commands::Answer::ThreadConfirmed(confirmed)
    );
    // …and the same event, under its first id.
    let again = caused(&events, sent, 2, "the fork's event, again").await;
    assert_eq!(again.len(), 2, "{again:?}");
    assert_eq!(again[0], again[1], "the same event, re-published");
    assert_eq!(again[0], forked[0]);
    // And nothing changes: the store, the fact log, F's and O's entries.
    assert_eq!(facts::count(&ctx.pool).await, facts_before, "no fact");
    assert_eq!(stored::snapshot(&ctx.pool).await, snapshot, "no row");
    assert_eq!(published_revisions(&ctx, f).await, f_published);
    assert_eq!(published_revisions(&ctx, o).await, o_published);

    // When a fork of O names a message O does not hold.
    let unknown = fork_of(o, Uuid::now_v7(), true, Some(b.id), &[]);
    let refused = command(&ctx, &unknown).await;
    // Then thread.refused MESSAGE_NOT_FOUND is published, and no
    // thread.forked event.
    fork_refused(
        &ctx,
        refused,
        &unknown,
        ReasonCode::MessageNotFound,
        "a fork at a message O does not hold",
    )
    .await;
    tokio::time::sleep(QUIET_WINDOW).await;
    assert!(events.caused_by(refused).is_empty(), "no event for it");
    assert!(
        events.naming(unknown.thread_id).is_empty(),
        "no event names it"
    );

    // When a fork of O at M2 is taken without owner, with member C.
    let ownerless = fork_of(o, m2, true, None, &[c.id]);
    let sent = command(&ctx, &ownerless).await;
    fork_confirmed(&ctx, sent, &ownerless, "the fork without owner").await;
    // Then its event carries no owner_id.
    let forked = caused(&events, sent, 1, "the ownerless fork's event").await;
    assert_eq!(forked.len(), 1, "{forked:?}");
    assert_eq!(
        keys_of(&forked[0].raw_payload),
        keys(&[
            "thread_id",
            "origin_thread_id",
            "message_id",
            "including",
            "copied_message_ids"
        ]),
        "no owner_id key: {}",
        forked[0].raw_payload
    );
    assert_eq!(
        forked[0].payload,
        ThreadForked {
            thread_id: ownerless.thread_id,
            origin_thread_id: o,
            message_id: m2,
            including: true,
            owner_id: None,
            copied_message_ids: vec![m1, m2],
        }
    );

    events.stop().await;
    ctx.teardown().await;
}
