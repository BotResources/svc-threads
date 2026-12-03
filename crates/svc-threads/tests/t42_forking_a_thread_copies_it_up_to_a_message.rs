//! **T42 — Forking a thread copies it up to a message.**
//!
//! > Thread O has owner A, member B, a title, resources {kms:[k1],
//! > documents:[d1,d2]}, B's read mark, and six messages in order: user
//! > message M1 by A, completed AI message M2, user message M3 by B later
//! > edited, AI message M4, user message M5 by A later deleted by A, AI message
//! > M6 still STREAMING. The harness forks O at M4, including it, as thread F
//! > with owner B, no other member and title "Fork": confirmed. F is OPEN, not
//! > resolved, without parent, names O and M4 as its origin, its only member is
//! > B, A cannot read it, and it has no read mark. F's resources equal O's. F's
//! > messages are four copies, in O's order, of M1 to M4: same authors (M1's
//! > author A is not a member of F), same Job ids, statuses, created_at and
//! > edited_at, same entries and blocks content; none has an id of O. B reads F
//! > and stores a new message in it: it comes after the copies. O is
//! > unchanged: same version, same six messages, same members, same read mark,
//! > same last activity. A second fork F2 of O at M4, not including it, with
//! > owner A holds copies of M1 to M3 only. A fork F3 at M6 including it holds
//! > copies of M1 to M5, M5 copied as deleted without content, and no copy of
//! > the STREAMING M6. A fork F4 at M1 not including it holds no message. O is
//! > resolved, then closed COMPLETED: a fork of O at M2 is still confirmed, born
//! > OPEN and not resolved. The thread facts of each fork hold one Created fact
//! > carrying the origin, the named message, whether it was included and the
//! > number of messages copied, and no message fact exists for a copied
//! > message.
//!
//! The command is `integration.cmd.threads.thread.fork.v1`
//! (`contract_threads::ForkThread`), answered by `thread.confirmed` with
//! `command_type` `thread.fork` naming the fork. The fork's origin is read on
//! `ThreadView.forkedFromThreadId` / `forkedFromMessageId`
//! (`common::constants::FORK_FIELDS`).
//!
//! Readings of the gesture's sentences:
//!
//! - **"Same entries and blocks content".** A copy must read, to the member
//!   who reads both, as its origin with every id of a copied object (message,
//!   entry, block, citation, annotation, attached artifact) replaced by the
//!   contract's `fork_copy_id(F, id)` and its thread being F
//!   (`common::copies`). A copy is a new message of F: it is at version 1.
//!   Its affordances are the origin's, read by the same member: the same
//!   decision on the same facts.
//! - **"Confirmed"**, and born: F is at version 1, and its thread facts are
//!   exactly those a creation records (`Created`, then `MembersAdded`).
//! - **"A cannot read it"** on every read surface, as T04 reads a non-member:
//!   `threadsThread`, `threadsMessages` and `threadsArtifactDownload` answer A
//!   on F exactly as on an id nobody created, opening F's live feed opens as
//!   on such an id, and F is not in A's list.
//! - **"O is unchanged".** O as A and as B read it (version, members, each
//!   one's read mark, last activity) and its six messages whole, before the
//!   first fork and after the fourth; O's three published entries keep their
//!   revisions; A, following O live, is told nothing.
//! - **The Created fact** is read under the payload keys of
//!   `common::facts::FORK_*_KEY`; and no fact carries a message's content
//!   (the specification: a fact never does).
//! - **"B reads F"** live too: following F opens on a `Reset` holding F and
//!   its copies, then the `Upsert` of B's new message.
//!
//! Readings beyond the gesture, from the specification:
//!
//! - **One `thread.forked` event per fork**, naming the message, whether it was
//!   included, the owner and the ids of the origin messages copied, in order
//!   (none for F4; the named message absent when not included).
//! - **A copied user message carries its stored time** in a runner's context
//!   (T41): its observed time is its `created_at` — the copies of M1 and M3.
//! - **"Nothing passes between the two afterwards"** (the vocabulary of a
//!   fork): changing O's title and resources, starting a child thread of O,
//!   resolving and closing O leave F as it was — its view, its messages, its
//!   published entries — and F lists no child; B editing the copy of M3 in F
//!   leaves M3 in O as it was.
//!
//! The second test is beyond the gesture: a fork copies a `CANCELLED` and a
//! `FAILED` message (one holding an interrupted response) as they are, and
//! leaves out only a message still `STREAMING`.
//!
//! Channels: the answers and the `thread.forked` events (4); F, its copies
//! and O as members read them, read marks and affordances, a runner's context
//! (2); A following O over SSE, B following their list over WebSocket and F
//! over SSE (3); the members, resources and summary entries (4); the fact
//! log.

mod common;

use std::collections::BTreeMap;

use br_core_auth::Passport;
use br_util_nats_fabric::Revision;
use common::artifacts::download_answer;
use common::content::{Streamed, carries_its_created_at, reply, text};
use common::copies::{assert_copies, comparable, ids_held_by};
use common::feed::{
    Live, THREADS_LIST, in_reset, thread_feed, threads_list_with_origin, upsert_of, views,
    ws_opening,
};
use common::flows::{
    ai, ai_message, child_threads, command, context, create, creation, deletion_of, edit_of, fork,
    fork_of, fork_view, listed, member_ids, message_confirmed, message_ids, message_view, messages,
    open_stream, page_answer, resolution_of, resources_of, say, store, thread_confirmed,
    thread_view, user_message, uuid_of,
};
use common::forked::ForkedEvents;
use common::{
    M_SET_READ_MARK, PUSH_TIMEOUT, Person, Q_THREAD, QUIET_WINDOW, TestContext, eventually, facts,
    gql, stream,
};
use contract_threads::{
    AddResourceIds, CancelMessage, CloseThread, ClosingStatus, FailMessage, MessageStatus,
    SetTitle, StreamSeal, ThreadForked, fork_copy_id,
};
use serde_json::{Value, json};
use uuid::Uuid;

/// `person` sets their read mark on `thread` at `message`.
async fn mark(ctx: &TestContext, person: &Person, thread: Uuid, message: Uuid) {
    let marked = ctx
        .run(
            &person.passport,
            M_SET_READ_MARK,
            json!({ "thread": thread, "message": message }),
        )
        .await;
    assert_eq!(
        gql::data(&marked, "threadsSetReadMark"),
        &json!({ "success": true })
    );
}

/// `thread` as `a` and `b` read it — its version, members, each one's read
/// mark, its last activity — and its messages, whole, as `b` reads them.
async fn as_read(ctx: &TestContext, a: &Person, b: &Person, thread: Uuid) -> Value {
    json!({
        "as_a": thread_view(ctx, &a.passport, thread).await,
        "as_b": thread_view(ctx, &b.passport, thread).await,
        "messages": messages(ctx, &b.passport, thread).await,
    })
}

/// A fork as its member reads it: its view with its origin, and its
/// messages, whole.
async fn fork_as_read(ctx: &TestContext, member: &Person, fork: Uuid) -> Value {
    json!({
        "view": fork_view(ctx, &member.passport, fork).await,
        "messages": messages(ctx, &member.passport, fork).await,
    })
}

/// Every read root of the human surface `passport` may attempt on `thread`,
/// as answered — the code and the data, ids blanked (T04).
async fn reads(
    ctx: &TestContext,
    passport: &Passport,
    thread: Uuid,
    artifact: Uuid,
) -> Vec<String> {
    let blank = |answer: Value| {
        format!("{:?} {}", gql::code(&answer), answer["data"])
            .replace(&thread.to_string(), "<id>")
            .replace(&artifact.to_string(), "<artifact>")
    };
    vec![
        blank(ctx.run(passport, Q_THREAD, json!({ "id": thread })).await),
        blank(page_answer(ctx, passport, thread, 10, None).await),
        blank(download_answer(ctx, passport, thread, artifact).await),
    ]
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

/// The ids of the copies, in `fork`, of `origins`.
fn copies(fork: Uuid, origins: &[Uuid]) -> Vec<Uuid> {
    origins.iter().map(|id| fork_copy_id(fork, *id)).collect()
}

fn ids(views: &[Value]) -> Vec<Uuid> {
    views.iter().map(|view| uuid_of(&view["id"])).collect()
}

/// The one `thread.forked` event naming `fork`, once published.
async fn the_forked_event(events: &ForkedEvents, fork: Uuid, what: &str) -> ThreadForked {
    eventually(what, PUSH_TIMEOUT, || async {
        !events.naming(fork).is_empty()
    })
    .await;
    tokio::time::sleep(QUIET_WINDOW).await;
    let named = events.naming(fork);
    assert_eq!(named.len(), 1, "{what}: one event per fork: {named:?}");
    named[0].payload.clone()
}

#[tokio::test]
#[ignore = "real-infra e2e: needs Postgres (E2E_PG_ADMIN_URL), nats-server, the nats CLI and minio on PATH"]
async fn t42_a_fork_copies_its_origin_up_to_a_message_and_the_origin_never_changes() {
    // Given O, owned by A with member B, titled, with resources
    // {kms:[k1], documents:[d1,d2]}; a runner; the thread.forked events.
    let ctx = TestContext::setup().await;
    let (a, b) = (ctx.enrol("ada").await, ctx.enrol("bob").await);
    let analyst = ai("a1", "Analyst");
    let runner = ctx.service_account(true);
    let events = ForkedEvents::bind(&ctx.nats).await;
    let mut origin = creation(Some(a.id), &[b.id]);
    origin.title = Some("Quarterly review".to_string());
    origin.resources = BTreeMap::from([
        ("kms".to_string(), vec!["k1".to_string()]),
        (
            "documents".to_string(),
            vec!["d1".to_string(), "d2".to_string()],
        ),
    ]);
    let o = create(&ctx, origin).await;
    // And six messages in order: M1 by A; M2, a completed AI message of a Job;
    // M3 by B; M4, an AI message of another Job; M5 by A; M6 still STREAMING.
    const M1_TEXT: &str = "What were the Q3 figures of the northern branch?";
    const M3_EDITED: &str = "And the costs of the northern branch, by quarter?";
    let m1_block = text(M1_TEXT);
    let m1_block_id = m1_block.id().as_uuid();
    let m1 = store(
        &ctx,
        user_message(o, a.id, vec![m1_block]),
        MessageStatus::Completed,
    )
    .await;
    let mut m2_store = ai_message(o, &analyst, reply("Revenue was 42."));
    m2_store.job_id = Some(Uuid::now_v7());
    let m2 = store(&ctx, m2_store, MessageStatus::Completed).await;
    let m3 = say(&ctx, o, &b, "And the costs?").await;
    let mut m4_store = ai_message(o, &analyst, reply("Costs were 30."));
    m4_store.job_id = Some(Uuid::now_v7());
    let m4 = store(&ctx, m4_store, MessageStatus::Completed).await;
    let m5 = say(&ctx, o, &a, "Thanks — I take this back").await;
    let m6 = open_stream(&ctx, o, analyst.clone()).await;
    // And M3 edited by B, M5 deleted by A.
    let edited = command(&ctx, &edit_of(o, m3, b.id, 1, vec![text(M3_EDITED)])).await;
    message_confirmed(&ctx, edited, MessageStatus::Completed, "B editing M3").await;
    let deleted = command(&ctx, &deletion_of(o, m5, a.id)).await;
    let deleted = message_confirmed(&ctx, deleted, MessageStatus::Completed, "A deleting M5").await;
    assert!(deleted.deleted, "{deleted:?}");
    // And B's read mark on M2.
    mark(&ctx, &b, o, m2).await;
    assert_eq!(
        message_ids(&ctx, &b.passport, o).await,
        vec![m1, m2, m3, m4, m5, m6]
    );
    // And O as its members read it, its published entries; A following O,
    // B following their list with each thread's origin.
    let o_before = as_read(&ctx, &a, &b, o).await;
    let o_views = messages(&ctx, &b.passport, o).await;
    let o_ids = ids_held_by(&o_views);
    let o_published = published_revisions(&ctx, o).await;
    let mut a_on_o = Live::thread(&ctx, &a.passport, o).await;
    let mut b_list = Live::ws(
        &ctx,
        &b.passport,
        THREADS_LIST,
        &threads_list_with_origin(20),
    )
    .await;

    // When the harness forks O at M4, including it, as F with owner B, no
    // other member and title "Fork".
    let mut at_m4 = fork_of(o, m4, true, Some(b.id), &[]);
    at_m4.title = Some("Fork".to_string());
    // Then (4) confirmed.
    let f = fork(&ctx, at_m4).await;

    // And (2) F is OPEN, not resolved, without parent, names O and M4 as its
    // origin, is titled "Fork", owned by B, its only member, at version 1.
    let view = fork_view(&ctx, &b.passport, f).await;
    assert_eq!(view["status"], "OPEN", "{view}");
    assert!(
        view["resolvedBy"].is_null() && view["resolvedAt"].is_null(),
        "not resolved: {view}"
    );
    assert!(
        view["parentThreadId"].is_null() && view["originBlockId"].is_null(),
        "without parent: {view}"
    );
    assert_eq!(view["forkedFromThreadId"], json!(o), "{view}");
    assert_eq!(view["forkedFromMessageId"], json!(m4), "{view}");
    assert_eq!(view["title"], "Fork", "{view}");
    assert_eq!(view["ownerId"], json!(b.id), "{view}");
    assert_eq!(member_ids(&view), vec![b.id], "B alone: {view}");
    assert_eq!(
        view["version"],
        json!(1),
        "a fork is born at version 1: {view}"
    );
    // And it has no read mark, B being offered to set one.
    assert!(view["readMark"].is_null(), "no read mark: {view}");
    gql::assert_allowed(&view, "setReadMark");
    // And its resources equal O's.
    assert_eq!(
        resources_of(&view),
        resources_of(&thread_view(&ctx, &b.passport, o).await)
    );
    assert_eq!(
        resources_of(&view),
        BTreeMap::from([
            (
                "documents".to_string(),
                vec!["d1".to_string(), "d2".to_string()]
            ),
            ("kms".to_string(), vec!["k1".to_string()]),
        ])
    );
    // And (4) its members entry names B, owner and only member.
    let published = ctx.published_members(f).await.expect("F's members entry");
    assert_eq!(
        (published.owner_id, published.users),
        (Some(b.id), vec![b.id])
    );
    // And A cannot read it: every read root answers A on F as on an id nobody
    // created, following F opens as following such an id, and F is not in
    // A's list.
    let (nowhere, no_artifact) = (Uuid::now_v7(), Uuid::now_v7());
    assert_eq!(
        reads(&ctx, &a.passport, f, no_artifact).await,
        reads(&ctx, &a.passport, nowhere, no_artifact).await,
        "A reads F as an id nobody created"
    );
    assert_eq!(fork_view(&ctx, &a.passport, f).await, Value::Null);
    assert_eq!(
        ws_opening(&ctx, &a.passport, &thread_feed(f, 10), &[f]).await,
        ws_opening(&ctx, &a.passport, &thread_feed(nowhere, 10), &[nowhere]).await,
        "A following F opens as following an id nobody created"
    );
    assert!(!listed(&ctx, &a.passport).await.contains(&f));
    // And (3) B is told of F on their list, naming its origin.
    let told = b_list
        .until("B is told of F on their list", |delta| {
            upsert_of(delta, f).is_some()
        })
        .await;
    assert_eq!(told["view"]["forkedFromThreadId"], json!(o), "{told}");
    assert_eq!(told["view"]["forkedFromMessageId"], json!(m4), "{told}");

    // And (2) F's messages are four copies of M1 to M4, in O's order.
    let f_views = messages(&ctx, &b.passport, f).await;
    assert_eq!(ids(&f_views), copies(f, &[m1, m2, m3, m4]));
    // And each has its origin's author, Job, status, created_at and edited_at
    // — M1's author A, who is not a member of F; M3's copy edited.
    for (copy, origin) in f_views.iter().zip(&o_views) {
        for field in [
            "author",
            "jobId",
            "status",
            "deleted",
            "createdAt",
            "editedAt",
        ] {
            assert_eq!(copy[field], origin[field], "{field}: {copy} / {origin}");
        }
        assert_eq!(
            copy["affordances"], origin["affordances"],
            "the same decision on the same facts: {copy} / {origin}"
        );
        gql::assert_allowed(copy, "markRead");
    }
    assert_eq!(f_views[0]["author"]["userId"], json!(a.id));
    assert!(!member_ids(&view).contains(&a.id));
    assert!(!f_views[1]["jobId"].is_null() && !f_views[3]["jobId"].is_null());
    assert!(!f_views[2]["editedAt"].is_null(), "M3's copy is edited");
    // And the same entries and blocks content, each copied object under the
    // id the contract derives, each copy at version 1.
    assert_copies(&f_views, &o_views[..4], f, "F, at M4 included");
    // And none has an id of O.
    let f_ids = ids_held_by(&f_views);
    assert!(
        f_ids.is_disjoint(&o_ids),
        "no id of O in F: {:?}",
        f_ids.intersection(&o_ids).collect::<Vec<_>>()
    );
    // And a copied user message carries, in a runner's context, its stored
    // time: its created_at (T41) — the copies of M1 and M3.
    let whole = context(&ctx, &runner.passport, f, None).await;
    for (copy, what) in [(&f_views[0], "M1's copy"), (&f_views[2], "M3's copy")] {
        carries_its_created_at(&whole, copy, what);
    }

    // When B follows F, then stores a new message in it.
    let mut b_on_f = Live::thread(&ctx, &b.passport, f).await;
    // Then (3) the feed opens on F and its copies.
    assert!(in_reset(&b_on_f.reset, f).is_some(), "{}", b_on_f.reset);
    let opened = ids(&views(&b_on_f.reset));
    for copy in copies(f, &[m1, m2, m3, m4]) {
        assert!(opened.contains(&copy), "{copy} in F's Reset: {opened:?}");
    }
    let added = say(&ctx, f, &b, "Let us take another road from here").await;
    // And B's message is pushed, and comes after the copies.
    b_on_f
        .until("B's message is pushed on F", |delta| {
            upsert_of(delta, added).is_some()
        })
        .await;
    let mut expected = copies(f, &[m1, m2, m3, m4]);
    expected.push(added);
    assert_eq!(message_ids(&ctx, &b.passport, f).await, expected);

    // And O is unchanged: version, six messages, members, read mark, last
    // activity; its entries rewritten by nothing; A, following it, told
    // nothing.
    assert_eq!(as_read(&ctx, &a, &b, o).await, o_before, "O is unchanged");
    assert_eq!(published_revisions(&ctx, o).await, o_published);
    a_on_o
        .silence("a fork of O tells O's followers nothing")
        .await;

    // When a second fork F2 of O is taken at M4, not including it, owned by A.
    let f2 = fork(&ctx, fork_of(o, m4, false, Some(a.id), &[])).await;
    // Then it holds copies of M1 to M3 only.
    let f2_views = messages(&ctx, &a.passport, f2).await;
    assert_eq!(ids(&f2_views), copies(f2, &[m1, m2, m3]));
    let o_as_a = messages(&ctx, &a.passport, o).await;
    assert_copies(&f2_views, &o_as_a[..3], f2, "F2, at M4 not included");

    // When a fork F3 is taken at M6, the STREAMING message, including it.
    let f3 = fork(&ctx, fork_of(o, m6, true, Some(b.id), &[])).await;
    // Then it holds copies of M1 to M5, M5 copied as deleted without content,
    // and no copy of M6.
    let f3_views = messages(&ctx, &b.passport, f3).await;
    assert_eq!(ids(&f3_views), copies(f3, &[m1, m2, m3, m4, m5]));
    assert_copies(&f3_views, &o_views[..5], f3, "F3, at M6 included");
    assert_eq!(f3_views[4]["deleted"], json!(true), "{}", f3_views[4]);
    assert_eq!(f3_views[4]["entries"], json!([]), "{}", f3_views[4]);
    assert!(!ids(&f3_views).contains(&fork_copy_id(f3, m6)));

    // When a fork F4 is taken at M1, not including it.
    let f4 = fork(&ctx, fork_of(o, m1, false, Some(b.id), &[])).await;
    // Then it holds no message.
    assert!(message_ids(&ctx, &b.passport, f4).await.is_empty());

    // And O is still unchanged after the four forks.
    assert_eq!(as_read(&ctx, &a, &b, o).await, o_before, "O is unchanged");
    assert_eq!(published_revisions(&ctx, o).await, o_published);
    a_on_o
        .silence("forks of O tell O's followers nothing")
        .await;

    // And the thread facts of each fork, born, are those a creation records,
    // the Created fact naming its origin, the message, whether it was
    // included and the number copied; no copied message has a fact of its
    // own; and one thread.forked event names each, with what it copied.
    for (fork, named, including, owner, copied, what) in [
        (f, m4, true, b.id, vec![m1, m2, m3, m4], "F"),
        (f2, m4, false, a.id, vec![m1, m2, m3], "F2"),
        (f3, m6, true, b.id, vec![m1, m2, m3, m4, m5], "F3"),
        (f4, m1, false, b.id, vec![], "F4"),
    ] {
        facts::assert_fork_born(&ctx.pool, fork, true, what).await;
        facts::assert_fork_created(&ctx.pool, fork, o, named, including, copied.len(), what).await;
        for copy in copies(fork, &copied) {
            assert!(
                facts::of(&ctx.pool, "message", copy).await.is_empty(),
                "{what}: the copy {copy} records no fact of its own"
            );
        }
        assert_eq!(
            the_forked_event(&events, fork, what).await,
            ThreadForked {
                thread_id: fork,
                origin_thread_id: o,
                message_id: named,
                including,
                owner_id: Some(owner),
                copied_message_ids: copied,
            },
            "{what}: its thread.forked event"
        );
    }
    // And no fact carries a message's content.
    for content in [M1_TEXT, M3_EDITED] {
        facts::assert_no_fact_carries(&ctx.pool, content, "a copied message's text").await;
    }

    // When, after the forks, O's title and resources change, and a child
    // thread C of O, with member B, is started from M1's block.
    let f_before = fork_as_read(&ctx, &b, f).await;
    let f_published = published_revisions(&ctx, f).await;
    let titled = command(
        &ctx,
        &SetTitle {
            thread_id: o,
            title: "Quarterly review, revised".to_string(),
            acting_user_id: Some(a.id),
        },
    )
    .await;
    thread_confirmed(&ctx, titled, "retitling O").await;
    let added_ids = command(
        &ctx,
        &AddResourceIds {
            thread_id: o,
            key: "kms".to_string(),
            ids: vec!["k2".to_string()],
            acting_user_id: Some(a.id),
        },
    )
    .await;
    thread_confirmed(&ctx, added_ids, "adding k2 to O").await;
    let mut child = creation(None, &[b.id]);
    child.parent_thread_id = Some(o);
    child.origin_block_id = Some(m1_block_id);
    let c = create(&ctx, child).await;
    // Then F is as it was: its view, its messages, its published entries;
    // and F lists no child, while O lists C.
    assert_eq!(fork_as_read(&ctx, &b, f).await, f_before, "F is untouched");
    assert_eq!(published_revisions(&ctx, f).await, f_published);
    assert!(
        child_threads(&ctx, &b.passport, f, 10, None)
            .await
            .is_empty()
    );
    assert_eq!(
        ids(&child_threads(&ctx, &b.passport, o, 10, None).await),
        vec![c]
    );

    // When O is resolved, then closed COMPLETED.
    let resolved = command(&ctx, &resolution_of(o, a.id)).await;
    thread_confirmed(&ctx, resolved, "resolving O").await;
    let closed = command(
        &ctx,
        &CloseThread {
            thread_id: o,
            status: ClosingStatus::Completed,
            acting_user_id: Some(a.id),
        },
    )
    .await;
    thread_confirmed(&ctx, closed, "closing O").await;
    // Then F is still as it was.
    assert_eq!(fork_as_read(&ctx, &b, f).await, f_before, "F is untouched");
    // And a fork F5 of O taken at M2, including it, is confirmed, born OPEN
    // and not resolved, holding M1 and M2.
    let f5 = fork(&ctx, fork_of(o, m2, true, Some(b.id), &[])).await;
    let f5_view = fork_view(&ctx, &b.passport, f5).await;
    assert_eq!(f5_view["status"], "OPEN", "{f5_view}");
    assert!(
        f5_view["resolvedBy"].is_null() && f5_view["resolvedAt"].is_null(),
        "{f5_view}"
    );
    assert_eq!(
        message_ids(&ctx, &b.passport, f5).await,
        copies(f5, &[m1, m2])
    );
    facts::assert_fork_born(&ctx.pool, f5, true, "F5").await;
    facts::assert_fork_created(&ctx.pool, f5, o, m2, true, 2, "F5").await;
    for copy in copies(f5, &[m1, m2]) {
        assert!(facts::of(&ctx.pool, "message", copy).await.is_empty());
    }
    assert_eq!(
        the_forked_event(&events, f5, "F5").await,
        ThreadForked {
            thread_id: f5,
            origin_thread_id: o,
            message_id: m2,
            including: true,
            owner_id: Some(b.id),
            copied_message_ids: vec![m1, m2],
        }
    );
    // And O stays as it was: COMPLETED, resolved by A.
    let o_now = thread_view(&ctx, &a.passport, o).await;
    assert_eq!(
        (&o_now["status"], &o_now["resolvedBy"]),
        (&json!("COMPLETED"), &json!(a.id)),
        "{o_now}"
    );

    // When B edits the copy of M3 in F, from its version 1.
    let m3_in_o = message_view(&ctx, &b.passport, o, m3).await;
    let edited = command(
        &ctx,
        &edit_of(
            f,
            fork_copy_id(f, m3),
            b.id,
            1,
            vec![text("The costs, for the fork only")],
        ),
    )
    .await;
    message_confirmed(
        &ctx,
        edited,
        MessageStatus::Completed,
        "B editing M3's copy",
    )
    .await;
    // Then M3, in O, is as it was.
    let m3_now = message_view(&ctx, &b.passport, o, m3).await;
    assert_eq!(comparable(&m3_now), comparable(&m3_in_o));
    assert_eq!(m3_now["version"], m3_in_o["version"]);

    events.stop().await;
    ctx.teardown().await;
}

#[tokio::test]
#[ignore = "real-infra e2e: needs Postgres (E2E_PG_ADMIN_URL), nats-server, the nats CLI and minio on PATH"]
async fn t42_a_fork_copies_cancelled_and_failed_messages_and_leaves_out_a_streaming_one() {
    // Given O, owned by A; agent a1; the thread.forked events.
    let ctx = TestContext::setup().await;
    let a = ctx.enrol("ada").await;
    let analyst = ai("a1", "Analyst");
    let events = ForkedEvents::bind(&ctx.nats).await;
    let o = create(&ctx, creation(Some(a.id), &[])).await;
    // And, in order: M1 COMPLETED; S left STREAMING; C cancelled; X failed
    // holding a response interrupted half-way; M2 COMPLETED.
    let m1 = say(&ctx, o, &a, "Draft the summary").await;
    let s = open_stream(&ctx, o, analyst.clone()).await;
    let c = open_stream(&ctx, o, analyst.clone()).await;
    let cancelled = command(
        &ctx,
        &CancelMessage {
            message_id: c,
            thread_id: o,
            seal: None,
            acting_user_id: Some(a.id),
        },
    )
    .await;
    message_confirmed(&ctx, cancelled, MessageStatus::Cancelled, "cancelling C").await;
    let x = open_stream(&ctx, o, analyst.clone()).await;
    let mut unfinished = Streamed::start(x, None);
    unfinished.text(&["so far, the summary is"], false);
    let (last_seq, hash) = stream::push(&ctx.nats.url(), x, 0, &unfinished.chunks()).await;
    let failed = command(
        &ctx,
        &FailMessage {
            message_id: x,
            thread_id: o,
            seal: Some(StreamSeal { last_seq, hash }),
            acting_user_id: None,
        },
    )
    .await;
    message_confirmed(&ctx, failed, MessageStatus::Failed, "failing X").await;
    let m2 = say(&ctx, o, &a, "Never mind, start again").await;
    assert_eq!(
        message_ids(&ctx, &a.passport, o).await,
        vec![m1, s, c, x, m2]
    );
    let o_views = messages(&ctx, &a.passport, o).await;
    assert_eq!(
        o_views
            .iter()
            .map(|view| view["status"].clone())
            .collect::<Vec<_>>(),
        vec![
            json!("COMPLETED"),
            json!("STREAMING"),
            json!("CANCELLED"),
            json!("FAILED"),
            json!("COMPLETED")
        ]
    );
    assert!(
        o_views[3]["entries"]
            .as_array()
            .is_some_and(|entries| entries.iter().any(|e| e["state"] == "INTERRUPTED")),
        "X holds an interrupted response: {}",
        o_views[3]
    );

    // When the harness forks O at M2, including it.
    let f = fork(&ctx, fork_of(o, m2, true, Some(a.id), &[])).await;

    // Then (2) F holds copies of M1, C, X and M2, in that order, and no copy
    // of S; each reads as its origin, the interrupted response included.
    let f_views = messages(&ctx, &a.passport, f).await;
    assert_eq!(ids(&f_views), copies(f, &[m1, c, x, m2]));
    let copied_origins: Vec<Value> = [0, 2, 3, 4].iter().map(|at| o_views[*at].clone()).collect();
    assert_copies(&f_views, &copied_origins, f, "F, at M2 included");
    // And its Created fact counts 4.
    facts::assert_fork_born(&ctx.pool, f, true, "F").await;
    facts::assert_fork_created(&ctx.pool, f, o, m2, true, 4, "F").await;
    // And (4) its event names M1, C, X and M2, in that order.
    assert_eq!(
        the_forked_event(&events, f, "F").await.copied_message_ids,
        vec![m1, c, x, m2]
    );

    events.stop().await;
    ctx.teardown().await;
}
