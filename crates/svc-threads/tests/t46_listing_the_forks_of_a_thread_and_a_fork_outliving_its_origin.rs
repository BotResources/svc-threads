//! **T46 — Listing the forks of a thread, and a fork outliving its origin.**
//!
//! > Thread O has members A and B and messages M1, M2. Three forks of O are
//! > created in that order: F1 at M1 owned by A, F2 at M2 owned by B, F3 at M2
//! > owned by A. A lists the forks of O: F1 then F3, each with its origin
//! > thread and message, F2 left out without error; B lists F2 only. With a
//! > page size of 1, A gets F1, then after F1 gets F3, then after F3 an empty
//! > page. A's thread list and its live changes show F1 and F3 as threads of
//! > their own, each naming its origin. O's messages are erased from M2
//! > included: F3 keeps its copies and still names M2. O is deleted: A still
//! > reads F1 and F3 with their messages, still lists them as forks of O, and
//! > their origin now leads nowhere. A thread without fork, and a thread id
//! > that does not exist, give an empty list.
//!
//! The list is `threadsForks(threadId, size, after)`, shaped like
//! `threadsChildThreads` (T33): each fork listed is the very view A reads of
//! that thread (`Q_FORKS` and `Q_FORK_VIEW` select the same fields).
//!
//! "A's thread list and its live changes" is read on A's list
//! (`Q_THREADS_WITH_ORIGIN`) and on A's list followed live over SSE from
//! before the forks; B follows theirs over WebSocket, and is told of F2 alone.
//!
//! The second test is not the registry's gesture: it pins what the
//! specification leaves to "shaped like the child threads" — an `after` that
//! is not a fork the caller sees gives an empty page, the page size is bounded
//! as the thread list bounds it, a service account is refused before any read.
//!
//! Channels: the answers (4); the forks, the threads and their messages as A
//! and B read them (2); A's list over SSE, B's over WebSocket (3).

mod common;

use common::feed::{Live, THREADS_LIST, threads_list_with_origin, upsert_of};
use common::flows::{
    command, create_thread, erase_confirmed, erasure_of, fork, fork_of, fork_view, forks,
    forks_answer, message_ids, say, thread_confirmed, thread_view, uuid_of,
};
use common::{ACTIVE_USER_REQUIRED, Q_THREADS_WITH_ORIGIN, TestContext, WINDOW_SIZE_INVALID, gql};
use contract_threads::{DeleteThread, fork_copy_id};
use serde_json::{Value, json};
use uuid::Uuid;

fn ids(views: &[Value]) -> Vec<Uuid> {
    views.iter().map(|view| uuid_of(&view["id"])).collect()
}

/// A's list, each thread with its origin as a fork.
async fn list_with_origin(ctx: &TestContext, passport: &br_core_auth::Passport) -> Vec<Value> {
    let answer = ctx
        .run(passport, Q_THREADS_WITH_ORIGIN, json!({ "size": 50 }))
        .await;
    gql::data(&answer, "threadsThreads")
        .as_array()
        .cloned()
        .unwrap_or_else(|| panic!("a list of threads: {answer}"))
}

#[tokio::test]
#[ignore = "real-infra e2e: needs Postgres (E2E_PG_ADMIN_URL), nats-server, the nats CLI and minio on PATH"]
async fn t46_a_member_lists_the_forks_they_see_oldest_first_and_a_fork_outlives_its_origin() {
    // Given O with members A and B, and its messages M1 and M2.
    let ctx = TestContext::setup().await;
    let (a, b) = (ctx.enrol("ada").await, ctx.enrol("bob").await);
    let o = create_thread(&ctx, None, &[&a, &b]).await;
    let m1 = say(&ctx, o, &a, "first").await;
    let m2 = say(&ctx, o, &b, "second").await;
    // And A following their list over SSE, B theirs over WebSocket.
    let mut a_list = Live::sse(
        &ctx,
        &a.passport,
        THREADS_LIST,
        &threads_list_with_origin(20),
    )
    .await;
    let mut b_list = Live::ws(
        &ctx,
        &b.passport,
        THREADS_LIST,
        &threads_list_with_origin(20),
    )
    .await;

    // When three forks of O are created in that order: F1 at M1 owned by A,
    // F2 at M2 owned by B, F3 at M2 owned by A.
    let f1 = fork(&ctx, fork_of(o, m1, true, Some(a.id), &[])).await;
    let f2 = fork(&ctx, fork_of(o, m2, true, Some(b.id), &[])).await;
    let f3 = fork(&ctx, fork_of(o, m2, true, Some(a.id), &[])).await;

    // Then A lists F1 then F3, each with its origin thread and message, F2
    // left out without error — each the very view A reads of that thread.
    let listed = forks(&ctx, &a.passport, o, 10, None).await;
    assert_eq!(ids(&listed), vec![f1, f3], "{listed:?}");
    for (view, named) in listed.iter().zip([m1, m2]) {
        assert_eq!(view["forkedFromThreadId"], json!(o), "{view}");
        assert_eq!(view["forkedFromMessageId"], json!(named), "{view}");
        assert_eq!(
            *view,
            fork_view(&ctx, &a.passport, uuid_of(&view["id"])).await,
            "a fork is listed with the view of the thread list"
        );
    }
    // And B lists F2 only.
    assert_eq!(ids(&forks(&ctx, &b.passport, o, 10, None).await), vec![f2]);

    // When A pages through them one by one.
    // Then F1, then after F1 F3, then after F3 an empty page.
    assert_eq!(ids(&forks(&ctx, &a.passport, o, 1, None).await), vec![f1]);
    assert_eq!(
        ids(&forks(&ctx, &a.passport, o, 1, Some(f1)).await),
        vec![f3]
    );
    assert!(forks(&ctx, &a.passport, o, 1, Some(f3)).await.is_empty());

    // And A's thread list shows F1 and F3 as threads of their own, each naming
    // its origin, and not F2.
    let a_threads = list_with_origin(&ctx, &a.passport).await;
    for (fork, named) in [(f1, m1), (f3, m2)] {
        let view = a_threads
            .iter()
            .find(|view| view["id"] == json!(fork))
            .unwrap_or_else(|| panic!("{fork} in A's list: {a_threads:?}"));
        assert_eq!(
            (&view["forkedFromThreadId"], &view["forkedFromMessageId"]),
            (&json!(o), &json!(named)),
            "{view}"
        );
    }
    assert!(!ids(&a_threads).contains(&f2));
    // And A's live list is told of F1 and F3, each naming its origin, and
    // never of F2; B's of F2.
    let seen = a_list
        .collect_until("A is told of F1 and F3", |seen| {
            [f1, f3]
                .iter()
                .all(|fork| seen.iter().any(|delta| upsert_of(delta, *fork).is_some()))
        })
        .await;
    for delta in seen.iter().chain(&a_list.drain().await) {
        assert!(
            upsert_of(delta, f2).is_none(),
            "A is never told of F2: {delta}"
        );
        for (fork, named) in [(f1, m1), (f3, m2)] {
            if let Some(view) = upsert_of(delta, fork) {
                assert_eq!(view["forkedFromThreadId"], json!(o), "{view}");
                assert_eq!(view["forkedFromMessageId"], json!(named), "{view}");
            }
        }
    }
    let told = b_list
        .until("B is told of F2", |delta| upsert_of(delta, f2).is_some())
        .await;
    assert_eq!(told["view"]["forkedFromThreadId"], json!(o), "{told}");
    for delta in b_list.drain().await {
        for fork in [f1, f3] {
            assert!(
                upsert_of(&delta, fork).is_none(),
                "B is never told of {fork}"
            );
        }
    }

    // When O's messages are erased from M2, included.
    let erase = erasure_of(o, m2, true, Some(a.id));
    let erased = command(&ctx, &erase).await;
    erase_confirmed(&ctx, erased, &erase, "erasing O from M2").await;
    assert_eq!(message_ids(&ctx, &a.passport, o).await, vec![m1]);
    // Then F3 keeps its copies and still names M2.
    assert_eq!(
        message_ids(&ctx, &a.passport, f3).await,
        vec![fork_copy_id(f3, m1), fork_copy_id(f3, m2)]
    );
    assert_eq!(
        fork_view(&ctx, &a.passport, f3).await["forkedFromMessageId"],
        json!(m2)
    );

    // When O is deleted.
    let deleted = command(
        &ctx,
        &DeleteThread {
            thread_id: o,
            acting_user_id: Some(a.id),
        },
    )
    .await;
    thread_confirmed(&ctx, deleted, "deleting O").await;
    // Then its origin leads nowhere: nobody reads O.
    assert_eq!(thread_view(&ctx, &a.passport, o).await, Value::Null);
    // And A still reads F1 and F3, naming O, with their messages.
    for (fork, named, copied) in [(f1, m1, vec![m1]), (f3, m2, vec![m1, m2])] {
        let view = fork_view(&ctx, &a.passport, fork).await;
        assert_eq!(
            (&view["forkedFromThreadId"], &view["forkedFromMessageId"]),
            (&json!(o), &json!(named)),
            "{view}"
        );
        assert_eq!(
            message_ids(&ctx, &a.passport, fork).await,
            copied
                .iter()
                .map(|id| fork_copy_id(fork, *id))
                .collect::<Vec<_>>()
        );
    }
    // And A still lists them as forks of O.
    assert_eq!(
        ids(&forks(&ctx, &a.passport, o, 10, None).await),
        vec![f1, f3]
    );

    // When A lists the forks of a thread without fork, and of an id that does
    // not exist.
    // Then both lists are empty.
    assert!(forks(&ctx, &a.passport, f1, 10, None).await.is_empty());
    assert!(
        forks(&ctx, &a.passport, Uuid::now_v7(), 10, None)
            .await
            .is_empty()
    );

    ctx.teardown().await;
}

#[tokio::test]
#[ignore = "real-infra e2e: needs Postgres (E2E_PG_ADMIN_URL), nats-server, the nats CLI and minio on PATH"]
async fn t46_an_after_that_is_not_a_fork_the_caller_sees_gives_an_empty_page() {
    // Given O with members A and B, its message M1, and its forks F1 (A's),
    // F2 (B's) and F3 (A's), created in that order; Q, another thread of A.
    let ctx = TestContext::setup().await;
    let (a, b) = (ctx.enrol("ada").await, ctx.enrol("bob").await);
    let o = create_thread(&ctx, None, &[&a, &b]).await;
    let q = create_thread(&ctx, Some(&a), &[]).await;
    let m1 = say(&ctx, o, &a, "first").await;
    let f1 = fork(&ctx, fork_of(o, m1, true, Some(a.id), &[])).await;
    let f2 = fork(&ctx, fork_of(o, m1, true, Some(b.id), &[])).await;
    let f3 = fork(&ctx, fork_of(o, m1, true, Some(a.id), &[])).await;
    assert_eq!(
        ids(&forks(&ctx, &a.passport, o, 10, None).await),
        vec![f1, f3]
    );

    // When A pages after F2, a fork A does not see; after Q, a thread that is
    // not a fork of O; after an id nobody created.
    // Then each page is empty, without error.
    for after in [f2, q, Uuid::now_v7()] {
        assert!(
            forks(&ctx, &a.passport, o, 10, Some(after))
                .await
                .is_empty(),
            "after {after}"
        );
    }

    // When the page size is out of its bounds.
    // Then it is refused as the thread list refuses it.
    for size in [0, -1] {
        gql::assert_refused(
            &forks_answer(&ctx, &a.passport, o, size, None).await,
            WINDOW_SIZE_INVALID,
        );
    }

    // When a service account asks.
    // Then it is refused before any read, as on the thread list.
    let service = ctx.service_account(true);
    gql::assert_refused(
        &forks_answer(&ctx, &service.passport, o, 10, None).await,
        ACTIVE_USER_REQUIRED,
    );

    ctx.teardown().await;
}
