//! **T43 — A fork's ids are derived and its references follow the copies.**
//!
//! > Thread O holds a user message M1 and an AI message M2 whose turn has a
//! > model response with a text block carrying a citation and a tool call
//! > block K, a runtime tool result entry answering K, a THREAD_REFERENCE
//! > annotation naming thread X and a JOB_REFERENCE annotation naming Job J,
//! > each placed after an entry of M2. The harness forks O at M2, including
//! > it, as F: confirmed. For every message, entry, block, citation and
//! > annotation of M1 and M2, F holds an object whose id equals
//! > fork_copy_id(F, origin id) of the contract library, and no id of O
//! > appears as an id in F. In F the tool result names the copy of K as its
//! > call, each annotation follows the copy of its entry, the THREAD_REFERENCE
//! > annotation still names X and the JOB_REFERENCE annotation still names J.
//! > A runner reads F's context for M2's agent: the library loads the
//! > conversation, with the tool call answered. The same fork command sent
//! > again under a new command id is refused KEY_REUSED and changes nothing. A
//! > message stored in F under an id held by a copy is refused KEY_REUSED. O's
//! > messages are then erased from M1 included: F keeps its two messages
//! > whole.
//!
//! Readings the scenario makes explicit:
//!
//! - **"F holds an object whose id equals fork_copy_id(F, origin id)".** The
//!   ids F's two messages name objects under are exactly the copies of the
//!   ids O's two name objects under (`common::copies`), and each copy reads as
//!   its origin with every copied id replaced: a reference to a copied object
//!   follows the copy, any other id is kept. The gesture's own objects — M1,
//!   M2, the response, the result entry, K, the citation, both annotations —
//!   are checked to be among them, by their ids.
//! - **The tool result names the copy of K** as the library reads the result
//!   entry a member reads; an annotation "follows" the entry it is read under.
//! - **"Changes nothing"**: the store and the fact log as they were, F's
//!   messages as they were, and no `thread.forked` event for the command.
//! - **"An id held by a copy"**: the copy of M1's id, and — each alone — the
//!   copy of the id of M1's text block (every id is used once in a thread,
//!   T28).
//!
//! Channels: the answers (4); the messages as a member reads them (2); a
//! runner's agent context (2); the store, the fact log and the `thread.forked`
//! events (4).

mod common;

use common::content::{
    after, ai_turn, annotations_of, call, cited, closed, complete_entry, entries_of, job_reference,
    model_response, reply, result_of, results, text, text_as, thread_reference, to_json,
};
use common::copies::{assert_copies, copies_of, ids_held_by};
use common::flows::{
    ai, command, context, create_thread, erase_confirmed, erasure_of, fork, fork_of, fork_refused,
    message_ids, message_refused, messages, projected_of, store, user_message, uuid_of,
    whole_message,
};
use common::forked::ForkedEvents;
use common::{QUIET_WINDOW, TestContext, facts, store as stored};
use contract_threads::llm::{ResponseEnding, Turn, TurnEntry};
use contract_threads::{MessageStatus, ReasonCode, fork_copy_id};
use serde_json::{Value, json};
use uuid::Uuid;

fn ids(views: &[Value]) -> Vec<Uuid> {
    views.iter().map(|view| uuid_of(&view["id"])).collect()
}

#[tokio::test]
#[ignore = "real-infra e2e: needs Postgres (E2E_PG_ADMIN_URL), nats-server, the nats CLI and minio on PATH"]
async fn t43_a_forks_ids_are_derived_from_its_own_and_its_references_follow_the_copies() {
    // Given O, owned by A; another thread X; a Job J; agent a1; a runner; the
    // thread.forked events.
    let ctx = TestContext::setup().await;
    let a = ctx.enrol("ada").await;
    let o = create_thread(&ctx, Some(&a), &[]).await;
    let x = create_thread(&ctx, Some(&a), &[]).await;
    let job = Uuid::now_v7();
    let analyst = ai("a1", "Analyst");
    let runner = ctx.service_account(true);
    let forked = ForkedEvents::bind(&ctx.nats).await;
    // And M1, A's user message.
    let m1_block = text("Find the Q3 sources");
    let m1_block_id = m1_block.id().as_uuid();
    let m1 = store(
        &ctx,
        user_message(o, a.id, vec![m1_block]),
        MessageStatus::Completed,
    )
    .await;
    // And M2, a1's answer: a model response with a text block carrying a
    // citation and a tool call K; a runtime tool result answering K; a closing
    // answer. A THREAD_REFERENCE naming X after the response, a JOB_REFERENCE
    // naming J after the result.
    let k = call("search", json!({ "q": "q3 sources" }));
    let response = TurnEntry::from(model_response(
        vec![
            cited("Two sources found", "https://example.org/q3"),
            k.clone().into(),
        ],
        ResponseEnding::tool_use(),
        None,
    ));
    let answered = results(vec![result_of(&k, "two rows", false)]);
    let m2 = Uuid::now_v7();
    let turn = Turn::from(ai_turn(
        m2,
        &analyst,
        closed(
            [
                vec![response.clone(), answered.clone()],
                reply("Here are the two sources."),
            ]
            .concat(),
        ),
    ));
    let x_note = thread_reference(x);
    let j_note = job_reference(job);
    store(
        &ctx,
        whole_message(
            o,
            m2,
            &analyst,
            &turn,
            vec![
                after(&response, x_note.clone()),
                after(&answered, j_note.clone()),
            ],
        ),
        MessageStatus::Completed,
    )
    .await;
    // And every object M1 and M2 hold, as A reads them — the gesture's own
    // among them.
    let origin_views = messages(&ctx, &a.passport, o).await;
    assert_eq!(ids(&origin_views), vec![m1, m2]);
    let origin_ids = ids_held_by(&origin_views);
    let (response_id, answered_id, k_id) = (
        response.id().as_uuid(),
        answered.id().as_uuid(),
        k.id().as_uuid(),
    );
    let citation = uuid_of(&to_json(&response)["content"][0]["citations"][0]["id"]);
    for (id, what) in [
        (m1, "M1"),
        (m1_block_id, "M1's text block"),
        (m2, "M2"),
        (response_id, "the response"),
        (answered_id, "the result entry"),
        (k_id, "the call K"),
        (citation, "the citation"),
        (x_note.id, "the THREAD_REFERENCE"),
        (j_note.id, "the JOB_REFERENCE"),
    ] {
        assert!(origin_ids.contains(&id), "{what} is an object of O");
    }

    // When the harness forks O at M2, including it, as F.
    let at_m2 = fork_of(o, m2, true, Some(a.id), &[]);
    // Then (4) confirmed.
    let f = fork(&ctx, at_m2.clone()).await;

    // And (2) for every object of M1 and M2, F holds one under
    // fork_copy_id(F, its id), and no id of O is an id in F.
    let f_views = messages(&ctx, &a.passport, f).await;
    assert_eq!(
        ids(&f_views),
        vec![fork_copy_id(f, m1), fork_copy_id(f, m2)]
    );
    let f_ids = ids_held_by(&f_views);
    assert_eq!(
        f_ids,
        copies_of(f, &origin_ids),
        "F's objects are the copies of O's, under the derived ids"
    );
    assert!(f_ids.is_disjoint(&origin_ids), "no id of O in F");
    // And each copy reads as its origin, a reference to a copied object
    // following the copy, any other id kept.
    assert_copies(&f_views, &origin_views, f, "F, at M2 included");
    // And the tool result names the copy of K as its call, K's copy being the
    // response's call.
    let copy_of_m2 = &f_views[1];
    let result_entry = entries_of(copy_of_m2)
        .into_iter()
        .find(|entry| entry["id"] == json!(fork_copy_id(f, answered_id)))
        .unwrap_or_else(|| panic!("the copy of the result entry: {copy_of_m2}"));
    match complete_entry(&result_entry) {
        TurnEntry::RuntimeToolResults(delivered) => {
            let calls: Vec<Uuid> = delivered
                .results()
                .iter()
                .map(|result| result.call().as_uuid())
                .collect();
            assert_eq!(calls, vec![fork_copy_id(f, k_id)], "{result_entry}");
        }
        other => panic!("a runtime tool results entry: {other:?}"),
    }
    let response_entry = entries_of(copy_of_m2)
        .into_iter()
        .find(|entry| entry["id"] == json!(fork_copy_id(f, response_id)))
        .unwrap_or_else(|| panic!("the copy of the response: {copy_of_m2}"));
    assert_eq!(
        response_entry["content"]["content"][1]["id"],
        json!(fork_copy_id(f, k_id)),
        "{response_entry}"
    );
    assert_eq!(
        response_entry["content"]["content"][0]["citations"][0]["id"],
        json!(fork_copy_id(f, citation)),
        "{response_entry}"
    );
    // And each annotation follows the copy of its entry; the THREAD_REFERENCE
    // still names X, the JOB_REFERENCE still names J.
    let notes = annotations_of(copy_of_m2);
    assert_eq!(notes.len(), 2, "{copy_of_m2}");
    let (after_entry, note) = &notes[0];
    assert_eq!(*after_entry, fork_copy_id(f, response_id));
    assert_eq!(note["id"], json!(fork_copy_id(f, x_note.id)), "{note}");
    assert_eq!(note["kind"], "THREAD_REFERENCE", "{note}");
    assert_eq!(note["content"]["thread_id"], json!(x), "{note}");
    let (after_entry, note) = &notes[1];
    assert_eq!(*after_entry, fork_copy_id(f, answered_id));
    assert_eq!(note["id"], json!(fork_copy_id(f, j_note.id)), "{note}");
    assert_eq!(note["kind"], "JOB_REFERENCE", "{note}");
    assert_eq!(note["content"]["job_id"], json!(job), "{note}");

    // When a runner reads F's context for a1, M2's agent.
    let projected = projected_of(&context(&ctx, &runner.passport, f, Some(&analyst)).await);
    // Then the library loads it, the tool call answered by its result.
    let copied_turn = projected
        .turns()
        .iter()
        .find(|turn| turn.id().as_uuid() == fork_copy_id(f, m2))
        .unwrap_or_else(|| panic!("the copy of M2 in a1's context: {projected:?}"));
    let answered_calls: Vec<Uuid> = copied_turn
        .as_ai()
        .expect("the copy of M2 is a1's AI turn")
        .entries()
        .iter()
        .filter_map(|entry| match entry {
            TurnEntry::RuntimeToolResults(delivered) => Some(
                delivered
                    .results()
                    .iter()
                    .map(|result| result.call().as_uuid())
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .flatten()
        .collect();
    assert_eq!(answered_calls, vec![fork_copy_id(f, k_id)]);

    // When the same fork command is sent again, under a new command id.
    let facts_before = facts::count(&ctx.pool).await;
    let snapshot = stored::snapshot(&ctx.pool).await;
    let again = command(&ctx, &at_m2).await;
    // Then it is refused KEY_REUSED, and changes nothing: the store, the fact
    // log, F's messages, and no thread.forked event for it.
    fork_refused(
        &ctx,
        again,
        &at_m2,
        ReasonCode::KeyReused,
        "the same fork, again",
    )
    .await;
    assert_eq!(facts::count(&ctx.pool).await, facts_before, "no fact");
    assert_eq!(stored::snapshot(&ctx.pool).await, snapshot, "no row");
    assert_eq!(messages(&ctx, &a.passport, f).await, f_views);
    tokio::time::sleep(QUIET_WINDOW).await;
    assert!(forked.caused_by(again).is_empty(), "no thread.forked event");

    // When a message is stored in F under the id of M1's copy; and, alone,
    // with a block under the id of the copy of M1's text block.
    let mut under_copy = user_message(f, a.id, vec![text("once more")]);
    under_copy.message_id = fork_copy_id(f, m1);
    let reusing_block = user_message(
        f,
        a.id,
        vec![text_as(fork_copy_id(f, m1_block_id), "once more")],
    );
    for (refused, what) in [
        (under_copy, "a message under the id of a copy"),
        (reusing_block, "a block under the id of a copied block"),
    ] {
        let facts_before = facts::count(&ctx.pool).await;
        let sent = command(&ctx, &refused).await;
        // Then each is refused KEY_REUSED, and nothing is stored.
        message_refused(&ctx, sent, ReasonCode::KeyReused, what).await;
        assert_eq!(
            message_ids(&ctx, &a.passport, f).await,
            ids(&f_views),
            "{what}"
        );
        assert_eq!(
            facts::count(&ctx.pool).await,
            facts_before,
            "{what}: no fact"
        );
    }

    // When O's messages are erased from M1, included.
    let erase = erasure_of(o, m1, true, Some(a.id));
    let erased = command(&ctx, &erase).await;
    erase_confirmed(&ctx, erased, &erase, "erasing O from M1").await;
    assert!(message_ids(&ctx, &a.passport, o).await.is_empty());
    // Then F keeps its two messages whole.
    assert_eq!(messages(&ctx, &a.passport, f).await, f_views);

    forked.stop().await;
    ctx.teardown().await;
}
