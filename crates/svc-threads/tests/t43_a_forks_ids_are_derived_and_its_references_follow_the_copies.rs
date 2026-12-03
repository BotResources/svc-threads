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
//!   copy of the id of M1's text block, of K, of the citation and of the
//!   THREAD_REFERENCE annotation (every id is used once in a thread, T28).
//!
//! The second test is beyond the gesture, from the specification ("whatever
//! refers to one of them inside the copy refers to its copy … an id of
//! anything outside the copied messages is kept"): references that cross
//! messages. M2, an input turn, holds a compaction of a1 covering M1's
//! closing response, a mail answering M1's first response, a mail answering an entry outside
//! the thread, and a request made by M1's tool call K. In the fork, the three
//! inner references name the copies, the outside one is kept, and a runner's
//! agent context of the fork for a1 is the library's projection of the copied
//! turns — the same projection as O's, every copied id replaced. All four
//! entries are built with the pinned library (`AgentMail::with_in_reply_to`,
//! `RequestOrigin::tool_call`, `Compaction`) and stored through
//! `message.store`.
//!
//! Channels: the answers (4); the messages as a member reads them (2); a
//! runner's agent context (2); the store, the fact log and the `thread.forked`
//! events (4).

mod common;

use common::content::{
    after, ai_turn, annotations_of, block_id, call, calling, cited, closed, complete_entry,
    entries_of, job_reference, model_response, opaque, reply, result_of, results, text, text_as,
    thread_reference, to_json, warning,
};
use common::content::{
    compaction, conversation_id, input_turn, mail_replying, request_from_call, said,
};
use common::copies::{assert_copies, copies_of, ids_held_by, remapped};
use common::flows::{
    ai, command, context, create_thread, erase_confirmed, erasure_of, fork, fork_of, fork_refused,
    message_ids, message_refused, messages, projected_of, store, user_message, uuid_of,
    whole_message,
};
use common::forked::ForkedEvents;
use common::{QUIET_WINDOW, TestContext, facts, store as stored};
use contract_threads::llm::{
    BlockId, Citation, CitationId, CitationSource, ContentBlock, Conversation, Perspective,
    RequestOrigin, ResponseEnding, RuntimeToolCall, TextBlock, ToolName, Turn, TurnEntry,
};
use contract_threads::{MessageStatus, PlacedAnnotation, ReasonCode, fork_copy_id};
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

    // When a message is stored in F under the id of M1's copy; and, each
    // alone, holding a block under the id of the copy of M1's text block, a
    // tool call under the id of K's copy, a citation under the id of the
    // citation's copy, an annotation under the id of the THREAD_REFERENCE's
    // copy.
    let mut under_copy = user_message(f, a.id, vec![text("once more")]);
    under_copy.message_id = fork_copy_id(f, m1);
    let reusing_block = user_message(
        f,
        a.id,
        vec![text_as(fork_copy_id(f, m1_block_id), "once more")],
    );
    let ai_message_of = |entries: Vec<TurnEntry>, annotations: Vec<PlacedAnnotation>| {
        let message = Uuid::now_v7();
        let turn = Turn::from(ai_turn(message, &analyst, closed(entries)));
        whole_message(f, message, &analyst, &turn, annotations)
    };
    let k_again = RuntimeToolCall::new(
        BlockId::from_uuid(fork_copy_id(f, k_id)).expect("a UUIDv7"),
        ToolName::new("search").expect("a tool name"),
        opaque(&json!({ "q": "again" })),
    )
    .expect("a runtime tool call");
    let reusing_call = ai_message_of(
        [
            vec![
                calling(&[&k_again]),
                results(vec![result_of(&k_again, "again", false)]),
            ],
            reply("Again."),
        ]
        .concat(),
        Vec::new(),
    );
    let cited_again = ContentBlock::from(
        TextBlock::new(block_id(), "Cited again")
            .expect("a text")
            .with_citations(vec![Citation::new(
                CitationId::from_uuid(fork_copy_id(f, citation)).expect("a UUIDv7"),
                CitationSource::new("https://example.org/q3").expect("a citation source"),
            )])
            .expect("one citation"),
    );
    let reusing_citation = ai_message_of(
        vec![common::content::response(
            vec![cited_again],
            ResponseEnding::finished(),
            None,
        )],
        Vec::new(),
    );
    let noted = reply("Noted again.");
    let mut note_again = warning("NOTE", "once more");
    note_again.id = fork_copy_id(f, x_note.id);
    let reusing_note = ai_message_of(noted.clone(), vec![after(&noted[0], note_again)]);
    for (refused, what) in [
        (under_copy, "a message under the id of a copy"),
        (reusing_block, "a block under the id of a copied block"),
        (reusing_call, "a tool call under the id of K's copy"),
        (
            reusing_citation,
            "a citation under the id of a copied citation",
        ),
        (
            reusing_note,
            "an annotation under the id of a copied annotation",
        ),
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

/// The library's turn `turn` as copied into `fork`: every id of `copied`
/// replaced by its copy's.
fn copied_turn(turn: &Turn, fork: Uuid, copied: &std::collections::BTreeSet<Uuid>) -> Turn {
    serde_json::from_value(remapped(&to_json(turn), fork, copied))
        .expect("a copied turn is one the library loads")
}

#[tokio::test]
#[ignore = "real-infra e2e: needs Postgres (E2E_PG_ADMIN_URL), nats-server, the nats CLI and minio on PATH"]
async fn t43_references_across_messages_follow_the_copies_and_outside_ones_are_kept() {
    // Given O, owned by A; agents a1 and a2; a runner; a conversation and an
    // entry outside O.
    let ctx = TestContext::setup().await;
    let a = ctx.enrol("ada").await;
    let o = create_thread(&ctx, Some(&a), &[]).await;
    let (analyst, critic) = (ai("a1", "Analyst"), ai("a2", "Critic"));
    let runner = ctx.service_account(true);
    let (elsewhere, outside_entry) = (Uuid::now_v7(), Uuid::now_v7());
    // And M1, a1's turn: a response calling K, K's result, a closing answer.
    let k = call("search", json!({ "q": "q3" }));
    let response = TurnEntry::from(model_response(
        vec![said("Looking it up"), k.clone().into()],
        ResponseEnding::tool_use(),
        None,
    ));
    let answered = results(vec![result_of(&k, "three rows", false)]);
    let done = reply("Done.");
    let done_id = done[0].id();
    let m1 = Uuid::now_v7();
    let m1_turn = Turn::from(ai_turn(
        m1,
        &analyst,
        closed([vec![response.clone(), answered], done].concat()),
    ));
    store(
        &ctx,
        whole_message(o, m1, &analyst, &m1_turn, Vec::new()),
        MessageStatus::Completed,
    )
    .await;
    // And M2, an input turn holding a compaction of a1 covering M1's closing
    // response (the library refuses a cut between K and its result), a mail
    // of a2 answering M1's first response, a mail of a2 answering an entry
    // outside O, and a request of a2 made by K.
    let response_id = response.id().as_uuid();
    let m2 = Uuid::now_v7();
    let m2_turn = Turn::from(input_turn(
        m2,
        vec![
            compaction(&analyst, done_id, "a1 looked the figures up"),
            mail_replying(
                &critic,
                elsewhere,
                response_id,
                vec![text("About your search")],
            ),
            mail_replying(
                &critic,
                elsewhere,
                outside_entry,
                vec![text("About something else")],
            ),
            request_from_call(&critic, elsewhere, k.id(), vec![text("Run it once more")]),
        ],
    ));
    store(
        &ctx,
        whole_message(o, m2, &analyst, &m2_turn, Vec::new()),
        MessageStatus::Completed,
    )
    .await;
    let origin_views = messages(&ctx, &a.passport, o).await;
    assert_eq!(ids(&origin_views), vec![m1, m2]);
    // And a1's context of O is the library's projection of those two turns.
    let o_conversation =
        Conversation::from_parts(conversation_id(o), vec![m1_turn.clone(), m2_turn.clone()])
            .expect("O is a conversation the library accepts");
    assert_eq!(
        projected_of(&context(&ctx, &runner.passport, o, Some(&analyst)).await),
        Perspective::of(analyst.id).project(&o_conversation),
        "a1's context of O"
    );

    // When the harness forks O at M2, including it, as F.
    let f = fork(&ctx, fork_of(o, m2, true, Some(a.id), &[])).await;

    // Then (2) F's copies read as their origins, every copied id replaced.
    let f_views = messages(&ctx, &a.passport, f).await;
    assert_eq!(
        ids(&f_views),
        vec![fork_copy_id(f, m1), fork_copy_id(f, m2)]
    );
    assert_copies(&f_views, &origin_views, f, "F, at M2 included");
    // And, in M2's copy, the compaction covers the copy of M1's closing
    // response, the first mail answers the copy of M1's first response, the
    // request names the copy of K as its origin —
    // and the mail answering an entry outside O still names that entry.
    let entries: Vec<TurnEntry> = entries_of(&f_views[1]).iter().map(complete_entry).collect();
    let response_copy = fork_copy_id(f, response_id);
    match &entries[..] {
        [
            TurnEntry::Compaction(checkpoint),
            TurnEntry::AgentMail(inside),
            TurnEntry::AgentMail(outside),
            TurnEntry::AgentRequest(requested),
        ] => {
            assert_eq!(
                checkpoint.covers_up_to().as_uuid(),
                fork_copy_id(f, done_id.as_uuid())
            );
            assert_eq!(
                inside.in_reply_to().map(|id| id.as_uuid()),
                Some(response_copy)
            );
            assert_eq!(
                outside.in_reply_to().map(|id| id.as_uuid()),
                Some(outside_entry),
                "a reference outside the copied messages is kept"
            );
            assert_eq!(
                to_json(requested.origin()),
                to_json(&RequestOrigin::tool_call(
                    BlockId::from_uuid(fork_copy_id(f, k.id().as_uuid())).expect("a UUIDv7")
                )),
            );
            assert_eq!(
                requested.source_conversation(),
                conversation_id(elsewhere),
                "an outside conversation is kept"
            );
        }
        other => panic!("M2's copy holds the four incoming entries: {other:?}"),
    }

    // When a runner reads F's context for a1.
    let read = projected_of(&context(&ctx, &runner.passport, f, Some(&analyst)).await);
    // Then the library loads it, and it is the projection for a1 of the
    // copied turns.
    let copied = ids_held_by(&origin_views);
    let f_conversation = Conversation::from_parts(
        conversation_id(f),
        vec![
            copied_turn(&m1_turn, f, &copied),
            copied_turn(&m2_turn, f, &copied),
        ],
    )
    .expect("the copied turns are a conversation the library accepts");
    assert_eq!(
        read,
        Perspective::of(analyst.id).project(&f_conversation),
        "a1's context of F"
    );

    ctx.teardown().await;
}
