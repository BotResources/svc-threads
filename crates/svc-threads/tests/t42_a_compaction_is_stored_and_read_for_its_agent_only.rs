//! **T42 — A compaction is stored as given, and read as a checkpoint by its
//! agent alone.**
//!
//! > On thread T with member A, A asks a question; agent a1 "Analyst" answers
//! > (AI message M1); agent a2 "Critic" answers (AI message M2). Playing the
//! > runner of a1, the harness opens an AI message M3 of a1 STREAMING and
//! > pushes a whole entry chunk holding a compaction of a1 that covers M1's
//! > response, then the deltas of a response, and completes it: M3 is
//! > COMPLETED and reads as an AI turn of a1 holding the compaction, the
//! > response and a completed closure, the compaction as it was sent. Playing
//! > the service of a2, the harness stores an input message M4 holding a
//! > compaction of a2 that covers M2's response: M4 reads as an input turn
//! > holding it. A asks a second question. A runner reads the agent context
//! > of a1: it is the library's projection for a1, which starts at a1's
//! > checkpoint (M0's question and M1's covered response are not in it) and holds no compaction
//! > of a2. It reads the agent context of a2: the library's projection for
//! > a2, holding a2's checkpoint and none of a1's. Read naming no agent, the
//! > conversation holds both compactions, whole. A compaction the library
//! > refuses — one that covers an entry no message of T holds — is refused
//! > MESSAGE_INVALID, and nothing is stored.
//!
//! The oracle is the library: `Perspective::of(agent)` over the turns stored.
//! The user messages' turns carry the time Threads stored them (0.13).
//!
//! Channels: the answers (4), the messages as a member reads them (2), a
//! runner's context (2), the refusal (1).

mod common;

use common::content::{
    Streamed, ai_turn, assert_same_turn, carries_its_created_at, closed, compaction,
    conversation_id, entries_of, kinds_of, observed_as, reply, to_json, turn_of,
};
use common::flows::{
    ai, command, completion, context, conversation_of, create, creation, message_confirmed,
    message_refused, message_view, open_stream, projected_of, say, store, whole_message,
};
use common::{TestContext, stream};
use contract_threads::llm::{Conversation, Perspective, ResponseEnding, Turn, TurnEntry};
use contract_threads::{MessageStatus, ReasonCode};
use uuid::Uuid;

#[tokio::test]
#[ignore = "real-infra e2e: needs Postgres (E2E_PG_ADMIN_URL), nats-server, the nats CLI and minio on PATH"]
async fn t42_a_compaction_is_stored_as_given_and_read_as_a_checkpoint_by_its_agent_alone() {
    // Given T with member A, the agents a1 and a2, and a runner.
    let ctx = TestContext::setup().await;
    let a = ctx.enrol("ada").await;
    let t = create(&ctx, creation(Some(a.id), &[])).await;
    let (analyst, critic) = (ai("a1", "Analyst"), ai("a2", "Critic"));
    let runner = ctx.service_account(true);
    let nats = ctx.nats.url();

    // And A's question, a1's answer and a2's answer, each stored whole.
    let m0 = say(&ctx, t, &a, "What do we know?").await;
    let m1 = Uuid::now_v7();
    let a1_entries = reply("The analyst's answer.");
    let a1_response = a1_entries[0].id();
    let m1_turn = Turn::from(ai_turn(m1, &analyst, closed(a1_entries)));
    store(
        &ctx,
        whole_message(t, m1, &analyst, &m1_turn, Vec::new()),
        MessageStatus::Completed,
    )
    .await;
    let m2 = Uuid::now_v7();
    let a2_entries = reply("The critic's answer.");
    let a2_response = a2_entries[0].id();
    let m2_turn = Turn::from(ai_turn(m2, &critic, closed(a2_entries)));
    store(
        &ctx,
        whole_message(t, m2, &critic, &m2_turn, Vec::new()),
        MessageStatus::Completed,
    )
    .await;

    // When a1's runner streams a compaction covering M1's response, then a
    // response, and completes M3.
    let m3 = open_stream(&ctx, t, analyst.clone()).await;
    let a1_checkpoint = compaction(
        &analyst,
        a1_response,
        "The question was asked and answered.",
    );
    let mut r3 = Streamed::start(m3, Some("m-1"));
    r3.text(&["Carrying on."], true);
    r3.complete(ResponseEnding::finished());
    let chunks = [
        vec![common::content::entry_chunk(&a1_checkpoint)],
        r3.chunks(),
    ]
    .concat();
    let (last_seq, hash) = stream::push(&nats, m3, 0, &chunks).await;
    let completed = command(&ctx, &completion(t, m3, last_seq, &hash)).await;
    // Then confirmed COMPLETED, and the message reads as the compaction as it
    // was sent, the response and a completed closure.
    message_confirmed(&ctx, completed, MessageStatus::Completed, "completing M3").await;
    let view = message_view(&ctx, &a.passport, t, m3).await;
    assert_eq!(
        kinds_of(&view),
        vec!["compaction", "model_response", "turn_closure"]
    );
    assert_eq!(
        entries_of(&view)[0]["content"],
        to_json(&a1_checkpoint),
        "the compaction reads as it was sent"
    );

    // And when a2's service stores an input message holding a compaction of a2
    // covering M2's response.
    let m4 = Uuid::now_v7();
    let a2_checkpoint = compaction(&critic, a2_response, "The critic had answered.");
    let m4_turn = Turn::from(common::content::input_turn(m4, vec![a2_checkpoint.clone()]));
    store(
        &ctx,
        whole_message(t, m4, &critic, &m4_turn, Vec::new()),
        MessageStatus::Completed,
    )
    .await;
    // Then it reads as an input turn holding it.
    let view = message_view(&ctx, &a.passport, t, m4).await;
    assert_eq!(kinds_of(&view), vec!["compaction"]);
    assert_same_turn(&turn_of(&view), &m4_turn, "the input message");

    // And A asks a second question.
    let m5 = say(&ctx, t, &a, "And now?").await;

    // Then the agent context of a1 is the library's projection for a1.
    let m3_turn = turn_of(&view_of(&ctx, &a, t, m3).await);
    let mut stored = vec![
        Turn::from(common::content::input_turn(
            m0,
            vec![entry_of_message(&ctx, &a, t, m0).await],
        )),
        m1_turn.clone(),
        m2_turn.clone(),
        m3_turn,
        m4_turn.clone(),
        Turn::from(common::content::input_turn(
            m5,
            vec![entry_of_message(&ctx, &a, t, m5).await],
        )),
    ];
    let for_a1 = context(&ctx, &runner.passport, t, Some(&analyst)).await;
    let for_a2 = context(&ctx, &runner.passport, t, Some(&critic)).await;
    let whole = context(&ctx, &runner.passport, t, None).await;
    for (question, position) in [(m0, 0), (m5, 5)] {
        let view = message_view(&ctx, &a.passport, t, question).await;
        let observed = carries_its_created_at(&whole, &view, "a question's turn");
        stored[position] = observed_as(stored[position].clone(), observed);
    }
    let conversation = Conversation::from_parts(conversation_id(t), stored)
        .expect("the thread is a conversation the library accepts");
    assert_eq!(
        conversation_of(&whole),
        conversation,
        "read naming no agent, the conversation holds both compactions, whole"
    );
    let a1_projected = projected_of(&for_a1);
    assert_eq!(
        a1_projected,
        Perspective::of(analyst.id).project(&conversation),
        "the agent context of a1 is the library's"
    );
    let a1_turns: Vec<Uuid> = a1_projected
        .turns()
        .iter()
        .map(|turn| turn.id().as_uuid())
        .collect();
    assert!(
        !a1_turns.contains(&m0),
        "a1's context starts at its checkpoint: {a1_turns:?}"
    );
    assert!(
        a1_turns.contains(&m3),
        "and holds the turn of the checkpoint"
    );
    let a1_text = to_json(&a1_projected).to_string();
    assert!(
        !a1_text.contains("The analyst's answer."),
        "the covered response is not in a1's context"
    );
    assert!(a1_text.contains(&entry_uuid(&a1_checkpoint)));
    assert!(
        !a1_text.contains(&entry_uuid(&a2_checkpoint)),
        "a1 never sees the compaction of a2"
    );

    // And the agent context of a2 is the library's projection for a2.
    let a2_projected = projected_of(&for_a2);
    assert_eq!(
        a2_projected,
        Perspective::of(critic.id).project(&conversation),
        "the agent context of a2 is the library's"
    );
    let a2_text = to_json(&a2_projected).to_string();
    assert!(a2_text.contains(&entry_uuid(&a2_checkpoint)));
    assert!(
        !a2_text.contains(&entry_uuid(&a1_checkpoint)),
        "a2 never sees the compaction of a1"
    );

    // When a compaction covers an entry no message of T holds.
    let refused_message = Uuid::now_v7();
    let unknown = common::content::entry_id();
    let refused_turn = Turn::from(ai_turn(
        refused_message,
        &analyst,
        closed(vec![compaction(&analyst, unknown, "Covering nothing.")]),
    ));
    let refused = command(
        &ctx,
        &whole_message(t, refused_message, &analyst, &refused_turn, Vec::new()),
    )
    .await;
    // Then it is refused MESSAGE_INVALID, and nothing is stored.
    message_refused(
        &ctx,
        refused,
        ReasonCode::MessageInvalid,
        "a compaction that covers no entry of the thread",
    )
    .await;
    assert_eq!(
        common::flows::message_ids(&ctx, &a.passport, t).await.len(),
        6,
        "the refused message is not stored"
    );
}

async fn view_of(
    ctx: &TestContext,
    who: &common::Person,
    t: Uuid,
    message: Uuid,
) -> serde_json::Value {
    message_view(ctx, &who.passport, t, message).await
}

/// The entry of the single-entry message `message`, as the library's.
async fn entry_of_message(
    ctx: &TestContext,
    who: &common::Person,
    t: Uuid,
    message: Uuid,
) -> TurnEntry {
    let view = view_of(ctx, who, t, message).await;
    common::content::complete_entry(&entries_of(&view)[0])
}

fn entry_uuid(entry: &TurnEntry) -> String {
    entry.id().as_uuid().to_string()
}
