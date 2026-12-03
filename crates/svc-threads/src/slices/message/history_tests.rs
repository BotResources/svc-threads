use contract_threads::MessageStatus;
use contract_threads::llm::{
    AgentId, Author, Compaction, EntryId, ErrorCode, ResponseEnding, TurnEntry,
};

use super::*;
use crate::slices::message::close::{CloseKind, close};
use crate::slices::message::closure::Closing;
use crate::slices::message::draft::tests::{Writer, v7};
use crate::slices::message::state::MessageAuthor;
use crate::slices::message::state::tests::message_in;

fn agent() -> AgentId {
    AgentId::from_uuid(v7()).unwrap()
}

fn message_of(writer: &Writer, thread: Uuid, agent: AgentId, content: Content) -> MessageState {
    let mut message = message_in(&[]);
    message.id = writer.turn().as_uuid();
    message.thread_id = thread;
    message.author = MessageAuthor::Agent {
        agent,
        name: Author::new("Analyst").unwrap(),
    };
    message.content = content;
    message
}

fn answered(agent: AgentId) -> (MessageState, EntryId) {
    let mut writer = Writer::new();
    let response = writer.text_response(&["done"], Some(ResponseEnding::finished()));
    let closed = close(writer.judged_for(agent), &Closing::of(CloseKind::Complete)).unwrap();
    let message = message_of(&writer, v7(), agent, closed.content);
    (message, response)
}

fn checkpointing(thread: Uuid, agent: AgentId, covers: EntryId) -> MessageState {
    let mut writer = Writer::new();
    let entry = Compaction::new(EntryId::from_uuid(v7()).unwrap(), agent, "S", covers).unwrap();
    writer.entry(TurnEntry::from(entry));
    let content = writer.judged_for(agent).content().unwrap();
    message_of(&writer, thread, agent, content)
}

#[test]
fn a_compaction_covering_an_entry_stored_before_it_is_admitted() {
    let agent = agent();
    let (first, response) = answered(agent);
    let next = checkpointing(first.thread_id, agent, response);
    let refusal = refusal_after(&[first], &next, &next.content).unwrap();
    assert_eq!(refusal, None);
}

#[test]
fn a_compaction_covering_no_entry_of_the_thread_is_refused() {
    let agent = agent();
    let (first, _) = answered(agent);
    let next = checkpointing(first.thread_id, agent, EntryId::from_uuid(v7()).unwrap());
    let refusal = refusal_after(&[first], &next, &next.content)
        .unwrap()
        .expect("refused");
    assert_eq!(refusal.code(), ErrorCode::UnknownReference);
    assert_eq!(
        refusal.object_id(),
        Some(next.content.entries[0].id().as_uuid())
    );
}

#[test]
fn a_compaction_covering_a_message_out_of_the_conversation_is_refused() {
    let agent = agent();
    let (mut first, response) = answered(agent);
    first.status = MessageStatus::Cancelled;
    let next = checkpointing(first.thread_id, agent, response);
    assert!(
        refusal_after(&[first], &next, &next.content)
            .unwrap()
            .is_some()
    );
}
