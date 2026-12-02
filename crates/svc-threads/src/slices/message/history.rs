//! The judgment of a compaction against its thread. The library rules a
//! compaction over the whole history before it — the entry it covers must be
//! there, with no runtime call of its agent left open — so a turn judged alone
//! cannot rule it: the turn is loaded after the messages stored before it.

use contract_threads::llm::{ConversationId, Error, RecordSet, TurnEntryKind};
use service_engine::error::EngineError;
use service_engine::persistence::Persistence;
use sqlx::PgConnection;
use uuid::Uuid;

use super::content::Content;
use super::state::MessageState;
use super::store::MessageStore;
use crate::fault::corrupt;

pub fn holds_compaction(content: &Content) -> bool {
    content
        .entries
        .iter()
        .any(|entry| entry.kind() == TurnEntryKind::Compaction)
}

/// The library's refusal of `content`, held by `message`, after the stored
/// messages `before` it, in list order. A message still streaming has no stored
/// content yet: nothing of it can be covered.
pub fn refusal_after(
    before: &[MessageState],
    message: &MessageState,
    content: &Content,
) -> Result<Option<Error>, EngineError> {
    let conversation = ConversationId::from_uuid(message.thread_id).map_err(corrupt)?;
    let mut turns = Vec::new();
    let mut entries = Vec::new();
    let mut blocks = Vec::new();
    for held in before
        .iter()
        .filter(|held| held.in_conversation() && !held.content.is_empty())
    {
        let (held_entries, held_blocks) = held.content.complete_rows();
        turns.push(held.turn_record()?);
        entries.extend(held_entries);
        blocks.extend(held_blocks);
    }
    let history = RecordSet::new()
        .with_turns(turns.clone())
        .with_entries(entries.clone())
        .with_blocks(blocks.clone());
    let (own_entries, own_blocks) = content.complete_rows();
    turns.push(message.turn_record()?);
    entries.extend(own_entries);
    blocks.extend(own_blocks);
    let whole = RecordSet::new()
        .with_turns(turns)
        .with_entries(entries)
        .with_blocks(blocks);
    match whole.into_conversation(conversation) {
        Ok(_) => Ok(None),
        Err(error) => {
            history.into_conversation(conversation).map_err(corrupt)?;
            Ok(Some(error))
        }
    }
}

/// The library's refusal of a compaction `content` holds, when `message` holds
/// one; the thread is read only then.
pub async fn compaction_refusal(
    conn: &mut PgConnection,
    message: &MessageState,
    content: &Content,
) -> Result<Option<Error>, EngineError> {
    if !holds_compaction(content) {
        return Ok(None);
    }
    let ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM threads.message \
         WHERE thread_id = $1 AND (created_at, id) < ($2, $3) ORDER BY created_at, id",
    )
    .bind(message.thread_id)
    .bind(message.created_at)
    .bind(message.id)
    .fetch_all(&mut *conn)
    .await?;
    let mut held = MessageStore::read_many(conn, &ids).await?;
    held.sort_by_key(|(_, message)| (message.created_at, message.id));
    let before: Vec<MessageState> = held.into_iter().map(|(_, message)| message).collect();
    refusal_after(&before, message, content)
}

#[cfg(test)]
#[path = "history_tests.rs"]
mod tests;
