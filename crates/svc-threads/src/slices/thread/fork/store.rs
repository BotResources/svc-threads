//! What a fork reads of its origin, under the origin's lock, and the check
//! that its copies' ids are free. Each read is one statement whatever the
//! number of messages.

use contract_threads::MessageStatus;
use service_engine::error::EngineError;
use sqlx::PgConnection;
use uuid::Uuid;

use super::decision::Head;
use crate::fault::corrupt;
use crate::slices::artifact::store::TABLE as ARTIFACT_TABLE;
use crate::slices::message::store::{self as message_store, TABLE as MESSAGE_TABLE};

/// The origin's list from its first message to the named one, in list order,
/// when the origin holds that message. `None` otherwise — an erased message is
/// no longer one of its messages. One statement, on
/// `message_thread_created_idx`.
pub async fn head_to(
    conn: &mut PgConnection,
    origin: Uuid,
    message: Uuid,
) -> Result<Option<Head>, EngineError> {
    let rows: Vec<(Uuid, String)> = sqlx::query_as(&format!(
        "WITH named AS ( \
             SELECT created_at, id FROM {MESSAGE_TABLE} WHERE id = $2 AND thread_id = $1 \
         ) \
         SELECT m.id, m.status FROM named n \
         JOIN {MESSAGE_TABLE} m ON m.thread_id = $1 AND (m.created_at, m.id) <= (n.created_at, n.id) \
         ORDER BY m.created_at, m.id"
    ))
    .bind(origin)
    .bind(message)
    .fetch_all(conn)
    .await?;
    if rows.last().map(|(id, _)| *id) != Some(message) {
        return Ok(None);
    }
    let to_named = rows
        .into_iter()
        .map(|(id, status)| Ok((id, MessageStatus::parse(&status).map_err(corrupt)?)))
        .collect::<Result<Vec<_>, EngineError>>()?;
    Ok(Some(Head { to_named }))
}

/// Every id the messages hold — their own, their entries', blocks', citations'
/// and annotations' — as the store registers them. One statement.
pub async fn ids_held_by(
    conn: &mut PgConnection,
    messages: &[Uuid],
) -> Result<Vec<Uuid>, EngineError> {
    if messages.is_empty() {
        return Ok(Vec::new());
    }
    Ok(
        sqlx::query_scalar("SELECT id FROM threads.message_identity WHERE message_id = ANY($1)")
            .bind(messages)
            .fetch_all(conn)
            .await?,
    )
}

/// The copy ids already taken: by a message or its content, reserved by an
/// erased one, or by an artifact. Derived from a fresh fork id, none is unless
/// a writer minted one on purpose; two statements.
pub async fn copies_taken(
    conn: &mut PgConnection,
    copies: &[Uuid],
) -> Result<Vec<Uuid>, EngineError> {
    let mut taken = message_store::held_ids(conn, copies, None).await?;
    if copies.is_empty() {
        return Ok(taken);
    }
    let artifacts: Vec<Uuid> = sqlx::query_scalar(&format!(
        "SELECT id FROM {ARTIFACT_TABLE} WHERE id = ANY($1) ORDER BY id"
    ))
    .bind(copies)
    .fetch_all(conn)
    .await?;
    taken.extend(artifacts);
    taken.sort();
    taken.dedup();
    Ok(taken)
}
