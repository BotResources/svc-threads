//! The check that a fork's copies' ids are free. What a fork reads of its
//! origin's list and identities is the message store's
//! ([`crate::slices::message::store::head_to`], [`ids_held_by`]).
//!
//! [`ids_held_by`]: crate::slices::message::store::ids_held_by

use service_engine::error::EngineError;
use sqlx::PgConnection;
use uuid::Uuid;

use crate::slices::artifact::store::TABLE as ARTIFACT_TABLE;
use crate::slices::message::store as message_store;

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
