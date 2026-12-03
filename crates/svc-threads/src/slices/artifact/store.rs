//! `threads.artifact` through the engine's `Persistence` seam, soft EDA. A
//! batch read is two statements: the artifacts, and the members of their
//! threads. The aggregate lists its blob reference, so that the pipeline
//! releases the bytes when the artifact is deleted (`cx.delete`) — unless
//! another artifact holds the same reference.
//!
//! A reference is shared once a fork copies an artifact: the copy holds the
//! bytes of the artifact it copies. The engine's release marks the blob
//! orphaned, and its reaper deletes an orphaned blob past the orphan window
//! whoever else holds it, so an artifact that shares its reference lists none:
//! its deletion releases nothing, and [`super::lifecycle::purge_unheld`] —
//! scheduled by every removal, run once the removal committed — deletes the
//! bytes when no artifact holds them any more. Two removals of the last two
//! holders, each under its own thread's lock, may both read the other as a
//! holder: each schedules the purge, and the one that runs after both
//! commits finds no holder and purges. A new holder only appears through a
//! fork, under the lock of the thread of an artifact that holds the
//! reference, so an artifact read as its reference's sole holder stays so
//! until its own transaction ends.
//!
//! ENGINE GAP (br-service-engine v0.4.2): blobs offer no server-side object
//! copy, and no server-side read or write of bytes — only a presigned upload
//! to a client, a presigned read, a head and a purge. A fork therefore shares
//! the bytes it copies instead of copying them. One consequence: a read access
//! signed for an artifact before its removal keeps reading those bytes until
//! it expires (the engine's download TTL) while another artifact holds them.
//! A server-side copy of a blob would let a fork own bytes of its own.

use std::collections::{BTreeSet, HashMap};

use futures_util::future::BoxFuture;
use service_engine::BlobRef;
use service_engine::error::EngineError;
use service_engine::persistence::{Aggregate, Persistence, PersistenceStyle, RowBatch};
use sqlx::{PgConnection, Row};
use uuid::Uuid;

use super::state::{ArtifactState, ArtifactStatus};
use crate::facts::{self, Fact, FactNoun};
use crate::fault::corrupt;

pub const TABLE: &str = "threads.artifact";

pub struct ArtifactStore;

impl Persistence for ArtifactStore {
    type Aggregate = ArtifactState;
    type Key = Uuid;
    type Event = Fact;

    const STYLE: PersistenceStyle = PersistenceStyle::SoftEda;

    fn lock<'a>(
        conn: &'a mut PgConnection,
        key: &'a Uuid,
    ) -> BoxFuture<'a, Result<(), EngineError>> {
        Self::row_lock(conn, TABLE, key)
    }

    fn read_many<'a>(
        conn: &'a mut PgConnection,
        keys: &'a [Uuid],
    ) -> RowBatch<'a, Uuid, ArtifactState> {
        Box::pin(async move { read_many(conn, keys).await })
    }

    fn save<'a>(
        conn: &'a mut PgConnection,
        artifact: &'a ArtifactState,
        facts: &'a [Fact],
    ) -> BoxFuture<'a, Result<(), EngineError>> {
        Box::pin(async move {
            sqlx::query(&format!(
                "UPDATE {TABLE} SET message_id = $2, status = $3, version = $4 WHERE id = $1"
            ))
            .bind(artifact.id)
            .bind(artifact.message_id)
            .bind(artifact.status.as_db())
            .bind(artifact.version)
            .execute(&mut *conn)
            .await?;
            facts::append(
                conn,
                FactNoun::Artifact,
                artifact.id,
                artifact.version,
                facts,
            )
            .await
        })
    }

    fn create<'a>(
        conn: &'a mut PgConnection,
        artifact: &'a ArtifactState,
        facts: &'a [Fact],
    ) -> BoxFuture<'a, Result<(), EngineError>> {
        Box::pin(async move {
            insert_rows(conn, std::slice::from_ref(artifact)).await?;
            facts::append(
                conn,
                FactNoun::Artifact,
                artifact.id,
                artifact.version,
                facts,
            )
            .await
        })
    }

    fn delete<'a>(
        conn: &'a mut PgConnection,
        key: &'a Uuid,
    ) -> BoxFuture<'a, Result<(), EngineError>> {
        Box::pin(async move {
            sqlx::query(&format!("DELETE FROM {TABLE} WHERE id = $1"))
                .bind(key)
                .execute(conn)
                .await?;
            Ok(())
        })
    }
}

impl Aggregate for ArtifactState {
    type Store = ArtifactStore;

    fn key(&self) -> Uuid {
        self.id
    }

    fn pending_events(&self) -> &[Fact] {
        &self.pending
    }

    /// None while another artifact holds the same reference: see the module.
    fn blob_refs(&self) -> Vec<BlobRef> {
        if self.blob_shared {
            Vec::new()
        } else {
            vec![BlobRef(self.blob_ref)]
        }
    }
}

async fn read_many(
    conn: &mut PgConnection,
    keys: &[Uuid],
) -> Result<Vec<(Uuid, ArtifactState)>, EngineError> {
    let rows = sqlx::query(&format!(
        "SELECT a.id, a.thread_id, a.message_id, a.name, a.media_type, a.size, a.sha256, \
                a.blob_ref, a.status, a.created_at, a.version, \
                EXISTS (SELECT 1 FROM {TABLE} o \
                        WHERE o.blob_ref = a.blob_ref AND o.id <> a.id) AS blob_shared \
         FROM {TABLE} a WHERE a.id = ANY($1)"
    ))
    .bind(keys)
    .fetch_all(&mut *conn)
    .await?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut artifacts = Vec::with_capacity(rows.len());
    for row in &rows {
        let status: String = row.try_get("status")?;
        artifacts.push(ArtifactState {
            id: row.try_get("id")?,
            thread_id: row.try_get("thread_id")?,
            message_id: row.try_get("message_id")?,
            name: row.try_get("name")?,
            media_type: row.try_get("media_type")?,
            size: row.try_get("size")?,
            sha256: row.try_get("sha256")?,
            blob_ref: row.try_get("blob_ref")?,
            blob_shared: row.try_get("blob_shared")?,
            status: ArtifactStatus::from_db(&status).map_err(corrupt)?,
            created_at: row.try_get("created_at")?,
            version: row.try_get("version")?,
            members: BTreeSet::new(),
            pending: Vec::new(),
        });
    }
    let threads: Vec<Uuid> = artifacts
        .iter()
        .map(|artifact| artifact.thread_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let members: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "SELECT thread_id, user_id FROM threads.thread_member WHERE thread_id = ANY($1)",
    )
    .bind(&threads)
    .fetch_all(conn)
    .await?;
    let mut by_thread: HashMap<Uuid, BTreeSet<Uuid>> = HashMap::new();
    for (thread, user) in members {
        by_thread.entry(thread).or_default().insert(user);
    }
    Ok(artifacts
        .into_iter()
        .map(|mut artifact| {
            artifact.members = by_thread
                .get(&artifact.thread_id)
                .cloned()
                .unwrap_or_default();
            (artifact.id, artifact)
        })
        .collect())
}

/// Inserts artifact rows, in one statement whatever their number: an upload
/// request's, or the copies of a fork. Their facts are their caller's.
pub async fn insert_rows(
    conn: &mut PgConnection,
    artifacts: &[ArtifactState],
) -> Result<(), EngineError> {
    if artifacts.is_empty() {
        return Ok(());
    }
    let count = artifacts.len();
    let mut ids = Vec::with_capacity(count);
    let mut threads = Vec::with_capacity(count);
    let mut messages = Vec::with_capacity(count);
    let mut names = Vec::with_capacity(count);
    let mut media_types = Vec::with_capacity(count);
    let mut sizes = Vec::with_capacity(count);
    let mut digests = Vec::with_capacity(count);
    let mut blobs = Vec::with_capacity(count);
    let mut statuses = Vec::with_capacity(count);
    let mut created = Vec::with_capacity(count);
    let mut versions = Vec::with_capacity(count);
    for artifact in artifacts {
        ids.push(artifact.id);
        threads.push(artifact.thread_id);
        messages.push(artifact.message_id);
        names.push(artifact.name.as_str());
        media_types.push(artifact.media_type.as_str());
        sizes.push(artifact.size);
        digests.push(artifact.sha256.as_str());
        blobs.push(artifact.blob_ref);
        statuses.push(artifact.status.as_db());
        created.push(artifact.created_at);
        versions.push(artifact.version);
    }
    sqlx::query(&format!(
        "INSERT INTO {TABLE} (id, thread_id, message_id, name, media_type, size, sha256, \
             blob_ref, status, created_at, version) \
         SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::text[], $5::text[], \
                              $6::bigint[], $7::text[], $8::uuid[], $9::text[], \
                              $10::timestamptz[], $11::bigint[])"
    ))
    .bind(&ids)
    .bind(&threads)
    .bind(&messages)
    .bind(&names)
    .bind(&media_types)
    .bind(&sizes)
    .bind(&digests)
    .bind(&blobs)
    .bind(&statuses)
    .bind(&created)
    .bind(&versions)
    .execute(conn)
    .await?;
    Ok(())
}

/// The `ATTACHED` artifacts of `messages` of a thread: those a fork copies
/// with them. Three statements.
pub async fn attached_to(
    conn: &mut PgConnection,
    thread: Uuid,
    messages: &[Uuid],
) -> Result<Vec<ArtifactState>, EngineError> {
    let ids = ids_of_messages(conn, thread, messages).await?;
    Ok(read_many(conn, &ids)
        .await?
        .into_iter()
        .map(|(_, artifact)| artifact)
        .filter(|artifact| artifact.status == ArtifactStatus::Attached)
        .collect())
}

/// The artifacts of a thread, attached or not.
pub async fn ids_of_thread(
    conn: &mut PgConnection,
    thread: Uuid,
) -> Result<Vec<Uuid>, EngineError> {
    Ok(sqlx::query_scalar(&format!(
        "SELECT id FROM {TABLE} WHERE thread_id = $1 ORDER BY id"
    ))
    .bind(thread)
    .fetch_all(conn)
    .await?)
}

/// The artifacts attached to any of `messages` of a thread.
pub async fn ids_of_messages(
    conn: &mut PgConnection,
    thread: Uuid,
    messages: &[Uuid],
) -> Result<Vec<Uuid>, EngineError> {
    if messages.is_empty() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_scalar(&format!(
        "SELECT id FROM {TABLE} WHERE thread_id = $1 AND message_id = ANY($2) ORDER BY id"
    ))
    .bind(thread)
    .bind(messages)
    .fetch_all(conn)
    .await?)
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;

    fn attached(blob_shared: bool) -> ArtifactState {
        ArtifactState {
            id: Uuid::now_v7(),
            thread_id: Uuid::now_v7(),
            message_id: Some(Uuid::now_v7()),
            name: "report.csv".into(),
            media_type: "text/csv".into(),
            size: 3,
            sha256: "a".repeat(64),
            blob_ref: Uuid::now_v7(),
            blob_shared,
            status: ArtifactStatus::Attached,
            created_at: Utc::now(),
            version: 2,
            members: BTreeSet::new(),
            pending: Vec::new(),
        }
    }

    /// The engine orphans the references an aggregate lists when it is
    /// deleted, and its reaper deletes an orphaned blob whoever else holds it:
    /// an artifact whose bytes another holds lists none.
    #[test]
    fn an_artifact_lists_its_blob_only_while_no_other_artifact_holds_it() {
        let sole = attached(false);
        assert_eq!(sole.blob_refs(), [BlobRef(sole.blob_ref)]);
        assert!(attached(true).blob_refs().is_empty());
    }
}
