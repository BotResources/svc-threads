use std::collections::{BTreeSet, HashMap};

use chrono::{DateTime, SecondsFormat, SubsecRound, TimeDelta, Utc};

use contract_threads::llm::{
    ActorRef, AgentId, Author, BlockId, BlockRecord, ContentBlockKind, EntryId, EntryRecord,
    HumanId, ObservedAt, OpaqueJson, RepresentationState, TurnEntryKind, TurnId, TurnKind,
};
use contract_threads::{
    Annotation, AnnotationBody, AnnotationKind, MessageStatus, PlacedAnnotation,
};
use futures_util::future::BoxFuture;
use service_engine::error::EngineError;
use service_engine::persistence::{
    Aggregate, CohortIndex, Persistence, PersistenceStyle, RowBatch,
};
use service_engine::{Cohort, KeyCeiling};
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, PgPool, Row};
use uuid::Uuid;

use super::closure::Kind;
use super::content::Content;
use super::state::{MessageAuthor, MessageChange, MessageState, turn_kind_of_db};
use crate::directory::KNOWN_USERS_TABLE;
use crate::facts::{self, FactNoun};
use crate::fault::{corrupt, encode};
use crate::slices::thread::state::{MEMBER_DIM, UnknownStoredValue};

pub const TABLE: &str = "threads.message";

/// The ids of erased messages, entries, blocks and annotations, kept reserved
/// for the life of their thread (removed with it by cascade). Ids only, never
/// content.
pub const ERASED_IDENTITY_TABLE: &str = "threads.erased_identity";

pub const CONTENT_SCHEMA: &str = contract_threads::llm::CONVERSATION_SCHEMA;

pub struct MessageStore;

impl Persistence for MessageStore {
    type Aggregate = MessageState;
    type Key = Uuid;
    type Event = MessageChange;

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
    ) -> RowBatch<'a, Uuid, MessageState> {
        Box::pin(async move { read_many(conn, keys).await })
    }

    fn save<'a>(
        conn: &'a mut PgConnection,
        message: &'a MessageState,
        changes: &'a [MessageChange],
    ) -> BoxFuture<'a, Result<(), EngineError>> {
        Box::pin(async move {
            sqlx::query(&format!(
                "UPDATE {TABLE} SET status = $2, deleted = $3, version = $4, edited_at = $5 \
                 WHERE id = $1"
            ))
            .bind(message.id)
            .bind(message.status.as_str())
            .bind(message.deleted)
            .bind(message.version)
            .bind(message.edited_at)
            .execute(&mut *conn)
            .await?;
            write_changes(conn, message, changes).await
        })
    }

    fn create<'a>(
        conn: &'a mut PgConnection,
        message: &'a MessageState,
        changes: &'a [MessageChange],
    ) -> BoxFuture<'a, Result<(), EngineError>> {
        Box::pin(async move {
            insert_rows(conn, &[message]).await?;
            write_changes(conn, message, changes).await
        })
    }
}

impl Aggregate for MessageState {
    type Store = MessageStore;

    fn key(&self) -> Uuid {
        self.id
    }

    fn pending_events(&self) -> &[MessageChange] {
        &self.pending
    }
}

async fn write_changes(
    conn: &mut PgConnection,
    message: &MessageState,
    changes: &[MessageChange],
) -> Result<(), EngineError> {
    for change in changes {
        match change {
            MessageChange::ContentWritten => {
                remove_content(conn, message.id).await?;
                write_content(conn, message.id, &message.content).await?;
            }
            MessageChange::ContentRemoved => remove_content(conn, message.id).await?,
            MessageChange::Recorded(_) => {}
        }
    }
    facts::append(
        conn,
        FactNoun::Message,
        message.id,
        message.version,
        &message.pending_facts(),
    )
    .await
}

async fn remove_content(conn: &mut PgConnection, message: Uuid) -> Result<(), EngineError> {
    for statement in [
        "DELETE FROM threads.message_annotation WHERE message_id = $1",
        "DELETE FROM threads.entry_block WHERE message_id = $1",
        "DELETE FROM threads.message_entry WHERE message_id = $1",
        "DELETE FROM threads.message_identity WHERE message_id = $1 AND id <> $1",
        "DELETE FROM threads.message_block WHERE message_id = $1",
        "DELETE FROM threads.message_item WHERE message_id = $1",
    ] {
        sqlx::query(statement)
            .bind(message)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// Inserts message rows, each holding its own id, in two statements whatever
/// their number: a stored message's, or the copies of a fork. Their content
/// and facts are their caller's.
pub async fn insert_rows(
    conn: &mut PgConnection,
    messages: &[&MessageState],
) -> Result<(), EngineError> {
    if messages.is_empty() {
        return Ok(());
    }
    let count = messages.len();
    let mut ids = Vec::with_capacity(count);
    let mut threads = Vec::with_capacity(count);
    let mut users = Vec::with_capacity(count);
    let mut agents = Vec::with_capacity(count);
    let mut names = Vec::with_capacity(count);
    let mut jobs = Vec::with_capacity(count);
    let mut statuses = Vec::with_capacity(count);
    let mut deleted = Vec::with_capacity(count);
    let mut created = Vec::with_capacity(count);
    let mut edited = Vec::with_capacity(count);
    let mut versions = Vec::with_capacity(count);
    let mut turn_kinds = Vec::with_capacity(count);
    let mut observed = Vec::with_capacity(count);
    for message in messages {
        let (user, agent, name) = match &message.author {
            MessageAuthor::User { user_id, .. } => (Some(*user_id), None, None),
            MessageAuthor::Agent { agent, name } => {
                (None, Some(agent.as_uuid()), Some(name.as_str()))
            }
        };
        ids.push(message.id);
        threads.push(message.thread_id);
        users.push(user);
        agents.push(agent);
        names.push(name);
        jobs.push(message.job_id);
        statuses.push(message.status.as_str());
        deleted.push(message.deleted);
        created.push(message.created_at);
        edited.push(message.edited_at);
        versions.push(message.version);
        turn_kinds.push(message.turn_kind.as_str());
        observed.push(message.observed_at.as_ref().map(ObservedAt::as_str));
    }
    sqlx::query(&format!(
        "INSERT INTO {TABLE} (id, thread_id, author_user_id, author_agent_id, \
             author_ai_name, job_id, status, deleted, created_at, edited_at, version, \
             content_schema, turn_kind, observed_at) \
         SELECT m.id, m.thread_id, m.author_user_id, m.author_agent_id, m.author_ai_name, \
                m.job_id, m.status, m.deleted, m.created_at, m.edited_at, m.version, $14, \
                m.turn_kind, m.observed_at \
         FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::uuid[], $5::text[], \
                     $6::uuid[], $7::text[], $8::bool[], $9::timestamptz[], \
                     $10::timestamptz[], $11::bigint[], $12::text[], $13::text[]) \
              AS m(id, thread_id, author_user_id, author_agent_id, author_ai_name, job_id, \
                   status, deleted, created_at, edited_at, version, turn_kind, observed_at)"
    ))
    .bind(&ids)
    .bind(&threads)
    .bind(&users)
    .bind(&agents)
    .bind(&names)
    .bind(&jobs)
    .bind(&statuses)
    .bind(&deleted)
    .bind(&created)
    .bind(&edited)
    .bind(&versions)
    .bind(&turn_kinds)
    .bind(&observed)
    .bind(CONTENT_SCHEMA)
    .execute(&mut *conn)
    .await?;
    let identities: Vec<(Uuid, Uuid)> = ids.iter().map(|id| (*id, *id)).collect();
    insert_identities(conn, &identities).await
}

/// Writes a message's content: its entries, blocks, annotations and the ids
/// they hold.
pub async fn write_content(
    conn: &mut PgConnection,
    message: Uuid,
    content: &Content,
) -> Result<(), EngineError> {
    write_contents(conn, &[(message, content)]).await
}

/// Writes the content of several messages in four statements whatever their
/// number: entries, blocks, annotations, and the ids they hold. Each row's
/// position is its place in its own message.
pub async fn write_contents(
    conn: &mut PgConnection,
    contents: &[(Uuid, &Content)],
) -> Result<(), EngineError> {
    insert_entries(conn, contents).await?;
    insert_blocks(conn, contents).await?;
    insert_annotations(conn, contents).await?;
    let identities: Vec<(Uuid, Uuid)> = contents
        .iter()
        .flat_map(|(message, content)| content.identities().into_iter().map(|id| (id, *message)))
        .collect();
    insert_identities(conn, &identities).await
}

fn json_of(payload: &OpaqueJson) -> Result<serde_json::Value, EngineError> {
    serde_json::to_value(payload).map_err(|source| encode("a record payload", source))
}

fn sender_of(entry: &EntryRecord) -> Result<(Option<&'static str>, Option<Uuid>), EngineError> {
    Ok(match entry.sender() {
        None => (None, None),
        Some(ActorRef::Human { id, .. }) => (Some("human"), Some(id.as_uuid())),
        Some(ActorRef::Agent { id, .. }) => (Some("agent"), Some(id.as_uuid())),
        Some(_) => {
            return Err(corrupt(UnknownStoredValue {
                column: "message_entry.sender_kind",
                value: "a sender of a later library".to_owned(),
            }));
        }
    })
}

async fn insert_entries(
    conn: &mut PgConnection,
    contents: &[(Uuid, &Content)],
) -> Result<(), EngineError> {
    let count: usize = contents.iter().map(|(_, c)| c.entries.len()).sum();
    if count == 0 {
        return Ok(());
    }
    let mut messages = Vec::with_capacity(count);
    let mut ids = Vec::with_capacity(count);
    let mut positions = Vec::with_capacity(count);
    let mut kinds = Vec::with_capacity(count);
    let mut states = Vec::with_capacity(count);
    let mut sender_kinds = Vec::with_capacity(count);
    let mut sender_ids = Vec::with_capacity(count);
    let mut authors = Vec::with_capacity(count);
    let mut observed = Vec::with_capacity(count);
    let mut payloads = Vec::with_capacity(count);
    for (message, content) in contents {
        for (position, entry) in content.entries.iter().enumerate() {
            let (sender_kind, sender_id) = sender_of(entry)?;
            messages.push(*message);
            ids.push(entry.id().as_uuid());
            positions.push(position as i32);
            kinds.push(entry.kind().as_str());
            states.push(entry.state().as_str());
            sender_kinds.push(sender_kind);
            sender_ids.push(sender_id);
            authors.push(entry.author().map(|author| author.as_str().to_owned()));
            observed.push(entry.observed_at().map(|at| at.as_str().to_owned()));
            payloads.push(json_of(entry.payload())?);
        }
    }
    sqlx::query(
        "INSERT INTO threads.message_entry \
             (id, message_id, position, kind, state, sender_kind, sender_id, author, \
              observed_at, payload) \
         SELECT e.id, e.message_id, e.position, e.kind, e.state, e.sender_kind, e.sender_id, \
                e.author, e.observed_at, e.payload \
         FROM unnest($1::uuid[], $2::uuid[], $3::int[], $4::text[], $5::text[], $6::text[], \
                     $7::uuid[], $8::text[], $9::text[], $10::jsonb[]) \
              AS e(message_id, id, position, kind, state, sender_kind, sender_id, author, \
                   observed_at, payload)",
    )
    .bind(&messages)
    .bind(&ids)
    .bind(&positions)
    .bind(&kinds)
    .bind(&states)
    .bind(&sender_kinds)
    .bind(&sender_ids)
    .bind(&authors)
    .bind(&observed)
    .bind(&payloads)
    .execute(conn)
    .await?;
    Ok(())
}

async fn insert_blocks(
    conn: &mut PgConnection,
    contents: &[(Uuid, &Content)],
) -> Result<(), EngineError> {
    let count: usize = contents.iter().map(|(_, c)| c.blocks.len()).sum();
    if count == 0 {
        return Ok(());
    }
    let mut messages = Vec::with_capacity(count);
    let mut ids = Vec::with_capacity(count);
    let mut entries = Vec::with_capacity(count);
    let mut parents = Vec::with_capacity(count);
    let mut positions = Vec::with_capacity(count);
    let mut kinds = Vec::with_capacity(count);
    let mut states = Vec::with_capacity(count);
    let mut calls = Vec::with_capacity(count);
    let mut observed = Vec::with_capacity(count);
    let mut payloads = Vec::with_capacity(count);
    for (message, content) in contents {
        for (position, block) in content.blocks.iter().enumerate() {
            messages.push(*message);
            ids.push(block.id().as_uuid());
            entries.push(block.entry().as_uuid());
            parents.push(block.parent().map(|parent| parent.as_uuid()));
            positions.push(position as i32);
            kinds.push(block.kind().as_str());
            states.push(block.state().as_str());
            calls.push(block.call().map(|call| call.as_uuid()));
            observed.push(block.observed_at().map(|at| at.as_str().to_owned()));
            payloads.push(json_of(block.payload())?);
        }
    }
    sqlx::query(
        "INSERT INTO threads.entry_block \
             (id, message_id, entry_id, parent_id, position, kind, state, call_id, observed_at, \
              payload) \
         SELECT b.id, b.message_id, b.entry_id, b.parent_id, b.position, b.kind, b.state, \
                b.call_id, b.observed_at, b.payload \
         FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::uuid[], $5::int[], $6::text[], \
                     $7::text[], $8::uuid[], $9::text[], $10::jsonb[]) \
              AS b(message_id, id, entry_id, parent_id, position, kind, state, call_id, \
                   observed_at, payload)",
    )
    .bind(&messages)
    .bind(&ids)
    .bind(&entries)
    .bind(&parents)
    .bind(&positions)
    .bind(&kinds)
    .bind(&states)
    .bind(&calls)
    .bind(&observed)
    .bind(&payloads)
    .execute(conn)
    .await?;
    Ok(())
}

pub fn positions_after_their_entry(annotations: &[PlacedAnnotation]) -> Vec<usize> {
    let mut seen: HashMap<Uuid, usize> = HashMap::new();
    annotations
        .iter()
        .map(|placed| {
            let next = seen.entry(placed.after_entry_id).or_default();
            let position = *next;
            *next += 1;
            position
        })
        .collect()
}

async fn insert_annotations(
    conn: &mut PgConnection,
    contents: &[(Uuid, &Content)],
) -> Result<(), EngineError> {
    let count: usize = contents.iter().map(|(_, c)| c.annotations.len()).sum();
    if count == 0 {
        return Ok(());
    }
    let mut messages = Vec::with_capacity(count);
    let mut ids = Vec::with_capacity(count);
    let mut after = Vec::with_capacity(count);
    let mut positions = Vec::with_capacity(count);
    let mut kinds = Vec::with_capacity(count);
    let mut bodies = Vec::with_capacity(count);
    for (message, content) in contents {
        for (placed, position) in content
            .annotations
            .iter()
            .zip(positions_after_their_entry(&content.annotations))
        {
            messages.push(*message);
            ids.push(placed.annotation.id);
            after.push(placed.after_entry_id);
            positions.push(position as i32);
            kinds.push(placed.annotation.kind().as_str());
            bodies.push(annotation_content(&placed.annotation.body)?);
        }
    }
    sqlx::query(
        "INSERT INTO threads.message_annotation \
             (id, message_id, after_entry_id, position, kind, content) \
         SELECT a.id, a.message_id, a.after_entry_id, a.position, a.kind, a.content \
         FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::int[], $5::text[], $6::jsonb[]) \
              AS a(message_id, id, after_entry_id, position, kind, content)",
    )
    .bind(&messages)
    .bind(&ids)
    .bind(&after)
    .bind(&positions)
    .bind(&kinds)
    .bind(&bodies)
    .execute(conn)
    .await?;
    Ok(())
}

fn annotation_content(body: &AnnotationBody) -> Result<serde_json::Value, EngineError> {
    let mut value = serde_json::to_value(body).map_err(|source| encode("an annotation", source))?;
    Ok(value
        .get_mut("content")
        .map(serde_json::Value::take)
        .unwrap_or(serde_json::Value::Null))
}

fn annotation_body(kind: &str, content: serde_json::Value) -> Result<AnnotationBody, EngineError> {
    let kind = AnnotationKind::parse(kind).map_err(corrupt)?;
    serde_json::from_value(serde_json::json!({ "kind": kind.as_str(), "content": content }))
        .map_err(corrupt)
}

/// Registers held ids, each `(id, message holding it)`, in one statement: an
/// id is used once in its thread ([`held_ids`]).
pub async fn insert_identities(
    conn: &mut PgConnection,
    identities: &[(Uuid, Uuid)],
) -> Result<(), EngineError> {
    if identities.is_empty() {
        return Ok(());
    }
    let (ids, messages): (Vec<Uuid>, Vec<Uuid>) = identities.iter().copied().unzip();
    sqlx::query(
        "INSERT INTO threads.message_identity (id, message_id) \
         SELECT * FROM unnest($1::uuid[], $2::uuid[])",
    )
    .bind(&ids)
    .bind(&messages)
    .execute(conn)
    .await?;
    Ok(())
}

/// The ids among `ids` that are held: by a message (other than `except`), or
/// reserved by a message erased from a thread that still exists
/// ([`ERASED_IDENTITY_TABLE`]). An id is used once in its thread, for the
/// life of the thread, erasure included.
pub async fn held_ids(
    conn: &mut PgConnection,
    ids: &[Uuid],
    except: Option<Uuid>,
) -> Result<Vec<Uuid>, EngineError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_scalar(&format!(
        "SELECT id FROM threads.message_identity \
         WHERE id = ANY($1) AND ($2::uuid IS NULL OR message_id <> $2) \
         UNION \
         SELECT id FROM {ERASED_IDENTITY_TABLE} WHERE id = ANY($1) \
         ORDER BY id"
    ))
    .bind(ids)
    .bind(except)
    .fetch_all(conn)
    .await?)
}

/// Each held id among `ids` with the message that holds it, or held it before
/// it was erased.
pub async fn holders(
    conn: &mut PgConnection,
    ids: &[Uuid],
) -> Result<Vec<(Uuid, Uuid)>, EngineError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_as(&format!(
        "SELECT id, message_id FROM threads.message_identity WHERE id = ANY($1) \
         UNION ALL \
         SELECT id, message_id FROM {ERASED_IDENTITY_TABLE} WHERE id = ANY($1) \
         ORDER BY id"
    ))
    .bind(ids)
    .fetch_all(conn)
    .await?)
}

pub async fn thread_of(
    conn: &mut PgConnection,
    message: Uuid,
) -> Result<Option<Uuid>, EngineError> {
    Ok(
        sqlx::query_scalar("SELECT thread_id FROM threads.message WHERE id = $1")
            .bind(message)
            .fetch_optional(conn)
            .await?,
    )
}

impl CohortIndex for MessageStore {
    fn keys_in_cohorts<'a>(
        conn: &'a mut PgConnection,
        cohorts: &'a [Cohort],
        ceiling: KeyCeiling,
    ) -> BoxFuture<'a, Result<Vec<Uuid>, EngineError>> {
        Box::pin(async move {
            let members = Cohort::uuids(cohorts, MEMBER_DIM);
            let keys = sqlx::query_scalar(
                "SELECT m.id FROM threads.message m \
                 WHERE EXISTS (SELECT 1 FROM threads.thread_member t \
                               WHERE t.thread_id = m.thread_id AND t.user_id = ANY($1)) \
                 ORDER BY m.id LIMIT $2",
            )
            .bind(&members)
            .bind(ceiling.limit())
            .fetch_all(conn)
            .await?;
            Ok(keys)
        })
    }
}

/// One page of a thread's list, the newest first: the messages stored before
/// `cursor` (by `created_at`, then id), or the most recent ones without it —
/// none for a caller who is not a member of the thread, or a cursor that is
/// not one of its messages.
pub async fn list_page(
    pg: &PgPool,
    member: Uuid,
    thread: Uuid,
    cursor: Option<Uuid>,
    limit: i64,
) -> Result<Vec<Uuid>, EngineError> {
    Ok(sqlx::query_scalar(&list_page_query())
        .bind(member)
        .bind(thread)
        .bind(cursor)
        .bind(limit)
        .fetch_all(pg)
        .await?)
}

fn list_page_query() -> String {
    format!(
        "SELECT m.id FROM {TABLE} m \
         WHERE m.thread_id = $2 \
           AND EXISTS (SELECT 1 FROM threads.thread_member t \
                       WHERE t.thread_id = $2 AND t.user_id = $1) \
           AND ($3::uuid IS NULL OR (m.created_at, m.id) < ( \
                   SELECT c.created_at, c.id FROM {TABLE} c \
                   WHERE c.id = $3 AND c.thread_id = $2)) \
         ORDER BY m.created_at DESC, m.id DESC LIMIT $4"
    )
}

/// The `created_at` of the most recent message of a thread, if any.
pub async fn latest_created_at(
    conn: &mut PgConnection,
    thread: Uuid,
) -> Result<Option<DateTime<Utc>>, EngineError> {
    Ok(sqlx::query_scalar(&format!(
        "SELECT max(created_at) FROM {TABLE} WHERE thread_id = $1"
    ))
    .bind(thread)
    .fetch_one(conn)
    .await?)
}

/// The `created_at` of a message stored now in a thread whose latest message
/// is dated `latest`: the later of `now` and one microsecond after `latest`.
/// A thread's list is ordered by `created_at` (then id), so the list order is
/// the order messages were stored under the thread's lock, across pods and
/// clock skew. `now` is truncated to the microsecond the store keeps, so that
/// the date read back is the one ordered here.
pub fn list_position(now: DateTime<Utc>, latest: Option<DateTime<Utc>>) -> DateTime<Utc> {
    let now = now.trunc_subsecs(6);
    match latest {
        Some(latest) => now.max(latest + TimeDelta::microseconds(1)),
        None => now,
    }
}

/// The library's observed time of a turn stored at `at`, written to the
/// microsecond in UTC as Threads keeps `created_at` (`list_position` already
/// cut `at` there): the time a user message's turn carries.
pub fn observed_at_of(at: DateTime<Utc>) -> Result<ObservedAt, EngineError> {
    ObservedAt::new(at.to_rfc3339_opts(SecondsFormat::Micros, true)).map_err(corrupt)
}

/// The end of a thread's list from a named message: the named message's own
/// status and flag, and every message from it on, in list order, the named
/// one first. `None` when the thread holds no such message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tail {
    pub named_status: MessageStatus,
    pub named_deleted: bool,
    /// `(id, status)` of the named message and of every message stored after
    /// it.
    pub from_named: Vec<(Uuid, MessageStatus)>,
}

impl Tail {
    /// The messages an erasure removes: those after the named one, and the
    /// named one too when `including`.
    pub fn erased(&self, including: bool) -> Vec<(Uuid, MessageStatus)> {
        let skip = usize::from(!including);
        self.from_named.iter().skip(skip).copied().collect()
    }
}

/// One statement: the named message, looked for in `thread` only, and every
/// message of the thread from it on by `(created_at, id)`.
pub async fn tail_from(
    conn: &mut PgConnection,
    thread: Uuid,
    message: Uuid,
) -> Result<Option<Tail>, EngineError> {
    let rows: Vec<(Uuid, String, bool)> = sqlx::query_as(&format!(
        "WITH named AS ( \
             SELECT created_at, id FROM {TABLE} WHERE id = $2 AND thread_id = $1 \
         ) \
         SELECT m.id, m.status, m.deleted FROM named n \
         JOIN {TABLE} m ON m.thread_id = $1 AND (m.created_at, m.id) >= (n.created_at, n.id) \
         ORDER BY m.created_at, m.id"
    ))
    .bind(thread)
    .bind(message)
    .fetch_all(conn)
    .await?;
    let mut from_named = Vec::with_capacity(rows.len());
    let mut named = None;
    for (id, status, deleted) in rows {
        let status = MessageStatus::parse(&status).map_err(corrupt)?;
        if id == message {
            named = Some((status, deleted));
        }
        from_named.push((id, status));
    }
    Ok(named.map(|(named_status, named_deleted)| Tail {
        named_status,
        named_deleted,
        from_named,
    }))
}

/// The messages a fork copies from a thread's list: those stored before a
/// named message, and the named one when asked, in list order, without a
/// message still `STREAMING` (its content is not stored yet). Read bounded:
/// at most the limit asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Head {
    pub messages: Vec<Uuid>,
}

/// One statement: the head of `thread`'s list up to `message`, the named one
/// included when `including`, at most `limit` messages — `None` when the
/// thread holds no such message (an erased one included). On
/// `message_thread_created_idx`, the scan stops at `limit`.
pub async fn head_to(
    conn: &mut PgConnection,
    thread: Uuid,
    message: Uuid,
    including: bool,
    limit: usize,
) -> Result<Option<Head>, EngineError> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let rows: Vec<(Uuid, Option<Uuid>)> = sqlx::query_as(&format!(
        "WITH named AS ( \
             SELECT created_at, id FROM {TABLE} WHERE id = $2 AND thread_id = $1 \
         ) \
         SELECT n.id, h.id FROM named n \
         LEFT JOIN LATERAL ( \
             SELECT m.id, m.created_at FROM {TABLE} m \
             WHERE m.thread_id = $1 \
               AND (m.created_at, m.id) <= (n.created_at, n.id) \
               AND ($3 OR m.id <> n.id) \
               AND m.status <> $4 \
             ORDER BY m.created_at, m.id LIMIT $5 \
         ) h ON true \
         ORDER BY h.created_at, h.id"
    ))
    .bind(thread)
    .bind(message)
    .bind(including)
    .bind(MessageStatus::Streaming.as_str())
    .bind(limit)
    .fetch_all(conn)
    .await?;
    if rows.is_empty() {
        return Ok(None);
    }
    Ok(Some(Head {
        messages: rows.into_iter().filter_map(|(_, id)| id).collect(),
    }))
}

/// Every id `messages` hold — their own, their entries', blocks', citations'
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

/// Deletes erased messages, after reserving every id they held (their own,
/// their entries', blocks' and annotations') in [`ERASED_IDENTITY_TABLE`], so
/// that none is used again in the thread. Their entries, blocks, annotations,
/// identities, 0.4 items and blocks, stream watch rows and the read marks set
/// on them go by cascade; their artifacts (`ON DELETE RESTRICT`) are removed
/// first, through their own store, so that their bytes are released.
pub async fn erase(
    conn: &mut PgConnection,
    thread: Uuid,
    messages: &[Uuid],
) -> Result<(), EngineError> {
    if messages.is_empty() {
        return Ok(());
    }
    sqlx::query(&format!(
        "INSERT INTO {ERASED_IDENTITY_TABLE} (id, thread_id, message_id) \
         SELECT i.id, $1, i.message_id FROM threads.message_identity i \
         WHERE i.message_id = ANY($2) \
         ON CONFLICT (id) DO NOTHING"
    ))
    .bind(thread)
    .bind(messages)
    .execute(&mut *conn)
    .await?;
    sqlx::query(&format!("DELETE FROM {TABLE} WHERE id = ANY($1)"))
        .bind(messages)
        .execute(conn)
        .await?;
    Ok(())
}

async fn read_many(
    conn: &mut PgConnection,
    keys: &[Uuid],
) -> Result<Vec<(Uuid, MessageState)>, EngineError> {
    let rows = sqlx::query(&format!(
        "SELECT m.id, m.thread_id, m.author_user_id, m.author_agent_id, \
                m.author_ai_name, m.job_id, m.status, m.deleted, m.created_at, m.edited_at, \
                m.version, m.content_schema, m.turn_kind, m.observed_at, \
                k.display_name, COALESCE(k.in_roster, false) AS in_roster \
         FROM {TABLE} m LEFT JOIN {KNOWN_USERS_TABLE} k ON k.user_id = m.author_user_id \
         WHERE m.id = ANY($1)"
    ))
    .bind(keys)
    .fetch_all(&mut *conn)
    .await?;
    let mut messages = rows
        .iter()
        .map(message_of_row)
        .collect::<Result<Vec<_>, _>>()?;
    if messages.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<Uuid> = messages.iter().map(|message| message.id).collect();
    let threads: Vec<Uuid> = messages
        .iter()
        .map(|message| message.thread_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut entries = entries_of(conn, &ids).await?;
    let mut blocks = blocks_of(conn, &ids).await?;
    let mut annotations = annotations_of(conn, &ids).await?;
    let members = members_of(conn, &threads).await?;
    for message in &mut messages {
        message.content = Content {
            entries: entries.remove(&message.id).unwrap_or_default(),
            blocks: blocks.remove(&message.id).unwrap_or_default(),
            annotations: annotations.remove(&message.id).unwrap_or_default(),
        };
        message.members = members.get(&message.thread_id).cloned().unwrap_or_default();
        check_status_follows_closure(message)?;
    }
    Ok(messages
        .into_iter()
        .map(|message| (message.id, message))
        .collect())
}

pub(super) fn check_status_follows_closure(message: &MessageState) -> Result<(), EngineError> {
    if message.turn_kind != TurnKind::AITurn {
        return Ok(());
    }
    let Some(closure) = message.content.closure_entry() else {
        return Ok(());
    };
    let payload = serde_json::to_value(closure.payload()).map_err(corrupt)?;
    let wire = payload["reason"]["type"].as_str().unwrap_or("NULL");
    match Kind::parse(wire).map(Kind::status) {
        Some(status) if status == message.status => Ok(()),
        _ => Err(corrupt(UnknownStoredValue {
            column: "message.status",
            value: format!("{} beside a {wire} closure", message.status.as_str()),
        })),
    }
}

fn message_of_row(row: &PgRow) -> Result<MessageState, EngineError> {
    let unknown = |column: &'static str, value: &str| {
        corrupt(UnknownStoredValue {
            column,
            value: value.to_owned(),
        })
    };
    let schema: String = row.try_get("content_schema")?;
    if schema != CONTENT_SCHEMA {
        return Err(unknown("message.content_schema", &schema));
    }
    let status: String = row.try_get("status")?;
    let turn_kind: Option<String> = row.try_get("turn_kind")?;
    let turn_kind = turn_kind.ok_or_else(|| unknown("message.turn_kind", "NULL"))?;
    let user: Option<Uuid> = row.try_get("author_user_id")?;
    let agent: Option<Uuid> = row.try_get("author_agent_id")?;
    let name: Option<String> = row.try_get("author_ai_name")?;
    let author = match (user, agent, name) {
        (Some(user_id), None, None) => MessageAuthor::User {
            user_id,
            display_name: row.try_get("display_name")?,
            in_roster: row.try_get("in_roster")?,
        },
        (None, Some(agent), Some(name)) => MessageAuthor::Agent {
            agent: AgentId::from_uuid(agent).map_err(corrupt)?,
            name: Author::new(name).map_err(corrupt)?,
        },
        _ => return Err(unknown("message.author", "not exactly one author")),
    };
    let observed_at: Option<String> = row.try_get("observed_at")?;
    Ok(MessageState {
        id: row.try_get("id")?,
        thread_id: row.try_get("thread_id")?,
        author,
        job_id: row.try_get("job_id")?,
        status: MessageStatus::parse(&status).map_err(corrupt)?,
        deleted: row.try_get("deleted")?,
        created_at: row.try_get("created_at")?,
        edited_at: row.try_get("edited_at")?,
        version: row.try_get("version")?,
        turn_kind: turn_kind_of_db(&turn_kind).map_err(corrupt)?,
        observed_at: observed_at
            .map(ObservedAt::new)
            .transpose()
            .map_err(corrupt)?,
        content: Content::default(),
        members: BTreeSet::new(),
        pending: Vec::new(),
    })
}

fn payload_of(row: &PgRow) -> Result<OpaqueJson, EngineError> {
    let payload: serde_json::Value = row.try_get("payload")?;
    serde_json::from_value(payload).map_err(corrupt)
}

pub fn entry_of_row(row: &PgRow) -> Result<EntryRecord, EngineError> {
    let kind: String = row.try_get("kind")?;
    let state: String = row.try_get("state")?;
    let mut record = EntryRecord::new(
        EntryId::from_uuid(row.try_get("id")?).map_err(corrupt)?,
        TurnId::from_uuid(row.try_get("message_id")?).map_err(corrupt)?,
        kind.parse::<TurnEntryKind>().map_err(corrupt)?,
        state.parse::<RepresentationState>().map_err(corrupt)?,
        payload_of(row)?,
    );
    let sender_kind: Option<String> = row.try_get("sender_kind")?;
    let sender_id: Option<Uuid> = row.try_get("sender_id")?;
    record = match (sender_kind.as_deref(), sender_id) {
        (None, None) => record,
        (Some("human"), Some(id)) => {
            record.with_sender(ActorRef::human(HumanId::from_uuid(id).map_err(corrupt)?))
        }
        (Some("agent"), Some(id)) => {
            record.with_sender(ActorRef::agent(AgentId::from_uuid(id).map_err(corrupt)?))
        }
        (other, _) => {
            return Err(corrupt(UnknownStoredValue {
                column: "message_entry.sender_kind",
                value: other.unwrap_or("NULL").to_owned(),
            }));
        }
    };
    let author: Option<String> = row.try_get("author")?;
    if let Some(author) = author {
        record = record.with_author(Author::new(author).map_err(corrupt)?);
    }
    let observed_at: Option<String> = row.try_get("observed_at")?;
    if let Some(observed_at) = observed_at {
        record = record.with_observed_at(ObservedAt::new(observed_at).map_err(corrupt)?);
    }
    Ok(record)
}

pub fn block_of_row(row: &PgRow) -> Result<BlockRecord, EngineError> {
    let kind: String = row.try_get("kind")?;
    let state: String = row.try_get("state")?;
    let mut record = BlockRecord::new(
        BlockId::from_uuid(row.try_get("id")?).map_err(corrupt)?,
        EntryId::from_uuid(row.try_get("entry_id")?).map_err(corrupt)?,
        kind.parse::<ContentBlockKind>().map_err(corrupt)?,
        state.parse::<RepresentationState>().map_err(corrupt)?,
        payload_of(row)?,
    );
    let parent: Option<Uuid> = row.try_get("parent_id")?;
    if let Some(parent) = parent {
        record = record.with_parent(BlockId::from_uuid(parent).map_err(corrupt)?);
    }
    let call: Option<Uuid> = row.try_get("call_id")?;
    if let Some(call) = call {
        record = record.with_call(BlockId::from_uuid(call).map_err(corrupt)?);
    }
    let observed_at: Option<String> = row.try_get("observed_at")?;
    if let Some(observed_at) = observed_at {
        record = record.with_observed_at(ObservedAt::new(observed_at).map_err(corrupt)?);
    }
    Ok(record)
}

async fn entries_of(
    conn: &mut PgConnection,
    messages: &[Uuid],
) -> Result<HashMap<Uuid, Vec<EntryRecord>>, EngineError> {
    let rows = sqlx::query(
        "SELECT id, message_id, kind, state, sender_kind, sender_id, author, observed_at, \
                payload \
         FROM threads.message_entry WHERE message_id = ANY($1) ORDER BY message_id, position",
    )
    .bind(messages)
    .fetch_all(conn)
    .await?;
    let mut by_message: HashMap<Uuid, Vec<EntryRecord>> = HashMap::new();
    for row in &rows {
        let record = entry_of_row(row)?;
        record.check_local().map_err(corrupt)?;
        by_message
            .entry(row.try_get("message_id")?)
            .or_default()
            .push(record);
    }
    Ok(by_message)
}

async fn blocks_of(
    conn: &mut PgConnection,
    messages: &[Uuid],
) -> Result<HashMap<Uuid, Vec<BlockRecord>>, EngineError> {
    let rows = sqlx::query(
        "SELECT id, message_id, entry_id, parent_id, kind, state, call_id, observed_at, payload \
         FROM threads.entry_block WHERE message_id = ANY($1) ORDER BY message_id, position",
    )
    .bind(messages)
    .fetch_all(conn)
    .await?;
    let mut by_message: HashMap<Uuid, Vec<BlockRecord>> = HashMap::new();
    for row in &rows {
        let record = block_of_row(row)?;
        record.check_local().map_err(corrupt)?;
        by_message
            .entry(row.try_get("message_id")?)
            .or_default()
            .push(record);
    }
    Ok(by_message)
}

async fn annotations_of(
    conn: &mut PgConnection,
    messages: &[Uuid],
) -> Result<HashMap<Uuid, Vec<PlacedAnnotation>>, EngineError> {
    let rows = sqlx::query(
        "SELECT a.id, a.message_id, a.after_entry_id, a.kind, a.content \
         FROM threads.message_annotation a \
         JOIN threads.message_entry e ON e.id = a.after_entry_id \
         WHERE a.message_id = ANY($1) \
         ORDER BY a.message_id, e.position, a.position",
    )
    .bind(messages)
    .fetch_all(conn)
    .await?;
    let mut by_message: HashMap<Uuid, Vec<PlacedAnnotation>> = HashMap::new();
    for row in &rows {
        let kind: String = row.try_get("kind")?;
        let annotation = PlacedAnnotation::new(
            row.try_get("after_entry_id")?,
            Annotation::new(
                row.try_get("id")?,
                annotation_body(&kind, row.try_get("content")?)?,
            ),
        );
        by_message
            .entry(row.try_get("message_id")?)
            .or_default()
            .push(annotation);
    }
    Ok(by_message)
}

async fn members_of(
    conn: &mut PgConnection,
    threads: &[Uuid],
) -> Result<HashMap<Uuid, BTreeSet<Uuid>>, EngineError> {
    let rows: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "SELECT thread_id, user_id FROM threads.thread_member WHERE thread_id = ANY($1)",
    )
    .bind(threads)
    .fetch_all(conn)
    .await?;
    let mut by_thread: HashMap<Uuid, BTreeSet<Uuid>> = HashMap::new();
    for (thread, user) in rows {
        by_thread.entry(thread).or_default().insert(user);
    }
    Ok(by_thread)
}

#[cfg(test)]
mod tests {
    use contract_threads::llm::{ClosureReason, ResponseEnding};
    use contract_threads::{AnnotationBody, Notice};

    use super::super::close::{CloseKind, close};
    use super::super::closure::{Closing, Named};
    use super::super::draft::tests::Writer;
    use super::super::state::tests::message_in;
    use super::*;

    fn closed_message(reason: ClosureReason) -> MessageState {
        let mut writer = Writer::new();
        writer.text_response(&["done"], Some(ResponseEnding::finished()));
        let closing = Closing::naming(CloseKind::Fail, Some(Named::of(reason).unwrap()));
        let closed = close(writer.judged(), &closing).unwrap();
        let mut message = message_in(&[]);
        message.status = closed.status;
        message.content = closed.content;
        message
    }

    #[test]
    fn a_status_beside_a_closure_that_does_not_give_it_fails_to_load() {
        let reasons = [
            ClosureReason::completed(),
            ClosureReason::budget_exhausted(),
            ClosureReason::cancelled(),
            ClosureReason::interrupted(),
            ClosureReason::failed("x").unwrap(),
        ];
        for reason in reasons {
            let mut message = closed_message(reason.clone());
            assert!(check_status_follows_closure(&message).is_ok(), "{reason:?}");
            for other in [
                MessageStatus::Completed,
                MessageStatus::Cancelled,
                MessageStatus::Failed,
                MessageStatus::Streaming,
            ] {
                let consistent = other == message.status;
                let stored = message.status;
                message.status = other;
                assert_eq!(
                    check_status_follows_closure(&message).is_ok(),
                    consistent,
                    "{reason:?} stored {other:?}"
                );
                message.status = stored;
            }
        }
    }

    #[test]
    fn an_annotation_content_is_stored_apart_from_its_kind_and_read_back() {
        let body = AnnotationBody::Error(Notice {
            code: "TOOL_DOWN".into(),
            text: Some("the search is down".into()),
        });
        let content = annotation_content(&body).unwrap();
        assert_eq!(
            content,
            serde_json::json!({ "code": "TOOL_DOWN", "text": "the search is down" })
        );
        assert_eq!(annotation_body("ERROR", content).unwrap(), body);
        assert!(annotation_body("error", serde_json::json!({})).is_err());
    }

    #[test]
    fn a_message_is_dated_after_the_latest_of_its_thread_whatever_the_clock() {
        use chrono::TimeZone;
        let at = |micros: i64| Utc.timestamp_micros(micros).single().unwrap();
        assert_eq!(list_position(at(1_000), None), at(1_000));
        assert_eq!(
            list_position(at(1_000), Some(at(400))),
            at(1_000),
            "a clock ahead of the latest keeps its date"
        );
        assert_eq!(
            list_position(at(1_000), Some(at(5_000))),
            at(5_001),
            "a clock behind the latest (an earlier dispatch, another pod) comes right after it"
        );
        assert_eq!(
            list_position(at(5_000), Some(at(5_000))),
            at(5_001),
            "the same microsecond comes after"
        );
        let with_nanos = at(7_000) + TimeDelta::nanoseconds(999);
        assert_eq!(
            list_position(with_nanos, Some(at(6_000))),
            at(7_000),
            "dated to the microsecond the store keeps"
        );
        let mut latest = None;
        for _ in 0..3 {
            let next = list_position(at(9_000), latest);
            assert!(latest.is_none_or(|latest| next > latest));
            latest = Some(next);
        }
    }

    /// A page is a plain read of the list, newest first, behind the caller's
    /// membership: no message names another, so no walk.
    #[test]
    fn a_page_reads_the_list_before_its_cursor_newest_first() {
        let query = list_page_query();
        assert!(!query.contains("RECURSIVE"), "{query}");
        assert!(query.contains("t.user_id = $1"), "{query}");
        assert!(
            query.contains("(m.created_at, m.id) < (") && query.contains("c.thread_id = $2"),
            "the cursor bounds the page within the thread: {query}"
        );
        assert!(
            query.ends_with("ORDER BY m.created_at DESC, m.id DESC LIMIT $4"),
            "{query}"
        );
    }

    /// The kinds a CHECK of `table` admits once the migrations that define it
    /// are applied in order: the last definition wins.
    fn admitted_kinds(table: &str, constraint: &str) -> std::collections::BTreeSet<String> {
        let migrations = [
            include_str!("../../../migrations/9800000005_llm_messages_2_records.sql"),
            include_str!("../../../migrations/9800000010_compaction_kinds.sql"),
        ];
        let mut admitted = None;
        for migration in migrations {
            let anchors = [
                format!("CREATE TABLE {table}"),
                format!("ADD CONSTRAINT {constraint}"),
            ];
            let Some(from) = anchors
                .iter()
                .find_map(|anchor| migration.find(anchor.as_str()))
            else {
                continue;
            };
            let rest = &migration[from..];
            let rest = &rest[rest.find("CHECK (kind IN (").expect("the kind CHECK")..];
            let rest = &rest[..rest.find("))").expect("the end of the kind CHECK")];
            admitted = Some(
                rest.split('\'')
                    .skip(1)
                    .step_by(2)
                    .map(str::to_owned)
                    .collect(),
            );
        }
        admitted.expect("a kind CHECK")
    }

    #[test]
    fn the_entry_kind_column_admits_every_kind_of_the_library() {
        let admitted = admitted_kinds("threads.message_entry", "message_entry_kind_check");
        let library: std::collections::BTreeSet<String> = contract_threads::llm::TurnEntryKind::ALL
            .iter()
            .map(|kind| kind.as_str().to_owned())
            .collect();
        assert_eq!(admitted, library);
    }

    #[test]
    fn the_block_kind_column_admits_every_kind_of_the_library() {
        let admitted = admitted_kinds("threads.entry_block", "entry_block_kind_check");
        let library: std::collections::BTreeSet<String> =
            contract_threads::llm::ContentBlockKind::ALL
                .iter()
                .map(|kind| kind.as_str().to_owned())
                .collect();
        assert_eq!(admitted, library);
    }
}
