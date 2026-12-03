//! `threads.fact` — the service's one append-only fact table (nouns `thread`,
//! `message`, `artifact`), which the specification names as an observable in
//! its own right: every change of an object lands there in the transaction of
//! the gesture that made it, with who sent it, the user whose gesture led to it
//! and, for a message, the impersonator of its author. A fact never carries a
//! message's content, nor a name.
//!
//! Read-only, on the app role. The suite never writes a fact.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Fact {
    pub noun: String,
    pub key: Value,
    pub seq: i64,
    pub version: i32,
    pub event_type: String,
    pub payload: Value,
    pub actor_id: Uuid,
    pub actor_kind: String,
    pub acting_user_id: Option<Uuid>,
    pub impersonator_id: Option<Uuid>,
    pub correlation_id: Uuid,
    pub causation_id: Option<Uuid>,
    pub occurred_at: DateTime<Utc>,
}

const COLUMNS: &str = "noun, key, seq, version, event_type, payload, actor_id, actor_kind, \
     acting_user_id, impersonator_id, correlation_id, causation_id, occurred_at";

/// Every fact, in insertion order (the id is a UUIDv7 minted at insert).
pub async fn all(pool: &PgPool) -> Vec<Fact> {
    sqlx::query_as(&format!("SELECT {COLUMNS} FROM threads.fact ORDER BY id"))
        .fetch_all(pool)
        .await
        .expect("read threads.fact")
}

/// The facts of one UUID-keyed object, in `seq` order.
pub async fn of(pool: &PgPool, noun: &str, id: Uuid) -> Vec<Fact> {
    sqlx::query_as(&format!(
        "SELECT {COLUMNS} FROM threads.fact WHERE noun = $1 AND key = $2 ORDER BY seq"
    ))
    .bind(noun)
    .bind(Value::String(id.to_string()))
    .fetch_all(pool)
    .await
    .expect("read an object's facts")
}

pub async fn count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM threads.fact")
        .fetch_one(pool)
        .await
        .expect("count threads.fact")
}

/// The event types of `facts`, in order.
pub fn types(facts: &[Fact]) -> Vec<&str> {
    facts.iter().map(|fact| fact.event_type.as_str()).collect()
}

/// The one fact of `event_type` among `facts`.
pub fn the<'a>(facts: &'a [Fact], event_type: &str) -> &'a Fact {
    let found: Vec<&Fact> = facts
        .iter()
        .filter(|fact| fact.event_type == event_type)
        .collect();
    assert_eq!(
        found.len(),
        1,
        "exactly one {event_type} fact expected among {:?}",
        types(facts)
    );
    found[0]
}

/// The payload keys under which a fork's `Created` fact carries its origin,
/// the named message, whether it was included and the number of messages
/// copied (0.14.0). The registry fixes the four values, not their keys: these
/// are the oracle's, taken from the thread's fields as a child's `Created`
/// fact takes them (`parent_thread_id`, `origin_block_id`) and from
/// `MessagesErased` (`including`, `count`) — to align here and only here.
pub const FORK_ORIGIN_KEY: &str = "forked_from_thread_id";
pub const FORK_MESSAGE_KEY: &str = "forked_from_message_id";
pub const FORK_INCLUDING_KEY: &str = "including";
pub const FORK_COUNT_KEY: &str = "count";

/// The fork `fork` holds one `Created` fact, carrying its origin, the message
/// named, whether it was included and the number of messages copied.
pub async fn assert_fork_created(
    pool: &PgPool,
    fork: Uuid,
    origin: Uuid,
    message: Uuid,
    including: bool,
    count: usize,
    what: &str,
) {
    let facts = of(pool, "thread", fork).await;
    let created = the(&facts, "Created");
    let payload = &created.payload;
    assert_eq!(
        (
            &payload[FORK_ORIGIN_KEY],
            &payload[FORK_MESSAGE_KEY],
            &payload[FORK_INCLUDING_KEY],
            &payload[FORK_COUNT_KEY],
        ),
        (
            &Value::String(origin.to_string()),
            &Value::String(message.to_string()),
            &Value::Bool(including),
            &Value::from(count),
        ),
        "{what}: the fork's Created fact carries its origin, the named message, \
         whether it was included and the number of messages copied: {payload}"
    );
}

/// The thread facts of `fork`, read before anything else changed it, are
/// exactly those a creation records: `Created`, then `MembersAdded` when it
/// has members (T01) — the copy records nothing more.
pub async fn assert_fork_born(pool: &PgPool, fork: Uuid, has_members: bool, what: &str) {
    let facts = of(pool, "thread", fork).await;
    let expected: &[&str] = if has_members {
        &["Created", "MembersAdded"]
    } else {
        &["Created"]
    };
    assert_eq!(
        types(&facts),
        expected,
        "{what}: a fork records what a creation records"
    );
}

/// No fact, of any object, carries `needle` anywhere in its payload: a
/// message's text, a person's name.
pub async fn assert_no_fact_carries(pool: &PgPool, needle: &str, what: &str) {
    for fact in all(pool).await {
        assert!(
            !fact.payload.to_string().contains(needle),
            "{what}: the {} fact of {} {} carries {needle:?}: {}",
            fact.event_type,
            fact.noun,
            fact.key,
            fact.payload
        );
    }
}
