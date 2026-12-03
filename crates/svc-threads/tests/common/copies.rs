//! The oracle of a fork's copies (0.14.0): what a member must read of a copied
//! message, computed from what they read of its origin and the contract's own
//! rule, `contract_threads::fork_copy_id`.
//!
//! Every object a message holds is named under the key `id` of its view — the
//! message itself, its entries, their blocks (a tool result's content
//! included) and citations, its annotations — and only those: the library
//! names a user under `human`, an agent under `sender`, a tool result's call
//! under `call`, an annotation its thread or Job under `thread_id` / `job_id`.
//! One more object is copied with a message without being held under `id`:
//! the artifact an `ARTIFACT` annotation names (`content.artifact_id`), copied
//! with its message when it is attached. A copy is then its origin with each
//! id of a copied object replaced by `fork_copy_id(fork, id)` wherever it
//! appears — so a reference to a copied object follows the copy, and any other
//! id is kept.

use std::collections::BTreeSet;

use contract_threads::fork_copy_id;
use serde_json::Value;
use uuid::Uuid;

/// Every id a message view names an object of the message under: its own,
/// its entries', their blocks' (children included) and citations', its
/// annotations', and the artifacts its `ARTIFACT` annotations name.
pub fn ids_held(view: &Value) -> BTreeSet<Uuid> {
    fn walk(value: &Value, ids: &mut BTreeSet<Uuid>) {
        match value {
            Value::Object(map) => {
                for (key, inner) in map {
                    if key == "id"
                        && let Some(id) = inner.as_str().and_then(|s| Uuid::parse_str(s).ok())
                    {
                        ids.insert(id);
                    }
                    walk(inner, ids);
                }
                if map.get("kind").and_then(Value::as_str) == Some("ARTIFACT")
                    && let Some(id) = map
                        .get("content")
                        .and_then(|content| content.get("artifact_id"))
                        .and_then(Value::as_str)
                        .and_then(|s| Uuid::parse_str(s).ok())
                {
                    ids.insert(id);
                }
            }
            Value::Array(items) => items.iter().for_each(|item| walk(item, ids)),
            _ => {}
        }
    }
    let mut ids = BTreeSet::new();
    walk(view, &mut ids);
    ids
}

/// Every id the message views of `views` name an object under.
pub fn ids_held_by(views: &[Value]) -> BTreeSet<Uuid> {
    views.iter().flat_map(ids_held).collect()
}

/// `ids` as their copies in `fork`.
pub fn copies_of(fork: Uuid, ids: &BTreeSet<Uuid>) -> BTreeSet<Uuid> {
    ids.iter().map(|id| fork_copy_id(fork, *id)).collect()
}

/// `value` with every string naming an id of `copied` naming its copy in
/// `fork` instead, wherever it sits: a member's view, or the library's JSON
/// of a turn.
pub fn remapped(value: &Value, fork: Uuid, copied: &BTreeSet<Uuid>) -> Value {
    match value {
        Value::String(text) => match Uuid::parse_str(text) {
            Ok(id) if copied.contains(&id) => Value::String(fork_copy_id(fork, id).to_string()),
            _ => value.clone(),
        },
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| remapped(item, fork, copied))
                .collect(),
        ),
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(key, inner)| (key.clone(), remapped(inner, fork, copied)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// What a member must read of the copy, in `fork`, of the message `origin`
/// reads as — read by the same member: every string naming an id of
/// `copied` names its copy instead, the thread is the fork, and the two
/// fields a copy does not take from its origin are set aside (its `version`,
/// asserted 1 by [`assert_copies`], and its `affordances`, asserted on their
/// own).
pub fn as_copied(origin: &Value, fork: Uuid, copied: &BTreeSet<Uuid>) -> Value {
    let mut copy = comparable(&remapped(origin, fork, copied));
    copy["threadId"] = Value::String(fork.to_string());
    copy
}

/// A message view without the two fields a copy does not take from its
/// origin: `version` and `affordances`.
pub fn comparable(view: &Value) -> Value {
    let mut view = view.clone();
    if let Some(fields) = view.as_object_mut() {
        fields.remove("version");
        fields.remove("affordances");
    }
    view
}

/// The fork's messages read as copies of the origin's: same order, each what
/// [`as_copied`] demands of its origin, and each at version 1 — a copy is a
/// new message of the fork, which no change has touched yet.
pub fn assert_copies(fork_views: &[Value], origin_views: &[Value], fork: Uuid, what: &str) {
    let copied = ids_held_by(origin_views);
    let expected: Vec<Value> = origin_views
        .iter()
        .map(|view| as_copied(view, fork, &copied))
        .collect();
    let read: Vec<Value> = fork_views.iter().map(comparable).collect();
    assert_eq!(
        read.len(),
        expected.len(),
        "{what}: one copy per message copied"
    );
    for (read, expected) in read.iter().zip(&expected) {
        assert_eq!(
            read, expected,
            "{what}: a copy reads as its origin, every copied id replaced by its copy's"
        );
    }
    for view in fork_views {
        assert_eq!(
            view["version"],
            Value::from(1),
            "{what}: a copy is at version 1: {view}"
        );
    }
}
