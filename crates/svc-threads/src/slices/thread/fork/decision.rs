//! The one decision of `thread.fork`: whether the fork is born, and what it
//! copies. It judges the coherence of the conversation, never rights.
//!
//! Refusals, in their order: `ID_NOT_UUIDV7`, `KEY_REUSED`, `TITLE_EMPTY`,
//! `TITLE_TOO_LONG`, `USER_UNKNOWN` (the fork's own id, title, owner and
//! members, judged as a creation judges them), `THREAD_NOT_FOUND` (the
//! origin), `MESSAGE_NOT_FOUND` (not a message of the origin), then
//! `FORK_TOO_LARGE`. The origin's status and resolution are not judged: any
//! thread is forked.
//!
//! One guard stays with the transaction, after this decision: a copy id
//! already held is refused `KEY_REUSED`. It needs the ids the copied messages
//! hold, read only for a fork this decision let be born.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use contract_threads::{FORK_MAX_MESSAGES, ForkThread, MessageStatus, ReasonCode};
use service_engine::error::EngineError;
use uuid::Uuid;

use crate::command::{Refusal, minted};
use crate::facts::FactMeta;
use crate::slices::thread::state::{ForkOrigin, ThreadState};
use crate::slices::thread::transitions::{self, ForkCopied, NewThread};

/// The origin's list from its first message to the named one, in list order
/// (`created_at`, then id), the named one last. Read under the origin's lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Head {
    /// `(id, status)` of every message up to the named one, included.
    pub to_named: Vec<(Uuid, MessageStatus)>,
}

impl Head {
    /// The messages a fork copies, in list order: those before the named one,
    /// and the named one when `including` — except a message still
    /// `STREAMING`, whose content is not stored yet.
    pub fn copied(&self, including: bool) -> Vec<Uuid> {
        let end = if including {
            self.to_named.len()
        } else {
            self.to_named.len().saturating_sub(1)
        };
        self.to_named[..end]
            .iter()
            .filter(|(_, status)| *status != MessageStatus::Streaming)
            .map(|(id, _)| *id)
            .collect()
    }
}

/// A fork the decision let be born: the new thread, its facts pending, and
/// the origin's messages it copies, in list order.
#[derive(Debug, Clone, PartialEq)]
pub struct Forked {
    pub thread: ThreadState,
    pub copied: Vec<Uuid>,
}

/// `thread.fork`. `exists` says whether the fork's id is already held;
/// `in_roster` holds, of the owner and members named, those the roster copy
/// has in the roster; `origin` is the origin thread, if it exists; `head` its
/// list up to the named message, if the origin holds that message. The fork
/// is born `OPEN`, not resolved, without parent, holding the origin's
/// resources.
pub fn fork(
    command: &ForkThread,
    exists: bool,
    in_roster: &BTreeSet<Uuid>,
    origin: Option<&ThreadState>,
    head: Option<&Head>,
    meta: &FactMeta,
    now: DateTime<Utc>,
) -> Result<Result<Forked, Refusal>, EngineError> {
    if let Err(refusal) = minted("thread_id", command.thread_id) {
        return Ok(Err(refusal));
    }
    if exists {
        return Ok(Err(Refusal::new(ReasonCode::KeyReused)));
    }
    let title = match transitions::new_title(command.title.as_deref()) {
        Ok(title) => title,
        Err(refusal) => return Ok(Err(refusal)),
    };
    let users = match transitions::new_members(command.owner_id, &command.user_ids, in_roster) {
        Ok(users) => users,
        Err(refusal) => return Ok(Err(refusal)),
    };
    let Some(origin) = origin else {
        return Ok(Err(Refusal::new(ReasonCode::ThreadNotFound)
            .with("origin_thread_id", command.origin_thread_id)));
    };
    let Some(head) = head else {
        return Ok(Err(
            Refusal::new(ReasonCode::MessageNotFound).with("message_id", command.message_id)
        ));
    };
    let copied = head.copied(command.including);
    if copied.len() > FORK_MAX_MESSAGES {
        return Ok(Err(Refusal::new(ReasonCode::ForkTooLarge)
            .with("max_messages", FORK_MAX_MESSAGES)
            .with("messages", copied.len())));
    }
    let thread = transitions::born(
        NewThread {
            id: command.thread_id,
            owner_id: command.owner_id,
            title,
            origin: None,
            fork: Some(ForkOrigin {
                thread_id: origin.id,
                message_id: command.message_id,
            }),
            users,
            resources: origin.resources.clone(),
        },
        Some(ForkCopied {
            including: command.including,
            copied_messages: copied.len(),
        }),
        meta,
        now,
    )?;
    Ok(Ok(Forked { thread, copied }))
}

#[cfg(test)]
mod tests {
    use br_core_integration::{Actor, ServiceAccountId};
    use contract_threads::ThreadStatus;

    use super::*;
    use crate::slices::thread::state::Resolution;
    use crate::slices::thread::state::tests::thread_with;
    use crate::slices::thread::transitions::{CREATED, MEMBERS_ADDED};

    fn meta() -> FactMeta {
        FactMeta {
            actor: Actor::Service(ServiceAccountId::from(Uuid::now_v7())),
            acting_user_id: None,
            impersonator_id: None,
            correlation_id: Uuid::now_v7(),
            causation_id: None,
            occurred_at: Utc::now(),
        }
    }

    fn command(origin: Uuid, message: Uuid, owner: Uuid) -> ForkThread {
        ForkThread {
            thread_id: Uuid::now_v7(),
            origin_thread_id: origin,
            message_id: message,
            including: true,
            owner_id: Some(owner),
            user_ids: Vec::new(),
            title: None,
            acting_user_id: Some(owner),
        }
    }

    fn head(messages: &[(Uuid, MessageStatus)]) -> Head {
        Head {
            to_named: messages.to_vec(),
        }
    }

    fn decide(
        command: &ForkThread,
        exists: bool,
        in_roster: &[Uuid],
        origin: Option<&ThreadState>,
        head: Option<&Head>,
    ) -> Result<Forked, Refusal> {
        fork(
            command,
            exists,
            &in_roster.iter().copied().collect(),
            origin,
            head,
            &meta(),
            Utc::now(),
        )
        .unwrap()
    }

    #[test]
    fn the_refusals_come_in_the_order_of_the_offer() {
        let owner = Uuid::now_v7();
        let origin = thread_with(&[owner]);
        let named = Uuid::now_v7();
        let found = head(&[(named, MessageStatus::Completed)]);
        let mut all_wrong = command(origin.id, named, owner);
        all_wrong.thread_id = Uuid::new_v4();
        all_wrong.title = Some(String::new());
        let code = |command: &ForkThread, exists, roster: &[Uuid], origin, head| {
            decide(command, exists, roster, origin, head)
                .unwrap_err()
                .code
        };
        assert_eq!(
            code(&all_wrong, true, &[], None, None),
            ReasonCode::IdNotUuidV7
        );
        all_wrong.thread_id = Uuid::now_v7();
        assert_eq!(
            code(&all_wrong, true, &[], None, None),
            ReasonCode::KeyReused
        );
        assert_eq!(
            code(&all_wrong, false, &[], None, None),
            ReasonCode::TitleEmpty
        );
        all_wrong.title = Some("x".repeat(201));
        assert_eq!(
            code(&all_wrong, false, &[], None, None),
            ReasonCode::TitleTooLong
        );
        all_wrong.title = Some("A fork".into());
        assert_eq!(
            code(&all_wrong, false, &[], None, None),
            ReasonCode::UserUnknown
        );
        assert_eq!(
            code(&all_wrong, false, &[owner], None, None),
            ReasonCode::ThreadNotFound
        );
        assert_eq!(
            code(&all_wrong, false, &[owner], Some(&origin), None),
            ReasonCode::MessageNotFound
        );
        assert!(decide(&all_wrong, false, &[owner], Some(&origin), Some(&found)).is_ok());
    }

    #[test]
    fn a_refusal_names_what_it_refuses() {
        let (owner, member) = (Uuid::now_v7(), Uuid::now_v7());
        let origin = thread_with(&[owner]);
        let named = Uuid::now_v7();
        let mut command = command(origin.id, named, owner);
        command.user_ids = vec![member, owner, member];
        let refused = decide(&command, false, &[owner], None, None).unwrap_err();
        assert_eq!(refused.params["user_ids"], serde_json::json!([member]));
        let refused = decide(&command, false, &[owner, member], None, None).unwrap_err();
        assert_eq!(
            refused.params["origin_thread_id"],
            serde_json::json!(origin.id)
        );
        let refused = decide(&command, false, &[owner, member], Some(&origin), None).unwrap_err();
        assert_eq!(refused.params["message_id"], serde_json::json!(named));
    }

    #[test]
    fn a_fork_copies_up_to_the_named_message_included_or_not_and_never_a_streaming_one() {
        let (a, b, c, named) = (
            Uuid::now_v7(),
            Uuid::now_v7(),
            Uuid::now_v7(),
            Uuid::now_v7(),
        );
        let list = head(&[
            (a, MessageStatus::Completed),
            (b, MessageStatus::Streaming),
            (c, MessageStatus::Cancelled),
            (named, MessageStatus::Failed),
        ]);
        assert_eq!(list.copied(true), [a, c, named]);
        assert_eq!(list.copied(false), [a, c]);
        let streaming = head(&[
            (a, MessageStatus::Completed),
            (named, MessageStatus::Streaming),
        ]);
        assert_eq!(streaming.copied(true), [a], "the named one streams");
        let first = head(&[(named, MessageStatus::Completed)]);
        assert!(first.copied(false).is_empty(), "nothing before the first");
    }

    #[test]
    fn more_than_the_most_a_fork_copies_is_too_large_and_streaming_messages_do_not_count() {
        let owner = Uuid::now_v7();
        let origin = thread_with(&[owner]);
        let mut list: Vec<(Uuid, MessageStatus)> = (0..FORK_MAX_MESSAGES)
            .map(|_| (Uuid::now_v7(), MessageStatus::Completed))
            .collect();
        list.push((Uuid::now_v7(), MessageStatus::Streaming));
        let named = Uuid::now_v7();
        list.push((named, MessageStatus::Completed));
        let list = head(&list);
        let mut command = command(origin.id, named, owner);
        command.including = false;
        assert!(
            decide(&command, false, &[owner], Some(&origin), Some(&list)).is_ok(),
            "exactly the most, the streaming one left out"
        );
        command.including = true;
        let refused = decide(&command, false, &[owner], Some(&origin), Some(&list)).unwrap_err();
        assert_eq!(refused.code, ReasonCode::ForkTooLarge);
        assert_eq!(
            serde_json::Value::Object(refused.params),
            serde_json::json!({ "max_messages": FORK_MAX_MESSAGES, "messages": FORK_MAX_MESSAGES + 1 })
        );
    }

    #[test]
    fn any_origin_is_forked_and_the_fork_is_born_open_unresolved_with_its_own_members() {
        let (owner, member, origin_owner) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
        let mut origin = thread_with(&[origin_owner]);
        origin.status = ThreadStatus::Completed;
        origin.resolution = Some(Resolution {
            by: origin_owner,
            at: Utc::now(),
        });
        origin.origin = Some(crate::slices::thread::state::ThreadOrigin {
            thread_id: Uuid::now_v7(),
            block_id: Uuid::now_v7(),
        });
        origin
            .resources
            .insert("kms".into(), vec!["doc-1".into(), "doc-2".into()]);
        let named = Uuid::now_v7();
        let before = Uuid::now_v7();
        let list = head(&[
            (before, MessageStatus::Completed),
            (named, MessageStatus::Completed),
        ]);
        let mut command = command(origin.id, named, owner);
        command.user_ids = vec![member];
        command.title = Some("A fork".into());
        command.including = false;
        let at = Utc::now();
        let forked = fork(
            &command,
            false,
            &[owner, member].into_iter().collect(),
            Some(&origin),
            Some(&list),
            &meta(),
            at,
        )
        .unwrap()
        .unwrap();
        let thread = &forked.thread;
        assert_eq!(forked.copied, [before]);
        assert_eq!(thread.id, command.thread_id);
        assert_eq!(thread.status, ThreadStatus::Open);
        assert_eq!(thread.resolution, None);
        assert_eq!(thread.origin, None, "a fork has no parent");
        assert_eq!(
            thread.fork,
            Some(ForkOrigin {
                thread_id: origin.id,
                message_id: named
            })
        );
        assert_eq!(thread.owner_id, Some(owner));
        assert_eq!(thread.member_ids(), [owner, member].into_iter().collect());
        assert!(!thread.is_member(origin_owner), "members are not copied");
        assert_eq!(thread.resources, origin.resources);
        assert_eq!(thread.title.as_ref().map(|t| t.as_str()), Some("A fork"));
        assert_eq!((thread.created_at, thread.last_activity_at), (at, at));
        assert_eq!(thread.version, 1);
        assert!(thread.read_marks.is_empty());

        let facts = thread.pending_facts();
        assert_eq!(facts.len(), 2);
        assert_eq!(facts[0].event_type, CREATED);
        assert_eq!(
            facts[0].payload,
            serde_json::json!({
                "owner_id": owner,
                "title": "A fork",
                "parent_thread_id": null,
                "origin_block_id": null,
                "resources": { "kms": ["doc-1", "doc-2"] },
                "forked_from_thread_id": origin.id,
                "forked_from_message_id": named,
                "including": false,
                "copied_messages": 1,
            })
        );
        assert_eq!(facts[1].event_type, MEMBERS_ADDED);
        assert_eq!(
            facts[1].payload,
            serde_json::json!({ "user_ids": [owner, member] })
        );
    }
}
