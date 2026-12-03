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
//! The decision asks for what it has not been given yet, in that order — the
//! roster, then the origin's list up to the named message — so the reaction
//! reads nothing an earlier refusal makes useless.
//!
//! One guard stays with the transaction, after this decision: a copy id
//! already held is refused `KEY_REUSED`. It needs the ids the copied messages
//! hold, read only for a fork this decision let be born.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use contract_threads::{FORK_MAX_MESSAGES, ForkThread, ReasonCode};
use service_engine::error::EngineError;
use uuid::Uuid;

use crate::command::{Refusal, minted};
use crate::facts::FactMeta;
use crate::slices::message::store::Head;
use crate::slices::thread::state::{ForkOrigin, ThreadState};
use crate::slices::thread::transitions::{self, ForkCopied, NewThread};

/// What the decision needs read before it can judge further.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Needed {
    /// Of the owner and members named, those the roster copy has in the
    /// roster.
    Roster,
    /// The origin's list up to the named message, bounded at
    /// [`FORK_MAX_MESSAGES`] + 1 messages to copy.
    Head,
}

/// A fork the decision let be born: the new thread, its facts pending, and
/// the origin's messages it copies, in list order.
#[derive(Debug, Clone, PartialEq)]
pub struct Forked {
    pub thread: ThreadState,
    pub copied: Vec<Uuid>,
}

/// The verdict on a fork, as far as what was read lets it go.
#[derive(Debug, Clone, PartialEq)]
pub enum Judged {
    Refused(Refusal),
    Needs(Needed),
    Born(Box<Forked>),
}

/// `thread.fork`. `exists` says whether the fork's id is already held;
/// `origin` is the origin thread, if it exists. `in_roster`, once read, holds
/// the owner and members named that the roster copy has in the roster;
/// `head`, once read, is the origin's list up to the named message — `None`
/// inside when the origin holds no such message. The fork is born `OPEN`, not
/// resolved, without parent, holding the origin's resources.
pub fn fork(
    command: &ForkThread,
    exists: bool,
    in_roster: Option<&BTreeSet<Uuid>>,
    origin: Option<&ThreadState>,
    head: Option<Option<&Head>>,
    meta: &FactMeta,
    now: DateTime<Utc>,
) -> Result<Judged, EngineError> {
    if let Err(refusal) = minted("thread_id", command.thread_id) {
        return Ok(Judged::Refused(refusal));
    }
    if exists {
        return Ok(Judged::Refused(Refusal::new(ReasonCode::KeyReused)));
    }
    let title = match transitions::new_title(command.title.as_deref()) {
        Ok(title) => title,
        Err(refusal) => return Ok(Judged::Refused(refusal)),
    };
    let Some(in_roster) = in_roster else {
        return Ok(Judged::Needs(Needed::Roster));
    };
    let users = match transitions::new_members(command.owner_id, &command.user_ids, in_roster) {
        Ok(users) => users,
        Err(refusal) => return Ok(Judged::Refused(refusal)),
    };
    let Some(origin) = origin else {
        return Ok(Judged::Refused(
            Refusal::new(ReasonCode::ThreadNotFound)
                .with("origin_thread_id", command.origin_thread_id),
        ));
    };
    let Some(head) = head else {
        return Ok(Judged::Needs(Needed::Head));
    };
    let Some(head) = head else {
        return Ok(Judged::Refused(
            Refusal::new(ReasonCode::MessageNotFound).with("message_id", command.message_id),
        ));
    };
    if head.messages.len() > FORK_MAX_MESSAGES {
        return Ok(Judged::Refused(
            Refusal::new(ReasonCode::ForkTooLarge)
                .with("max_messages", FORK_MAX_MESSAGES)
                .with("messages", head.messages.len()),
        ));
    }
    let copied = head.messages.clone();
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
            count: copied.len(),
        }),
        meta,
        now,
    )?;
    Ok(Judged::Born(Box::new(Forked { thread, copied })))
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

    fn head(messages: usize) -> Head {
        Head {
            messages: (0..messages).map(|_| Uuid::now_v7()).collect(),
        }
    }

    /// The decision with everything read: the roster, and the head (`None`
    /// inside for a message the origin does not hold).
    fn decide(
        command: &ForkThread,
        exists: bool,
        in_roster: &[Uuid],
        origin: Option<&ThreadState>,
        head: Option<&Head>,
    ) -> Judged {
        fork(
            command,
            exists,
            Some(&in_roster.iter().copied().collect()),
            origin,
            Some(head),
            &meta(),
            Utc::now(),
        )
        .unwrap()
    }

    fn refused(judged: Judged) -> Refusal {
        match judged {
            Judged::Refused(refusal) => refusal,
            other => panic!("not refused: {other:?}"),
        }
    }

    #[test]
    fn the_refusals_come_in_the_order_of_the_offer() {
        let owner = Uuid::now_v7();
        let origin = thread_with(&[owner]);
        let named = Uuid::now_v7();
        let found = head(1);
        let mut all_wrong = command(origin.id, named, owner);
        all_wrong.thread_id = Uuid::new_v4();
        all_wrong.title = Some(String::new());
        let code = |command: &ForkThread, exists, roster: &[Uuid], origin, head| {
            refused(decide(command, exists, roster, origin, head)).code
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
        assert!(matches!(
            decide(&all_wrong, false, &[owner], Some(&origin), Some(&found)),
            Judged::Born(_)
        ));
    }

    /// What an earlier refusal makes useless is never asked for: the roster
    /// after a refusal of the fork's own id or title, the origin's list after
    /// an unknown user or a missing origin.
    #[test]
    fn the_decision_asks_for_the_roster_then_the_head_only_when_it_needs_them() {
        let owner = Uuid::now_v7();
        let origin = thread_with(&[owner]);
        let mut command = command(origin.id, Uuid::now_v7(), owner);
        let unread = |command: &ForkThread, exists, roster: Option<&BTreeSet<Uuid>>, origin| {
            fork(command, exists, roster, origin, None, &meta(), Utc::now()).unwrap()
        };
        assert_eq!(
            refused(unread(&command, true, None, Some(&origin))).code,
            ReasonCode::KeyReused
        );
        assert_eq!(
            unread(&command, false, None, Some(&origin)),
            Judged::Needs(Needed::Roster)
        );
        let nobody = BTreeSet::new();
        assert_eq!(
            refused(unread(&command, false, Some(&nobody), Some(&origin))).code,
            ReasonCode::UserUnknown,
            "the head is not asked for"
        );
        let roster: BTreeSet<Uuid> = [owner].into_iter().collect();
        assert_eq!(
            refused(unread(&command, false, Some(&roster), None)).code,
            ReasonCode::ThreadNotFound,
            "no origin, no head"
        );
        assert_eq!(
            unread(&command, false, Some(&roster), Some(&origin)),
            Judged::Needs(Needed::Head)
        );
        command.title = Some(String::new());
        assert_eq!(
            refused(unread(&command, false, None, Some(&origin))).code,
            ReasonCode::TitleEmpty,
            "the roster is not asked for"
        );
    }

    #[test]
    fn a_refusal_names_what_it_refuses() {
        let (owner, member) = (Uuid::now_v7(), Uuid::now_v7());
        let origin = thread_with(&[owner]);
        let named = Uuid::now_v7();
        let mut command = command(origin.id, named, owner);
        command.user_ids = vec![member, owner, member];
        let refusal = refused(decide(&command, false, &[owner], None, None));
        assert_eq!(refusal.params["user_ids"], serde_json::json!([member]));
        let refusal = refused(decide(&command, false, &[owner, member], None, None));
        assert_eq!(
            refusal.params["origin_thread_id"],
            serde_json::json!(origin.id)
        );
        let refusal = refused(decide(
            &command,
            false,
            &[owner, member],
            Some(&origin),
            None,
        ));
        assert_eq!(refusal.params["message_id"], serde_json::json!(named));
    }

    /// The head is read bounded at one past the most a fork copies: one more
    /// is enough to refuse, and is what the refusal counts.
    #[test]
    fn more_than_the_most_a_fork_copies_is_too_large() {
        let owner = Uuid::now_v7();
        let origin = thread_with(&[owner]);
        let command = command(origin.id, Uuid::now_v7(), owner);
        assert!(matches!(
            decide(
                &command,
                false,
                &[owner],
                Some(&origin),
                Some(&head(FORK_MAX_MESSAGES))
            ),
            Judged::Born(_)
        ));
        let refusal = refused(decide(
            &command,
            false,
            &[owner],
            Some(&origin),
            Some(&head(FORK_MAX_MESSAGES + 1)),
        ));
        assert_eq!(refusal.code, ReasonCode::ForkTooLarge);
        assert_eq!(
            serde_json::Value::Object(refusal.params),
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
        let list = head(1);
        let mut command = command(origin.id, named, owner);
        command.user_ids = vec![member];
        command.title = Some("A fork".into());
        command.including = false;
        let at = Utc::now();
        let Judged::Born(forked) = fork(
            &command,
            false,
            Some(&[owner, member].into_iter().collect()),
            Some(&origin),
            Some(Some(&list)),
            &meta(),
            at,
        )
        .unwrap() else {
            panic!("the fork is born");
        };
        let thread = &forked.thread;
        assert_eq!(forked.copied, list.messages);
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
                "count": 1,
            })
        );
        assert_eq!(facts[1].event_type, MEMBERS_ADDED);
        assert_eq!(
            facts[1].payload,
            serde_json::json!({ "user_ids": [owner, member] })
        );
    }
}
