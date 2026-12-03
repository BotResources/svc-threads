//! `integration.cmd.threads.thread.fork.v1`: a new thread holding a copy of an
//! origin thread up to one of its messages, that message included or not,
//! with its own owner and members. Nothing passes between the two afterwards.
//!
//! - `decision`: the one decision of the command, its refusals in their order;
//! - `copy`: the copies' ids, derived from the fork's id, and the references
//!   inside the copy rewritten to them (pure);
//! - `store`: what the fork reads of its origin, and the check that its copies'
//!   ids are free.
//!
//! One transaction. The fork's id and the origin are loaded and locked
//! together, in the engine's one key order, so two forks naming each other's
//! ids cannot deadlock; the origin's lock is the one every message writer of
//! the origin takes first (store, close, edit, delete, erase, the stream
//! watch), so the origin's list, contents and attached artifacts are read
//! whole and unmoving. The origin is never saved: its version, activity and
//! facts do not move. Everything is read and judged before anything is
//! written, so a refusal commits its answer alone.
//!
//! The copy: the fork's row with its members and the origin's resources
//! (`Created` with the origin, the named message, `including` and the number
//! of messages copied, then `MembersAdded`); every copied message in list
//! order with its content, the ids it holds registered as held, and no fact of
//! its own; every `ATTACHED` artifact of a copied message, sharing its bytes
//! (see [`crate::slices::artifact::store`]). Messages are read and written in
//! batches of [`COPY_BATCH`], a few statements each, whatever their size.
//!
//! A confirmed fork stages `thread.forked` then `thread.confirmed` in its
//! transaction; a refused one stages `thread.refused` alone.
//!
//! Reactivity: the fork is a created thread — a `thread` impact (cause
//! `CREATED`) and its members' principal facts (`MEMBERSHIP_DEPS`), so it
//! enters each member's list; one `message` impact on its last copy
//! repopulates any head page already open on it. Its members, summary and
//! resources KV entries are staged by its creation, as for any thread.

pub mod copy;
pub mod decision;
pub mod store;

use std::collections::HashMap;

use contract_threads::{FORK_MAX_MESSAGES, ForkThread, ReasonCode, ThreadForked};
use futures_util::future::BoxFuture;
use service_engine::error::EngineError;
use service_engine::persistence::Persistence;
use service_engine::pipeline::Reaction;
use uuid::Uuid;

use self::copy::Remap;
use self::decision::{Forked, Judged, Needed};
use super::ThreadCause;
use super::state::{Thread, ThreadState};
use crate::command::{Call, Inbound, Refusal, answer_thread, publish};
use crate::directory;
use crate::fault::Fault;
use crate::principal::MEMBERSHIP_DEPS;
use crate::slices::artifact;
use crate::slices::message::state::{Message, MessageState};
use crate::slices::message::store::{self as message_store, MessageStore};
use crate::slices::message::{MessageCause, message_cause};

/// How many messages one batch of the copy reads and writes.
pub const COPY_BATCH: usize = 500;

pub fn fork<'r>(
    cx: &'r mut Reaction<'r>,
    Inbound(command): Inbound<ForkThread>,
) -> BoxFuture<'r, Result<(), Fault>> {
    Box::pin(async move {
        let call = Call::of(cx, &command)?;
        let verdict = match fork_thread(cx, &call, &command).await? {
            Ok(forked) => {
                publish(cx, forked)?;
                Ok(())
            }
            Err(refusal) => Err(refusal),
        };
        answer_thread(cx, &call, command.thread_id, verdict)
    })
}

async fn fork_thread(
    cx: &mut Reaction<'_>,
    call: &Call,
    command: &ForkThread,
) -> Result<Result<ThreadForked, Refusal>, Fault> {
    let locked = cx
        .load_many::<ThreadState>(&[command.thread_id, command.origin_thread_id])
        .await?;
    let exists = locked.iter().any(|thread| thread.id == command.thread_id);
    let origin = locked
        .into_iter()
        .find(|thread| thread.id == command.origin_thread_id);
    let named: Vec<Uuid> = command
        .owner_id
        .iter()
        .chain(command.user_ids.iter())
        .copied()
        .collect();
    // The decision asks for the roster, then the origin's list, only once no
    // earlier refusal applies; the list is read bounded at one past the most
    // a fork copies, enough to refuse a larger one.
    let mut in_roster = None;
    let mut head = None;
    let Forked { thread, copied } = loop {
        match decision::fork(
            command,
            exists,
            in_roster.as_ref(),
            origin.as_ref(),
            head.as_ref().map(Option::as_ref),
            &call.meta,
            call.meta.occurred_at,
        )? {
            Judged::Refused(refusal) => return Ok(Err(refusal)),
            Judged::Born(forked) => break *forked,
            Judged::Needs(Needed::Roster) => {
                in_roster = Some(directory::in_roster(cx.connection(), &named).await?);
            }
            Judged::Needs(Needed::Head) => {
                head = Some(
                    message_store::head_to(
                        cx.connection(),
                        command.origin_thread_id,
                        command.message_id,
                        command.including,
                        FORK_MAX_MESSAGES + 1,
                    )
                    .await?,
                );
            }
        }
    };
    let origin_id = command.origin_thread_id;

    let artifacts = artifact::store::attached_to(cx.connection(), origin_id, &copied).await?;
    let mut held = message_store::ids_held_by(cx.connection(), &copied).await?;
    held.extend(artifacts.iter().map(|artifact| artifact.id));
    let remap = Remap::new(thread.id, held);
    // A copy id is derived from the fork's id, which no one held a moment ago:
    // one is taken only if a writer minted it on purpose. Refused like any id
    // already held, before anything is written.
    let taken = store::copies_taken(cx.connection(), &remap.copies()).await?;
    if !taken.is_empty() {
        return Ok(Err(Refusal::new(ReasonCode::KeyReused).with("ids", taken)));
    }

    cx.create(&thread).await?;
    let mut previous = None;
    for batch in copied.chunks(COPY_BATCH) {
        let mut loaded: HashMap<Uuid, MessageState> =
            MessageStore::read_many(cx.connection(), batch)
                .await?
                .into_iter()
                .collect();
        let copies = batch
            .iter()
            .map(|id| {
                let origin = loaded.remove(id).ok_or_else(|| {
                    EngineError::Service(
                        format!("message {id} of the fork's origin is gone under its lock").into(),
                    )
                })?;
                remap.message(&origin)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut copies = copies;
        previous = copy::keep_list_order(&mut copies, previous)?;
        let rows: Vec<&MessageState> = copies.iter().collect();
        message_store::insert_rows(cx.connection(), &rows).await?;
        let contents: Vec<(Uuid, &_)> =
            copies.iter().map(|copy| (copy.id, &copy.content)).collect();
        message_store::write_contents(cx.connection(), &contents).await?;
    }
    let artifact_copies: Vec<_> = artifacts
        .iter()
        .map(|artifact| remap.artifact(artifact))
        .collect();
    artifact::store::insert_rows(cx.connection(), &artifact_copies).await?;

    cx.impact_caused::<Thread, _>(&thread.id, ThreadCause::Created)?;
    for user in thread.members.keys() {
        cx.impact_principal_facts((*user).into(), MEMBERSHIP_DEPS);
    }
    if let Some(last) = copied.last() {
        cx.impact_caused::<Message, _>(
            &remap.id(*last),
            message_cause(MessageCause::Stored, thread.id),
        )?;
    }
    Ok(Ok(ThreadForked {
        thread_id: thread.id,
        origin_thread_id: origin_id,
        message_id: command.message_id,
        including: command.including,
        owner_id: thread.owner_id,
        copied_message_ids: copied,
    }))
}
