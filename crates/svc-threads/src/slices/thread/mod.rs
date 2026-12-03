//! The thread capability: a thread, its members, resources and read marks;
//! the thread commands; the thread views; the members, summary and resources
//! KV offers.
//!
//! - `state`: the canonical thread, its visibility (membership) and its unsaved
//!   changes;
//! - `transitions`: the guarded transition of each command, which is its one
//!   decision, and the facts it records;
//! - `commands`: the reactions to the thread commands, each answered once;
//! - `fork`: `thread.fork`, a new thread holding a copy of another up to one
//!   of its messages (its decision, the copies' ids, its transaction);
//! - `runner_title`: a runner's `threadsSetTitle`, the second ingress of
//!   `thread.set_title` (same transition, same save and impact);
//! - `resolution`: resolving and reopening a thread, and the gate it puts on
//!   the message commands;
//! - `departure`: the threads of an owner who left the roster;
//! - `read_mark`: a member's own read mark;
//! - `store`: the thread's rows and its facts, soft EDA;
//! - `decision`: one `gated!` decision per human gesture, which is also its
//!   affordance;
//! - `view`: the caller's threads, for the queries, the snapshot and the live
//!   deltas;
//! - `offer`: `threads.members.{thread_id}`;
//! - `summary_offer`: `threads.thread_summary.{thread_id}` (title, origin,
//!   status, resolution, creation, last activity), for the services that list
//!   conversations;
//! - `resources_offer`: `threads.resources.{thread_id}` (every key with its
//!   ids), for the services owning a key;
//! - `graphql`: the roots.
//!
//! Reactivity ledger of the threads view (`threadsThreads`, `threadsThread`,
//! `threadsChildThreads`, `threadsForks`, `threadsThreadsDeltas`, and the
//! thread member of `threadsThreadDeltas`). `threadsChildThreads` and
//! `threadsForks` are queries only — a page of a parent's children, or of an
//! origin's forks, the caller is a member of, the same projection — with no
//! live window, so their rows follow no impact of their own. A fork is a
//! created thread: it enters its members' lists like any other, and forking
//! never changes, nor impacts, its origin:
//!
//! | input | change cause | impact | delta |
//! |---|---|---|---|
//! | thread row (title, status, last activity, origin, fork origin) | set title (command or runner), close, a message stored, a streamed message closed by its writer | resource, `thread` noun | Upsert; the open head repopulates on activity |
//! | resolution (resolved by, resolved at) | resolve, reopen | resource, `thread` noun | Upsert |
//! | members | create, fork, add/remove members | resource, `thread` noun + principal facts of each user added or removed (`MEMBERSHIP_DEPS`) | Upsert; Remove for a removed member (visibility lost); Upsert for an added one (visibility gained) |
//! | resources | add/remove resource ids | resource, `thread` noun | Upsert |
//! | read marks | the member's own gesture | resource, `thread_reader` noun (re-render by key, no list repopulation) | Upsert to the reader (only their own mark shows); no delta to the others |
//! | read marks | member removal | with the membership change | as members |
//! | version, read marks | `message.erase` (the read marks set on an erased message go) | resource, `thread` noun | Upsert (the version raised, the mark gone); `last_activity_at` does not move |
//! | thread deleted | delete command, owner left the roster | resource, `thread` noun + principal facts of every member | Remove |
//! | a member's name, standing | directory mirror | foreign `threads.known_user`, inverted to the user's threads | Upsert |
//! | the caller's standing | directory mirror | principal facts, `ROSTER_DEPS`; the resolver ends the sessions of a caller no longer active | windows repopulated, or sessions ended |
//!
//! Snapshot-to-stream ordering, lag and multi-pod fan-out are the engine's
//! attach protocol (sessions registered before their window is populated,
//! impacts held and replayed, a lagging session reset).

pub mod commands;
pub mod decision;
pub mod departure;
pub mod fork;
pub mod graphql;
pub mod offer;
pub mod read_mark;
pub mod resolution;
pub mod resources_offer;
pub mod runner_title;
pub mod state;
pub mod store;
pub mod summary_offer;
pub mod transitions;
pub mod view;

use service_engine::Engine;
use service_engine::error::EngineError;
use service_engine::graphql::SliceFragment;

use crate::literal::literal_enum;
use crate::principal::ThreadsPrincipal;

pub use state::{Thread, ThreadState};
pub use view::{ThreadView, ThreadsView};

literal_enum! {
    /// What changed a thread, as its delta's cause says. A small fact, never
    /// the content.
    pub enum ThreadCause {
        Created => "CREATED",
        MembersChanged => "MEMBERS_CHANGED",
        ResourcesChanged => "RESOURCES_CHANGED",
        TitleChanged => "TITLE_CHANGED",
        Closed => "CLOSED",
        Resolved => "RESOLVED",
        Reopened => "REOPENED",
        Deleted => "DELETED",
        ReadMarkSet => "READ_MARK_SET",
        MessageStored => "MESSAGE_STORED",
        MessageClosed => "MESSAGE_CLOSED",
        MessagesErased => "MESSAGES_ERASED",
    }
}

pub fn register(engine: &mut Engine<ThreadsPrincipal>) -> Result<(), EngineError> {
    engine.register_projector(view::ThreadsFeed::default())?;
    engine.register_offer::<offer::MembersOffer>()?;
    engine.register_offer::<summary_offer::SummaryOffer>()?;
    engine.register_offer::<resources_offer::ResourcesOffer>()?;

    engine.register_reaction("threads-thread-create", commands::create)?;
    engine.register_reaction("threads-thread-fork", fork::fork)?;
    engine.register_reaction("threads-thread-add-members", commands::add_members)?;
    engine.register_reaction("threads-thread-remove-members", commands::remove_members)?;
    engine.register_reaction(
        "threads-thread-add-resource-ids",
        commands::add_resource_ids,
    )?;
    engine.register_reaction(
        "threads-thread-remove-resource-ids",
        commands::remove_resource_ids,
    )?;
    engine.register_reaction("threads-thread-set-title", commands::set_title)?;
    engine.register_reaction("threads-thread-close", commands::close)?;
    engine.register_reaction("threads-thread-resolve", commands::resolve)?;
    engine.register_reaction("threads-thread-reopen", commands::reopen)?;
    engine.register_reaction("threads-thread-delete", commands::delete)?;

    engine.register_mutation::<read_mark::SetReadMark, _>(read_mark::set_read_mark)?;
    engine.register_mutation::<runner_title::RunnerSetTitle, _>(runner_title::runner_set_title)?;

    engine.register_mutation::<departure::DeleteDepartedOwnersThread, _>(
        departure::delete_departed_owners_thread,
    )?;
    // The executor sees the mutations registered so far: taken after the sweep's.
    engine.register_cron(departure::DepartedOwners::new(engine.mutation_executor()))?;

    engine.register_schema_slice(SliceFragment::derive::<
        graphql::ThreadQuery,
        graphql::ThreadMutation,
        graphql::ThreadSubscription,
    >(crate::slices::FRAGMENT))?;
    Ok(())
}
