//! The caller's threads, for the queries, the snapshot and the live deltas: one
//! projection, [`ThreadsView`], whatever the entry point.
//!
//! A window is one thread (`threadsThread`, the live feed of one thread), one
//! page of the caller's list, the most recently active first (`threadsThreads`,
//! `threadsThreadsDeltas`), or one page of the children of a thread, the oldest
//! first (`threadsChildThreads`), or one page of the forks of a thread, the
//! oldest first (`threadsForks`). Visibility is membership
//! ([`super::state::Thread`]): a thread the caller is not a member of is
//! invisible, exactly as one that does not exist.

use std::collections::BTreeSet;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use contract_threads::ThreadStatus;
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use service_engine::KeyCeiling;
use service_engine::Page;
use service_engine::error::EngineError;
use service_engine::gate::{Affordances, Gated};
use service_engine::impact::Dims;
use service_engine::impact::ForeignKey;
use service_engine::name::{NounName, ProjectorName};
use service_engine::population::{Interest, Inverse, Population, WindowQuery};
use service_engine::projector::{LoadScope, Projector as RawProjector};
use service_engine::session::WindowParams;
use service_engine::view::{Populate, Projector, ViewFacts, ViewProjector};
use service_engine::wire::Noun;
use sqlx::PgPool;
use uuid::Uuid;

use super::state::{Thread, ThreadState};
use super::store::{self, ThreadStore};
use crate::directory::KNOWN_USER_NAMESPACE;
use crate::principal::{MEMBERSHIP_DEPS, ROSTER_DEPS, ThreadsPrincipal};

/// A thread's status, as GraphQL shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, async_graphql::Enum)]
#[graphql(name = "ThreadStatus")]
pub enum ThreadStatusView {
    Open,
    Completed,
    Failed,
    Cancelled,
}

impl From<ThreadStatus> for ThreadStatusView {
    fn from(status: ThreadStatus) -> Self {
        match status {
            ThreadStatus::Open => Self::Open,
            ThreadStatus::Completed => Self::Completed,
            ThreadStatus::Failed => Self::Failed,
            ThreadStatus::Cancelled => Self::Cancelled,
        }
    }
}

/// A member, under the name the roster copy holds — never a name copied
/// anywhere, so a change of name shows at once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, async_graphql::SimpleObject)]
pub struct MemberView {
    pub user_id: Uuid,
    /// `null` for a user the roster copy never held.
    pub display_name: Option<String>,
    /// False once the user left the roster; they stay listed.
    pub in_roster: bool,
}

/// One named list of ids.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, async_graphql::SimpleObject)]
pub struct ResourceView {
    pub key: String,
    pub ids: Vec<String>,
}

/// One thread as one of its members sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, async_graphql::SimpleObject)]
pub struct ThreadView {
    pub id: Uuid,
    pub owner_id: Option<Uuid>,
    pub title: Option<String>,
    pub parent_thread_id: Option<Uuid>,
    pub origin_block_id: Option<Uuid>,
    /// The thread it was forked from, for a fork. It may lead nowhere once
    /// that thread is deleted.
    pub forked_from_thread_id: Option<Uuid>,
    /// The message of `forkedFromThreadId` the fork was taken at, set
    /// together with it. It may lead nowhere once that message is erased.
    pub forked_from_message_id: Option<Uuid>,
    pub status: ThreadStatusView,
    /// The user who resolved the thread, while it is resolved. A resolved
    /// thread is still `OPEN`: it accepts no message until it is reopened.
    pub resolved_by: Option<Uuid>,
    /// When it was resolved, set together with `resolvedBy`.
    pub resolved_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    /// The date of the thread's latest activity: its creation, then each
    /// message stored and each streamed message its writer closed; the order
    /// of the list. A chunk, an edit, a deletion or an erasure does not move
    /// it, so it may name a message erased since.
    pub last_activity_at: DateTime<Utc>,
    pub version: i64,
    pub members: Vec<MemberView>,
    pub resources: Vec<ResourceView>,
    /// The caller's own read mark: the last message they read, if any.
    pub read_mark: Option<Uuid>,
    /// `{ setReadMark: { allowed, reason? } }`.
    pub affordances: Affordances,
}

/// What a window of [`ThreadsView`] is: one thread, one page of the caller's
/// list, one page of the children of a thread, or one page of its forks.
///
/// `children` and `forks` are skipped when absent so that the older windows
/// encode as they did before they existed: the pods of one rollout agree on
/// them.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ThreadsWindow {
    thread: Option<Uuid>,
    page: Option<Page<Uuid>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    children: Option<ChildrenPage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    forks: Option<ForksPage>,
}

/// One page of the forks of `origin`, the oldest first; the page's cursor is
/// the fork after which it starts.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ForksPage {
    origin: Uuid,
    page: Page<Uuid>,
}

/// One page of the children of `parent`, the oldest first; the page's cursor is
/// the child after which it starts.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChildrenPage {
    parent: Uuid,
    page: Page<Uuid>,
}

impl ThreadsWindow {
    pub fn one(thread: Uuid) -> Self {
        Self {
            thread: Some(thread),
            ..Self::default()
        }
    }

    pub fn page(page: Page<Uuid>) -> Self {
        Self {
            page: Some(page),
            ..Self::default()
        }
    }

    pub fn children(parent: Uuid, page: Page<Uuid>) -> Self {
        Self {
            children: Some(ChildrenPage { parent, page }),
            ..Self::default()
        }
    }

    pub fn forks(origin: Uuid, page: Page<Uuid>) -> Self {
        Self {
            forks: Some(ForksPage { origin, page }),
            ..Self::default()
        }
    }
}

#[derive(Default)]
pub struct ThreadsView;

impl ThreadsView {
    pub const NAME: ProjectorName = ProjectorName::from_static("threads");
}

impl Projector for ThreadsView {
    type Principal = ThreadsPrincipal;
    type Noun = Thread;
    type Store = ThreadStore;
    type Query = ThreadsWindow;
    type Out = ThreadView;
    type Visibility = Thread;

    const NAME: ProjectorName = Self::NAME;

    async fn populate(
        cx: &Populate<'_, ThreadsPrincipal>,
        query: &ThreadsWindow,
    ) -> Result<Population<Uuid>, EngineError> {
        let member = cx.principal().active_user();
        match (query.thread, &query.page, member) {
            // One thread: its key, seen or not — the visibility gate decides,
            // and a thread the caller joins later enters the window then.
            (Some(thread), _, _) => Ok(Population::Keys(BTreeSet::from([thread]))),
            (None, Some(page), Some(member)) => {
                let keys = store::page_of_member(
                    cx.pool(),
                    member,
                    page.cursor().copied(),
                    cx.limit(page),
                )
                .await?;
                Ok(page.population(keys))
            }
            // A page of children or of forks is a fixed set: the query root
            // orders it, the oldest first. Served to queries only, it is never
            // an open head.
            (None, None, Some(member)) => {
                let keys = match (&query.children, &query.forks) {
                    (Some(children), _) => {
                        store::children_page_of_member(
                            cx.pool(),
                            member,
                            children.parent,
                            children.page.cursor().copied(),
                            cx.limit(&children.page),
                        )
                        .await?
                    }
                    (None, Some(forks)) => {
                        store::forks_page_of_member(
                            cx.pool(),
                            member,
                            forks.origin,
                            forks.page.cursor().copied(),
                            cx.limit(&forks.page),
                        )
                        .await?
                    }
                    (None, None) => Vec::new(),
                };
                Ok(Population::Keys(keys.into_iter().collect()))
            }
            _ => Ok(Population::Keys(BTreeSet::new())),
        }
    }

    fn project(
        thread: &ThreadState,
        principal: &ThreadsPrincipal,
    ) -> Result<ThreadView, EngineError> {
        Ok(ThreadView {
            id: thread.id,
            owner_id: thread.owner_id,
            title: thread.title.as_ref().map(|title| title.as_str().to_owned()),
            parent_thread_id: thread.origin.map(|origin| origin.thread_id),
            origin_block_id: thread.origin.map(|origin| origin.block_id),
            forked_from_thread_id: thread.fork.map(|fork| fork.thread_id),
            forked_from_message_id: thread.fork.map(|fork| fork.message_id),
            status: thread.status.into(),
            resolved_by: thread.resolution.map(|resolution| resolution.by),
            resolved_at: thread.resolution.map(|resolution| resolution.at),
            created_at: thread.created_at,
            last_activity_at: thread.last_activity_at,
            version: thread.version,
            members: thread
                .members
                .iter()
                .map(|(user_id, member)| MemberView {
                    user_id: *user_id,
                    display_name: member.display_name.clone(),
                    in_roster: member.in_roster,
                })
                .collect(),
            resources: thread
                .resources
                .iter()
                .map(|(key, ids)| ResourceView {
                    key: key.clone(),
                    ids: ids.clone(),
                })
                .collect(),
            read_mark: principal
                .active_user()
                .and_then(|user| thread.read_marks.get(&user).copied()),
            affordances: thread.affordances(principal),
        })
    }

    /// A change of a known user's row (their name, their standing) re-renders
    /// the threads they are a member of.
    fn inverse(foreign: &ForeignKey) -> Inverse<Uuid> {
        if foreign.namespace().as_str() != KNOWN_USER_NAMESPACE {
            return Inverse::None;
        }
        Inverse::Lookup(Arc::new(|conn, foreign: &ForeignKey| {
            let user = Uuid::parse_str(foreign.key().as_str());
            Box::pin(async move {
                let Ok(user) = user else {
                    return Ok(BTreeSet::new());
                };
                let threads: Vec<Uuid> = sqlx::query_scalar(
                    "SELECT thread_id FROM threads.thread_member WHERE user_id = $1",
                )
                .bind(user)
                .fetch_all(conn)
                .await?;
                Ok(threads.into_iter().collect())
            })
        }))
    }
}

/// A reader's own state on a thread — their read mark — keyed by the thread:
/// the noun a read mark's impact names, so that it re-renders the thread where
/// it is shown and never repopulates a list.
pub struct ThreadReader;

impl Noun for ThreadReader {
    type Key = Uuid;
    const NAME: NounName = NounName::from_static("thread_reader");
}

static NOUNS: [NounName; 2] = [<Thread as Noun>::NAME, <ThreadReader as Noun>::NAME];

/// [`ThreadsView`] as the engine renders it live: the same view, loads and
/// projection, rendering the thread on its reader noun too, and with a list's
/// head page as a query window repopulated only when a thread itself or the
/// caller's membership or standing changes.
///
/// An open head (`Population::Ordered`) would be repopulated by every impact on
/// any noun the projector renders — a read mark included. Its keys are a set:
/// the client orders the list by its threads' activity, as the query root does.
#[derive(Default)]
pub struct ThreadsFeed(ViewProjector<ThreadsView>);

impl RawProjector for ThreadsFeed {
    type Principal = ThreadsPrincipal;
    type Key = Uuid;
    type Facts = ViewFacts<ThreadsView>;
    type View = ThreadView;

    fn name(&self) -> ProjectorName {
        ThreadsView::NAME
    }

    fn nouns(&self) -> &'static [NounName] {
        &NOUNS
    }

    fn populate<'a>(
        &'a self,
        pg: &'a PgPool,
        window: &'a WindowParams,
        ceiling: KeyCeiling,
        principal: &'a ThreadsPrincipal,
    ) -> BoxFuture<'a, Result<Population<Uuid>, EngineError>> {
        Box::pin(async move {
            Ok(
                match self.0.populate(pg, window, ceiling, principal).await? {
                    Population::Ordered {
                        keys,
                        open_head: true,
                    } => {
                        let interest = Interest::new()
                            .on_noun(<Thread as Noun>::NAME, Dims::EMPTY)
                            .on_deps(ROSTER_DEPS.union(MEMBERSHIP_DEPS));
                        Population::Query(
                            WindowQuery::new(interest, Arc::new(|_, _| false)).with_keys(keys),
                        )
                    }
                    other => other,
                },
            )
        })
    }

    fn inverse(&self, foreign: &ForeignKey) -> Inverse<Uuid> {
        self.0.inverse(foreign)
    }

    fn load<'a>(
        &'a self,
        scope: LoadScope<'a, Uuid, ThreadsPrincipal>,
    ) -> BoxFuture<'a, Result<ViewFacts<ThreadsView>, EngineError>> {
        self.0.load(scope)
    }

    fn project(
        &self,
        facts: &ViewFacts<ThreadsView>,
        key: &Uuid,
        principal: &ThreadsPrincipal,
    ) -> Result<Option<ThreadView>, EngineError> {
        self.0.project(facts, key, principal)
    }

    fn open_access_reason(&self) -> Option<&'static str> {
        self.0.open_access_reason()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::principal::tests::{active, person};
    use crate::slices::thread::state::tests::thread_with;

    #[test]
    fn a_member_sees_the_thread_with_their_own_read_mark_and_affordance() {
        let reader = person(false, active());
        let other = person(false, active());
        let (me, them) = (reader.user().unwrap(), other.user().unwrap());
        let mut thread = thread_with(&[me, them]);
        let (mine, theirs) = (Uuid::now_v7(), Uuid::now_v7());
        thread.read_marks.insert(me, mine);
        thread.read_marks.insert(them, theirs);

        let view = ThreadsView::project(&thread, &reader).unwrap();
        assert_eq!(view.read_mark, Some(mine));
        assert_eq!(view.members.len(), 2);
        assert_eq!(view.status, ThreadStatusView::Open);
        assert_eq!(
            serde_json::to_value(&view.affordances).unwrap(),
            serde_json::json!({ "setReadMark": { "allowed": true } })
        );
        assert_eq!(
            ThreadsView::project(&thread, &other).unwrap().read_mark,
            Some(theirs)
        );
    }

    /// The pods of one rollout share the windows of the live list and of one
    /// thread: adding the children window changes neither encoding.
    #[test]
    fn the_children_window_leaves_the_older_windows_encoded_as_before() {
        let thread = Uuid::now_v7();
        let size = service_engine::WindowSize::new(10).unwrap();
        assert_eq!(
            serde_json::to_value(ThreadsWindow::one(thread)).unwrap(),
            serde_json::json!({ "thread": thread, "page": null })
        );
        assert_eq!(
            serde_json::to_value(ThreadsWindow::page(Page::head(size))).unwrap(),
            serde_json::json!({ "thread": null, "page": { "before": null, "size": 10 } })
        );
        let decoded: ThreadsWindow =
            serde_json::from_value(serde_json::json!({ "thread": thread, "page": null })).unwrap();
        assert!(decoded.children.is_none());

        let after = Uuid::now_v7();
        let children = ThreadsWindow::children(thread, Page::new(Some(after), size));
        let encoded = serde_json::to_value(&children).unwrap();
        assert_eq!(
            encoded["children"],
            serde_json::json!({ "parent": thread, "page": { "before": after, "size": 10 } })
        );
        let decoded: ThreadsWindow = serde_json::from_value(encoded).unwrap();
        let page = decoded.children.expect("the children window");
        assert_eq!((page.parent, page.page.cursor()), (thread, Some(&after)));
    }

    /// Adding the forks window changes the encoding of no older window: the
    /// pods of a rollout from 0.13 agree on every one of them.
    #[test]
    fn the_forks_window_leaves_the_older_windows_encoded_as_before() {
        let thread = Uuid::now_v7();
        let size = service_engine::WindowSize::new(10).unwrap();
        let after = Uuid::now_v7();
        let children = serde_json::to_value(ThreadsWindow::children(
            thread,
            Page::new(Some(after), size),
        ))
        .unwrap();
        assert!(children.get("forks").is_none(), "{children}");

        let forks = ThreadsWindow::forks(thread, Page::new(Some(after), size));
        let encoded = serde_json::to_value(&forks).unwrap();
        assert!(encoded.get("children").is_none(), "{encoded}");
        assert_eq!(
            encoded["forks"],
            serde_json::json!({ "origin": thread, "page": { "before": after, "size": 10 } })
        );
        let decoded: ThreadsWindow = serde_json::from_value(encoded).unwrap();
        let page = decoded.forks.expect("the forks window");
        assert_eq!((page.origin, page.page.cursor()), (thread, Some(&after)));
    }

    #[test]
    fn a_fork_shows_its_origin_and_a_thread_that_is_none_shows_none() {
        let reader = person(false, active());
        let mut thread = thread_with(&[reader.user().unwrap()]);
        let view = ThreadsView::project(&thread, &reader).unwrap();
        assert_eq!(
            (view.forked_from_thread_id, view.forked_from_message_id),
            (None, None)
        );
        let (origin, message) = (Uuid::now_v7(), Uuid::now_v7());
        thread.fork = Some(crate::slices::thread::state::ForkOrigin {
            thread_id: origin,
            message_id: message,
        });
        let view = ThreadsView::project(&thread, &reader).unwrap();
        assert_eq!(
            (view.forked_from_thread_id, view.forked_from_message_id),
            (Some(origin), Some(message))
        );
        assert_eq!(view.parent_thread_id, None, "a fork has no parent");
    }

    #[test]
    fn every_contract_status_shows_under_its_published_literal() {
        use async_graphql::resolver_utils::EnumType;

        for status in ThreadStatus::ALL {
            let shown = ThreadStatusView::from(*status);
            let item = ThreadStatusView::items()
                .iter()
                .find(|item| item.value == shown)
                .expect("every value is an item");
            assert_eq!(item.name, status.as_str());
        }
    }
}
